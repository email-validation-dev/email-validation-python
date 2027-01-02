"""HTTP transports. The clients talk to a tiny transport interface; the default implementations use httpx.

A custom transport (``send`` / ``close``) can replace httpx, e.g. in tests or behind a proxy library. It may also
offer ``stream(request, chunk_size)`` returning an ``HttpStream`` (async: ``AsyncHttpStream``), used by
``bulk.results_stream`` and ``bulk.download``; the SDK then bounds the wait for the answer and for each read itself.
Without it those read the whole body through one ``send`` call, which only the transport's own timeouts bound.
``validate_batch`` uses it too: without it, an answer that breaks off is lost whole, with the results it had brought.

A custom transport gets the API key in ``request.headers["authorization"]`` (``Bearer <key>``), so its own frames,
and whatever it hands the request to, hold the key while it sends. ``HttpxTransport`` and ``AsyncHttpxTransport``
(exactly those classes) get the request without that header and with the key in an ``ApiKey`` (a ``KeyedRequest``):
httpx adds the header when it sends (``httpx.Auth``) and takes it off the request again once the answer's head arrived
or the send failed. A transport that wraps one of them can take the ``KeyedRequest`` too, by declaring
``keyed_requests`` (see ``Transport``). A subclass of ``HttpxTransport`` counts as a transport of your own, which gets
the plain header, unless it declares ``keyed_requests = True`` itself. So when the client's transport is
``HttpxTransport``/``AsyncHttpxTransport``, or a wrapper that declares ``keyed_requests`` and hands the request on to
one, no frame of the SDK or of that wrapper holds the key in plain text in a local, for an error tracker that records
frame locals.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import itertools
import os
import re
import sys
import time
import weakref
import zlib
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ParamSpec, Protocol, TypeVar

from ._worker import Stalled, Worker

if TYPE_CHECKING:  # pragma: no cover
    import httpx


@dataclass(frozen=True)
class HttpRequest:
    method: str
    url: str
    # The headers carry the API key and the body the checked address: never in repr/str (error trackers that
    # capture frame locals and debug logs print these objects).
    headers: Mapping[str, str] = field(repr=False)
    content: bytes | None = field(repr=False)
    timeout: float
    transfer: bool = False
    """True for a file upload or a results download: ``timeout`` is then an idle timeout (no byte sent or received
    for that long) instead of a bound on the whole attempt, so a large but progressing transfer is never cut. An
    upload's writes and its wait for the answer get ``timeout + min(size, 4 MiB) / 128 KiB/s`` (bytes still in the
    send buffers do not show as progress)."""


class _Runs:
    """What ``ApiKey.shares`` compares: the run length, the salted digests of the key's runs and the fingerprints of
    its grams. Its repr hides them and it has no ``__dict__``; no frame of ``shares`` binds them, or a container of
    them, to a local. Only this ``__init__`` holds them in its parameters, while ``ApiKey.__init__`` builds the key,
    when the frames under it hold the plain key anyway."""

    __slots__ = ("run", "digests", "fingerprints")

    def __init__(self, run: int, digests: frozenset[bytes], fingerprints: frozenset[int]) -> None:
        self.run = run
        self.digests = digests
        self.fingerprints = fingerprints

    def __repr__(self) -> str:
        return "_Runs(<hidden>)"


def _permutation() -> bytes:
    """A uniformly random permutation of the 256 byte values (``ApiKey._table``), from one ``os.urandom`` draw.

    A Fisher-Yates shuffle whose swap indexes come from 4-byte numbers by rejection, so no index is more likely than
    another. A number is rejected with a probability below 2**-24; the draw holds 64 spare numbers, and only more than
    64 rejections in one shuffle (never in practice) draws again. Called only from ``ApiKey.__init__``: while it runs,
    the frames under it hold the plain key anyway, and once it returns no frame holds the table or the random bytes."""
    table = bytearray(range(256))
    pool = memoryview(os.urandom(4 * (255 + 64))).cast("I")
    at = 0
    for i in range(255, 0, -1):
        n = i + 1
        limit = 2**32 - 2**32 % n  # the largest multiple of n not above 2**32: below it, r % n is uniform
        while True:
            if at == len(pool):
                pool, at = memoryview(os.urandom(4 * 64)).cast("I"), 0
            r = pool[at]
            at += 1
            if r < limit:
                break
        j = r % n
        table[i], table[j] = table[j], table[i]
    return bytes(table)


class ApiKey:
    """The API key, held so that nothing reachable from it shows the key in plain text: an error tracker that records
    frame locals (to any depth, attributes and slots included) or a debug log finds only random bytes, digests and
    fingerprints, none of which gives the key back without the random bytes kept next to it. This is obfuscation
    against serialized locals, not encryption: the mask sits next to the masked bytes.

    The key is kept XOR-ed with a random mask of its length. ``bearer()`` gives the ``Authorization`` value at the one
    place that sends it. ``shares(text)`` tells whether ``text`` holds a run of the key (12 characters in a row, or the
    whole of a shorter key) by comparing salted digests of the runs, so the check needs no plain copy either. Its
    prefilter compares the CRC32 of each gram (a short piece of a run) after a random byte substitution (``_table``):
    CRC32 alone is affine, so the CRCs of a key's grams would give the key back, a few dozen tries per character; after
    the substitution they show at most which of the key's bytes are equal. Digests and fingerprints stay in ``_Runs``
    objects (hidden repr); no frame of ``shares`` binds them, or a gram of the key, to a local."""

    __slots__ = ("_mask", "_masked", "_salt", "_table", "_plain", "_lower")

    RUN = 12
    # Text is read in pieces of this many grams, and the windows already digested are forgotten after each piece, so a
    # multi-megabyte error body costs no more memory than one piece.
    PIECE_GRAMS = 65536

    def __init__(self, key: str) -> None:
        raw = key.encode("utf-8", "surrogatepass")
        self._mask = os.urandom(len(raw))
        self._masked = (int.from_bytes(raw, "big") ^ int.from_bytes(self._mask, "big")).to_bytes(len(raw), "big")
        self._salt = os.urandom(16)
        self._table = _permutation()
        self._plain = self._runs_of(key)
        self._lower = self._runs_of(key.lower())  # its own run length: key.lower() can be longer than the key

    def _digest(self, text: str) -> bytes:
        return hashlib.blake2b(text.encode("utf-8", "surrogatepass"), key=self._salt, digest_size=16).digest()

    def _runs_of(self, key: str) -> _Runs:
        """The run length, the digests of the key's runs, and the fingerprints of its grams (every substring of the gram
        length ``(run + 1) // 2``): the CRC32 of the gram's UTF-32 bytes after the substitution ``_table``."""
        run = min(self.RUN, len(key))
        if not run:
            return _Runs(0, frozenset(), frozenset())
        gram = (run + 1) // 2
        return _Runs(
            run,
            frozenset(self._digest(key[i : i + run]) for i in range(len(key) - run + 1)),
            frozenset(
                zlib.crc32(key[i : i + gram].encode("utf-32-le", "surrogatepass").translate(self._table))
                for i in range(len(key) - gram + 1)
            ),
        )

    def bearer(self) -> str:
        """``Bearer <key>``, the ``Authorization`` header's value."""
        n = len(self._mask)
        plain = int.from_bytes(self._masked, "big") ^ int.from_bytes(self._mask, "big")
        return "Bearer " + plain.to_bytes(n, "big").decode("utf-8", "surrogatepass")

    def shares(self, text: str, *, lower: bool = False) -> bool:
        """True when ``text`` holds a run of the key (``lower``: a run of the key in lower case).

        Linear in ``len(text)``, with the scan in C: any ``run`` characters in a row hold one whole gram (``(run + 1)
        // 2`` characters) that starts at a multiple of the gram length. So only those aligned grams of ``text`` are
        compared, by fingerprint, with every gram of the key, and only around a matching one are runs digested and
        compared. The answer equals the plain check (is one of the key's runs a substring of ``text``): no false
        negative. The key's digests and fingerprints are read from ``runs`` (a ``_Runs``) where they are used, never
        bound to a local of this frame, so an interruption mid-scan leaves none of them in its traceback."""
        runs = self._lower if lower else self._plain
        if not runs.run or len(text) < runs.run:
            return False
        gram = (runs.run + 1) // 2
        pattern = re.compile(b".{%d}" % (4 * gram), re.DOTALL)
        step = gram * self.PIECE_GRAMS
        checked: set[str] = set()
        for start in range(0, len(text), step):
            piece = text[start : start + step].encode("utf-32-le", "surrogatepass")
            grams = pattern.findall(piece.translate(self._table))
            # the indexes of the grams whose fingerprint is one of the key's (C iterators: no fingerprint in a local)
            for k in itertools.compress(itertools.count(), map(runs.fingerprints.__contains__, map(zlib.crc32, grams))):
                at = start + k * gram  # the runs that hold this whole gram start from at + gram - run up to at
                for i in range(max(0, at + gram - runs.run), min(at, len(text) - runs.run) + 1):
                    window = text[i : i + runs.run]
                    if window not in checked:
                        checked.add(window)
                        if self._digest(window) in runs.digests:
                            return True
            checked.clear()
        return False

    def __repr__(self) -> str:
        return "ApiKey(<hidden>)"


@dataclass(frozen=True)
class KeyedRequest(HttpRequest):
    """The request the SDK hands ``HttpxTransport`` and ``AsyncHttpxTransport``, and a wrapper of one that declares
    ``keyed_requests``: no ``authorization`` in ``headers``, the key in ``key``, which ``HttpxTransport`` and
    ``AsyncHttpxTransport`` send through ``httpx.Auth``. ``dataclasses.replace`` keeps ``key``."""

    key: ApiKey | None = field(default=None, repr=False, compare=False)


def authorized(request: HttpRequest) -> HttpRequest:
    """The request as a custom transport gets it: a plain ``HttpRequest`` with ``authorization: Bearer <key>`` in its
    headers. The SDK builds it in the transport call's argument, so none of its frames keeps it in a local."""
    key = getattr(request, "key", None)
    if key is None:
        return request
    return HttpRequest(
        request.method,
        request.url,
        {**request.headers, "authorization": key.bearer()},
        request.content,
        request.timeout,
        request.transfer,
    )


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """A header by its name in any case: a transport of the caller's own may hand the names over as they came."""
    wanted = name.lower()
    return next((value for key, value in headers.items() if key.lower() == wanted), None)


@dataclass(frozen=True)
class HttpResponse:
    status: int
    content: bytes = field(repr=False)
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    """Header names in lower case."""

    def header(self, name: str) -> str | None:
        return _header(self.headers, name)


class HttpStream:
    """An answer whose body is read in chunks. ``chunks`` yields bytes and raises ``TransportError`` on a failure;
    ``close()`` releases the connection (also when the body was not read)."""

    def __init__(
        self, status: int, headers: Mapping[str, str], chunks: Iterator[bytes], close: Callable[[], None]
    ) -> None:
        self.status = status
        self.headers = headers
        """Header names in lower case."""
        self.chunks = chunks
        self._close = close

    def header(self, name: str) -> str | None:
        return _header(self.headers, name)

    def close(self) -> None:
        self._close()

    def __repr__(self) -> str:
        return f"HttpStream(status={self.status})"


class AsyncHttpStream:
    """The async twin of ``HttpStream``: ``chunks`` is an async iterator, ``aclose()`` releases the connection."""

    def __init__(
        self,
        status: int,
        headers: Mapping[str, str],
        chunks: AsyncIterator[bytes],
        aclose: Callable[[], Awaitable[None]],
    ) -> None:
        self.status = status
        self.headers = headers
        self.chunks = chunks
        self._aclose = aclose

    def header(self, name: str) -> str | None:
        return _header(self.headers, name)

    async def aclose(self) -> None:
        await self._aclose()

    def __repr__(self) -> str:
        return f"AsyncHttpStream(status={self.status})"


class TransportError(Exception):
    """The request got no HTTP answer."""

    def __init__(self, message: str, *, timeout: bool = False) -> None:
        super().__init__(message)
        self.timeout = timeout


class Transport(Protocol):
    """``send`` and ``close``. A transport may also declare ``keyed_requests``, read once when the client is created.

    When it is ``True`` (the value, not just truthy), the client hands ``send`` a ``KeyedRequest``: no
    ``authorization`` in ``headers``, the key in ``key``. Declare it only in a wrapper that hands every request on,
    unchanged or through ``dataclasses.replace`` (which keeps ``key``), to a transport that takes it too:
    ``HttpxTransport``, ``AsyncHttpxTransport`` or another such wrapper. For example a property returning
    ``getattr(self._inner, "keyed_requests", False) is True``. Without it a transport gets the plain header."""

    def send(self, request: HttpRequest) -> HttpResponse: ...

    def close(self) -> None: ...


class AsyncTransport(Protocol):
    """``send`` and ``aclose``; ``keyed_requests`` as for ``Transport``."""

    async def send(self, request: HttpRequest) -> HttpResponse: ...

    async def aclose(self) -> None: ...


def _lower(headers: Mapping[str, str]) -> dict[str, str]:
    return {k.lower(): v for k, v in headers.items()}


# The drain allowance: bytes still in the kernel's send buffers when a write returned are not visible
# to us, so a write that waits for room, and the wait for the answer after the last byte, get
# timeout + min(size, 4 MiB) / 128 KiB/s instead of timeout (the same numbers in every SDK).
UPLOAD_RATE = 131072
DRAIN_CAP = 4 * 1024 * 1024
# Request bodies larger than this go to httpx in slices of this size: each slice's write has its own timeout
# (httpcore's anyio backend writes one buffer under one timeout), and a JSON call can stop between slices.
SLICE = 65536


def drain_allowance(request: HttpRequest) -> float:
    """Seconds a request body may sit in send buffers: ``min(size, 4 MiB) / 128 KiB/s`` (0 without a body)."""
    return min(len(request.content or b""), DRAIN_CAP) / UPLOAD_RATE


def attempt_bound(request: HttpRequest) -> float:
    """A JSON call's whole-attempt bound: ``timeout`` plus the drain allowance of its body (a large
    ``bulk.create(emails=…)``), so the answer to a body the server already has is not given up on too early."""
    return request.timeout + drain_allowance(request)


def _timeouts(httpx: object, request: HttpRequest) -> object:
    """httpx's per-operation timeouts. Transfers: idle, and an upload's writes and its wait for the answer also cover
    the drain allowance. JSON calls: the attempt bound (the SDK keeps a deadline on the whole attempt as well)."""
    if not request.transfer:
        return httpx.Timeout(attempt_bound(request))  # type: ignore[attr-defined]
    if request.content:
        slow = request.timeout + drain_allowance(request)
        return httpx.Timeout(request.timeout, write=slow, read=slow)  # type: ignore[attr-defined]
    return httpx.Timeout(request.timeout)  # type: ignore[attr-defined]


def _idle_body_reads(response: object, timeout: float) -> None:
    """Once an upload's answer head arrived, its body reads are idle-bounded by ``timeout`` again: httpcore
    takes the read timeout from the request's extensions when it starts reading the body."""
    extensions = getattr(getattr(response, "request", None), "extensions", None)
    timeouts = extensions.get("timeout") if isinstance(extensions, dict) else None
    if isinstance(timeouts, dict):
        timeouts["read"] = timeout


def _body(request: HttpRequest, deadline: float | None = None) -> tuple[dict[str, str], object]:
    """Headers and content for httpx: a large body as slices with an explicit ``content-length`` (never chunked).
    With a ``deadline`` (JSON calls) the upload stops between slices once it has passed."""
    headers = dict(request.headers)
    content = request.content
    if content is None or len(content) <= SLICE:
        return headers, content
    headers["content-length"] = str(len(content))
    view = memoryview(content)

    def slices() -> Iterator[bytes]:
        for i in range(0, len(view), SLICE):
            if deadline is not None and time.monotonic() > deadline:
                raise _timed_out()
            yield bytes(view[i : i + SLICE])

    return headers, slices()


def _async_body(request: HttpRequest) -> tuple[dict[str, str], object]:
    headers, content = _body(request)
    if not isinstance(content, Iterator):
        return headers, content
    pieces = content

    async def slices() -> AsyncIterator[bytes]:
        for piece in pieces:
            yield piece

    return headers, slices()


def _complete(response: object) -> bool:
    """The whole body has arrived (its raw bytes reached ``content-length``)."""
    length = getattr(response, "headers", {}).get("content-length", "")
    return length.isdigit() and getattr(response, "num_bytes_downloaded", -1) >= int(length)


def _capped(piece: bytes, chunk_size: int) -> Iterator[bytes]:
    for i in range(0, len(piece), chunk_size):
        yield piece[i : i + chunk_size]


_E = TypeVar("_E", bound=BaseException)
_P = ParamSpec("_P")
_R = TypeVar("_R")


def bare(error: _E) -> _E:
    """The same error, to be raised again after the ``except`` block that caught it: without its traceback, cause and
    context."""
    error.__cause__ = error.__context__ = None
    error.__suppress_context__ = False
    return error.with_traceback(None)


def _own_errors(send: Callable[_P, _R]) -> Callable[_P, _R]:
    """A transport's method whose errors other than ``TransportError`` are raised from here (``bare``)."""

    @functools.wraps(send)
    def call(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        failed: BaseException
        try:
            return send(*args, **kwargs)
        except TransportError:
            raise
        except BaseException as error:  # noqa: BLE001 - raised again below
            failed = error
        try:
            raise bare(failed)
        finally:
            del failed  # no reference cycle

    return call


def _own_async_errors(send: Callable[_P, Coroutine[Any, Any, _R]]) -> Callable[_P, Coroutine[Any, Any, _R]]:
    """The async twin of ``_own_errors``."""

    @functools.wraps(send)
    async def call(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        failed: BaseException
        try:
            return await send(*args, **kwargs)
        except TransportError:
            raise
        except BaseException as error:  # noqa: BLE001 - raised again below, a cancellation too
            failed = error
        try:
            raise bare(failed)
        finally:
            del failed  # no reference cycle

    return call


def _timed_out() -> TransportError:
    return TransportError("The request timed out.", timeout=True)


def _unreachable() -> TransportError:
    return TransportError("The API could not be reached.")


@functools.lru_cache(maxsize=None)
def _bearer_auth_type(httpx: Any) -> Any:
    class BearerAuth(httpx.Auth):  # type: ignore[misc, name-defined]
        """Adds ``Authorization`` when httpx sends the request and takes it off the request again once the answer's
        head arrived or the send failed (httpx closes the flow either way), so the request that an answer, a stream
        or an error keeps no longer holds the key. httpx's ``Headers`` repr masks it meanwhile."""

        def __init__(self, key: ApiKey) -> None:
            self._key = key

        def __repr__(self) -> str:
            return "BearerAuth(<hidden>)"

        def sync_auth_flow(self, request: Any) -> Iterator[Any]:
            request.headers["authorization"] = self._key.bearer()
            try:
                yield request
            finally:
                request.headers.pop("authorization", None)

        async def async_auth_flow(self, request: Any) -> AsyncIterator[Any]:
            request.headers["authorization"] = self._key.bearer()
            try:
                yield request
            finally:
                request.headers.pop("authorization", None)

    return BearerAuth


def _auth(httpx: Any, request: HttpRequest) -> Any:
    """httpx's ``auth=`` for ``request``: the key's ``BearerAuth`` for a ``KeyedRequest``, else the client's default
    (a plain ``HttpRequest`` carries its own ``authorization`` header)."""
    key = getattr(request, "key", None)
    if key is None:
        return httpx.USE_CLIENT_DEFAULT
    return _bearer_auth_type(httpx)(key)


# Each process has its own connections and threads (a client the caller made stays the caller's). Not the connections on
# macOS: a forked process cannot make a new httpx client there.
_NEW_CLIENT_AFTER_FORK = sys.platform != "darwin"
_TRANSPORTS: weakref.WeakSet[Any] = weakref.WeakSet()


def _after_fork_in_child() -> None:
    for transport in list(_TRANSPORTS):
        transport._after_fork()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


# How long an unused connection stays open for the next call. httpx's own default, 5 s, made a program that checks an
# address every few seconds open a new connection for each (two or three round trips more). A minute is our choice: the
# service keeps one for longer, and httpx sees a connection the service has closed before it uses it. httpx's 5 s where
# a forked process goes on with its parent's client, so the two share a connection no longer than they did.
KEEP_ALIVE_S = 60.0 if _NEW_CLIENT_AFTER_FORK else 5.0


def _options(httpx: Any) -> dict[str, Any]:
    """The options of a client of our own (never a caller's): httpx's default pool sizes, kept ``KEEP_ALIVE_S``."""
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=KEEP_ALIVE_S)
    return {"follow_redirects": False, "limits": limits}


class HttpxTransport:
    """Synchronous transport on ``httpx.Client``.

    Redirects are never followed, also with a caller's client created with ``follow_redirects=True``. ``timeout``
    bounds a JSON call's whole attempt: connect, send, the answer's head and its full body (a server trickling bytes
    cannot keep it alive; the attempt runs on a worker thread, so the bound holds in every phase, and an answer that
    has fully arrived is never thrown away). For transfers it is httpx's per-operation (idle) timeout, with an
    upload's drain allowance.
    """

    def __init__(self, client: httpx.Client | None = None) -> None:
        import httpx

        self._httpx = httpx
        self._http: httpx.Client | None = client or httpx.Client(**_options(httpx))
        self._owns_client = client is None
        self._idle: deque[Worker] = deque()
        _TRANSPORTS.add(self)

    @property
    def _client(self) -> httpx.Client:
        if self._http is None:
            self._http = self._httpx.Client(**_options(self._httpx))
        return self._http

    def _after_fork(self) -> None:
        self._idle = deque()
        if self._owns_client and _NEW_CLIENT_AFTER_FORK:
            self._parents = self._http  # never closed here: the connections are the parent's
            self._http = None

    @property
    def keyed_requests(self) -> bool:
        """``True``: the client hands this transport a ``KeyedRequest``. A subclass gets the plain header (it counts as
        a transport of your own) unless it declares ``keyed_requests = True`` in its class body."""
        return type(self) is HttpxTransport

    @_own_errors
    def send(self, request: HttpRequest) -> HttpResponse:
        httpx = self._httpx
        try:
            return self._transfer(request) if request.transfer else self._json(request)
        except httpx.TimeoutException as exc:
            raise _timed_out() from exc
        except httpx.HTTPError as exc:
            raise _unreachable() from exc

    def _transfer(self, request: HttpRequest) -> HttpResponse:
        with self._client.stream(
            request.method,
            request.url,
            headers=dict(request.headers),
            content=request.content,
            timeout=_timeouts(self._httpx, request),  # type: ignore[arg-type]
            auth=_auth(self._httpx, request),
            follow_redirects=False,
        ) as r:
            if request.content:
                _idle_body_reads(r, request.timeout)
            return HttpResponse(status=r.status_code, content=r.read(), headers=_lower(r.headers))

    def _json(self, request: HttpRequest) -> HttpResponse:
        deadline = time.monotonic() + attempt_bound(request)

        def attempt() -> HttpResponse:
            headers, content = _body(request, deadline)
            with self._client.stream(
                request.method,
                request.url,
                headers=headers,
                content=content,  # type: ignore[arg-type]
                timeout=_timeouts(self._httpx, request),  # type: ignore[arg-type]
                auth=_auth(self._httpx, request),
                follow_redirects=False,
            ) as r:
                parts: list[bytes] = []
                for chunk in r.iter_bytes():
                    parts.append(chunk)
                    if time.monotonic() > deadline and not _complete(r):
                        raise _timed_out()
                return HttpResponse(status=r.status_code, content=b"".join(parts), headers=_lower(r.headers))

        worker = self._take_worker()
        try:
            return worker.call(attempt, deadline - time.monotonic())
        except Stalled:  # e.g. an answer head trickled a byte at a time; the abandoned worker releases it
            raise _timed_out() from None
        finally:
            self._park(worker)

    def _take_worker(self) -> Worker:
        try:
            return self._idle.pop()
        except IndexError:
            return Worker()

    def _park(self, worker: Worker) -> None:
        if worker.free and len(self._idle) < 4:
            self._idle.append(worker)
        else:
            worker.stop()

    @_own_errors
    def stream(self, request: HttpRequest, chunk_size: int) -> HttpStream:
        httpx = self._httpx
        try:
            built = self._client.build_request(
                request.method,
                request.url,
                headers=dict(request.headers),
                content=request.content,
                timeout=request.timeout,
            )
            r = self._client.send(built, stream=True, auth=_auth(httpx, request), follow_redirects=False)
        except httpx.TimeoutException as exc:
            raise _timed_out() from exc
        except httpx.HTTPError as exc:
            raise _unreachable() from exc

        def chunks() -> Iterator[bytes]:
            try:
                # each piece as it arrives, at most chunk_size: httpx's iter_bytes(chunk_size) would hold bytes back
                # until a whole chunk is in, so a slow but progressing body would look idle to the read timeout
                for piece in r.iter_bytes():
                    yield from _capped(piece, chunk_size)
            except httpx.TimeoutException as exc:
                raise _timed_out() from exc
            except (httpx.HTTPError, httpx.StreamError) as exc:
                raise _unreachable() from exc

        return HttpStream(r.status_code, _lower(r.headers), chunks(), r.close)

    def close(self) -> None:
        while True:
            try:
                self._idle.pop().stop()
            except IndexError:
                break
        if self._owns_client:
            self._client.close()


class AsyncHttpxTransport:
    """Asynchronous transport on ``httpx.AsyncClient``. Redirects are never followed, as with ``HttpxTransport``;
    the client bounds a JSON call's whole attempt with ``timeout``. A large body is sent in 64 KiB slices, so each
    write has its own timeout and a slow but progressing upload is never cut (with its drain allowance).

    Each event loop gets an ``httpx.AsyncClient`` of its own: a connection works only in the loop that opened it, and a
    check sent on one of a loop that has ended (one ``asyncio.run`` per job) could be charged and its answer lost.
    """

    def __init__(self, client: httpx.AsyncClient | None = None) -> None:
        import httpx

        self._httpx = httpx
        self._http: httpx.AsyncClient | None = client  # the caller's, or our own once closed
        self._owns_client = client is None
        self._by_loop: dict[asyncio.AbstractEventLoop, httpx.AsyncClient] = {}
        # the first loop's, made here (it opens nothing yet): a proxy or certificate setting httpx refuses shows when
        # your program makes the client, not in its first check
        self._first = [] if client is not None else [httpx.AsyncClient(**_options(httpx))]
        _TRANSPORTS.add(self)

    @property
    def _client(self) -> httpx.AsyncClient:
        if self._http is not None:
            return self._http
        loop = asyncio.get_running_loop()
        http = self._by_loop.get(loop)
        if http is None:
            for ended in [known for known in list(self._by_loop) if known.is_closed()]:
                self._by_loop.pop(ended, None)  # not closed: that needs its loop
            try:
                http = self._first.pop()
            except IndexError:
                http = self._httpx.AsyncClient(**_options(self._httpx))
            self._by_loop[loop] = http
        return http

    def _after_fork(self) -> None:
        if self._owns_client and _NEW_CLIENT_AFTER_FORK:
            self._parents = self._by_loop  # never closed here: the connections are the parent's
            self._by_loop = {}

    @property
    def keyed_requests(self) -> bool:
        """``True``: the client hands this transport a ``KeyedRequest``. A subclass gets the plain header (it counts as
        a transport of your own) unless it declares ``keyed_requests = True`` in its class body."""
        return type(self) is AsyncHttpxTransport

    @_own_async_errors
    async def send(self, request: HttpRequest) -> HttpResponse:
        httpx = self._httpx
        headers, content = _async_body(request)
        try:
            async with self._client.stream(
                request.method,
                request.url,
                headers=headers,
                content=content,  # type: ignore[arg-type]
                timeout=_timeouts(httpx, request),  # type: ignore[arg-type]
                auth=_auth(httpx, request),
                follow_redirects=False,
            ) as r:
                if request.transfer and request.content:
                    _idle_body_reads(r, request.timeout)
                return HttpResponse(status=r.status_code, content=await r.aread(), headers=_lower(r.headers))
        except httpx.TimeoutException as exc:
            raise _timed_out() from exc
        except httpx.HTTPError as exc:
            raise _unreachable() from exc

    @_own_async_errors
    async def stream(self, request: HttpRequest, chunk_size: int) -> AsyncHttpStream:
        httpx = self._httpx
        try:
            built = self._client.build_request(
                request.method,
                request.url,
                headers=dict(request.headers),
                content=request.content,
                timeout=request.timeout,
            )
            r = await self._client.send(built, stream=True, auth=_auth(httpx, request), follow_redirects=False)
        except httpx.TimeoutException as exc:
            raise _timed_out() from exc
        except httpx.HTTPError as exc:
            raise _unreachable() from exc

        async def chunks() -> AsyncIterator[bytes]:
            try:
                async for piece in r.aiter_bytes():
                    for chunk in _capped(piece, chunk_size):
                        yield chunk
            except httpx.TimeoutException as exc:
                raise _timed_out() from exc
            except (httpx.HTTPError, httpx.StreamError) as exc:
                raise _unreachable() from exc

        return AsyncHttpStream(r.status_code, _lower(r.headers), chunks(), r.aclose)

    async def aclose(self) -> None:
        if self._owns_client:
            self._http = self._client
            await self._http.aclose()
