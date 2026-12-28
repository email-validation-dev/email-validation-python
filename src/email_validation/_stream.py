"""Results streams: the SDK, not only the transport, bounds the wait for the answer and for every read.

A synchronous transport's blocking calls run on one worker thread per stream, so the caller waits at most
``timeout`` for the headers and for each chunk (pull-based: nothing is read while the caller is busy). The async
stream bounds the same steps with ``asyncio.wait_for``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

from ._core import cause_without_key, detached
from ._transport import ApiKey, AsyncHttpStream, HttpResponse, HttpStream, TransportError
from ._worker import Stalled, Worker
from .errors import APIConnectionError, EmailValidationError

def buffered(resp: HttpResponse, chunk_size: int) -> HttpStream:
    """A whole answer from ``send`` (a transport without ``stream``) presented as a stream."""
    body = resp.content

    def chunks() -> Iterator[bytes]:
        for i in range(0, len(body), chunk_size):
            yield body[i : i + chunk_size]

    return HttpStream(resp.status, resp.headers, chunks(), lambda: None)


def async_buffered(resp: HttpResponse, chunk_size: int) -> AsyncHttpStream:
    body = resp.content

    async def chunks() -> AsyncIterator[bytes]:
        for i in range(0, len(body), chunk_size):
            yield body[i : i + chunk_size]

    async def aclose() -> None:
        return None

    return AsyncHttpStream(resp.status, resp.headers, chunks(), aclose)


def read_failure(exc: BaseException) -> APIConnectionError:
    """A failure while a body is read, as the SDK's error (``timeout`` or ``connection_error``)."""
    if isinstance(exc, (Stalled, asyncio.TimeoutError)) or (isinstance(exc, TransportError) and exc.timeout):
        return APIConnectionError("The request timed out.", status=0, code="timeout")
    return APIConnectionError("The API could not be reached.", status=0, code="connection_error")


def read_all(stream: HttpStream, worker: Worker | None, timeout: float) -> bytes:
    """The rest of a body (an error answer), each read bounded; a failure is a ``TransportError``."""
    parts: list[bytes] = []
    try:
        while True:
            try:
                if worker is None:
                    chunk = next(stream.chunks)
                else:
                    chunk = worker.call(lambda: next(stream.chunks), timeout)
            except StopIteration:
                return b"".join(parts)
            parts.append(chunk)
    except Stalled:
        raise TransportError("The request timed out.", timeout=True) from None
    except TransportError:
        raise
    except Exception as exc:
        raise TransportError("The API could not be reached.") from exc


async def async_read_all(stream: AsyncHttpStream, timeout: float) -> bytes:
    parts: list[bytes] = []
    try:
        while True:
            try:
                chunk = await asyncio.wait_for(stream.chunks.__anext__(), timeout)
            except StopAsyncIteration:
                return b"".join(parts)
            parts.append(chunk)
    except asyncio.TimeoutError:
        raise TransportError("The request timed out.", timeout=True) from None
    except TransportError:
        raise
    except Exception as exc:
        raise TransportError("The API could not be reached.") from exc


Opener = Callable[[], "tuple[HttpStream, Worker | None]"]


class ResultsStream:
    """The result CSV as byte chunks, from ``bulk.results_stream``. Use it as a context manager::

        with ev.bulk.results_stream(job_id) as chunks:
            for chunk in chunks:
                out.write(chunk)

    The request is sent on entering (or on the first iteration). Each read waits at most ``timeout`` seconds for
    data (the client's, or the call's ``request_timeout``), with no limit while your code is busy between reads. A
    failure while reading raises ``APIConnectionError`` (``timeout`` or ``connection_error``) and is never retried
    once a chunk reached you; the stream never ends early as if the file were complete.
    """

    def __init__(self, opener: Opener, timeout: float, key: ApiKey | None = None) -> None:
        self._opener = opener
        self._timeout = timeout
        self._key = key  # a read failure's cause is kept only when it quotes no run of it
        self._stream: HttpStream | None = None
        self._worker: Worker | None = None
        self._done = False
        self._cut = False  # a read is under way, or did not end with a chunk

    def __repr__(self) -> str:
        state = "closed" if self._done else ("open" if self._stream else "not sent")
        return f"ResultsStream({state})"

    def _open(self) -> HttpStream:
        if self._done:
            raise ValueError("the results stream is closed")
        if self._stream is None:
            self._stream, self._worker = self._opener()
        return self._stream

    @property
    def status(self) -> int:
        """The answer's HTTP status (200, or 206 for a range); sends the request if needed."""
        return self._open().status

    @property
    def headers(self) -> dict[str, str]:
        """The answer's headers, names in lower case; sends the request if needed."""
        return dict(self._open().headers)

    def __enter__(self) -> ResultsStream:
        self._open()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __iter__(self) -> Iterator[bytes]:
        self._open()
        return self

    def __next__(self) -> bytes:
        if self._cut:
            self.close()
            raise ValueError("the results stream is closed")
        if self._done:
            raise StopIteration
        stream = self._open()
        self._cut = True
        try:
            if self._worker is None:
                chunk = next(stream.chunks)
            else:
                chunk = self._worker.call(lambda: next(stream.chunks), self._timeout)
        except StopIteration:
            self._cut = False
            self.close()
            raise
        except EmailValidationError:
            self.close()
            raise
        except Exception as exc:
            failure = detached(read_failure(exc), cause_without_key(exc, self._key))
        except BaseException:  # an interruption ends the stream
            self.close()
            raise
        else:
            self._cut = False
            return chunk
        # after the except block: neither the error raised nor an interruption of the close (KeyboardInterrupt) has the
        # read's error as its context
        self.close()
        raise failure

    def read(self) -> bytes:
        """The rest of the body in one ``bytes`` (prefer iterating for large files)."""
        return b"".join(self)

    def close(self) -> None:
        """Releases the connection; safe to call more than once."""
        if self._done:
            return
        self._done = True
        stream, worker = self._stream, self._worker
        self._stream = self._worker = None
        if stream is not None:
            try:
                stream.close()
            except Exception:
                pass
        if worker is not None:
            worker.stop()


AsyncOpener = Callable[[], Awaitable[AsyncHttpStream]]


class AsyncResultsStream:
    """The async twin of ``ResultsStream``::

        async with ev.bulk.results_stream(job_id) as chunks:
            async for chunk in chunks:
                out.write(chunk)

    Cancelling the task while it reads raises ``asyncio.CancelledError`` (never a stream that ends as if complete).
    """

    def __init__(self, opener: AsyncOpener, timeout: float, key: ApiKey | None = None) -> None:
        self._opener = opener
        self._timeout = timeout
        self._key = key
        self._stream: AsyncHttpStream | None = None
        self._done = False
        self._cut = False  # a read is under way, or did not end with a chunk

    def __repr__(self) -> str:
        state = "closed" if self._done else ("open" if self._stream else "not sent")
        return f"AsyncResultsStream({state})"

    async def _open(self) -> AsyncHttpStream:
        if self._done:
            raise ValueError("the results stream is closed")
        if self._stream is None:
            self._stream = await self._opener()
        return self._stream

    @property
    def status(self) -> int:
        """The answer's HTTP status (after entering the context)."""
        if self._stream is None:
            raise ValueError("enter the stream (async with) first")
        return self._stream.status

    @property
    def headers(self) -> dict[str, str]:
        if self._stream is None:
            raise ValueError("enter the stream (async with) first")
        return dict(self._stream.headers)

    async def __aenter__(self) -> AsyncResultsStream:
        await self._open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    def __aiter__(self) -> AsyncResultsStream:
        return self

    async def __anext__(self) -> bytes:
        if self._cut:
            await self.aclose()
            raise ValueError("the results stream is closed")
        if self._done:
            raise StopAsyncIteration
        stream = await self._open()
        self._cut = True
        try:
            chunk = await asyncio.wait_for(stream.chunks.__anext__(), self._timeout)
        except StopAsyncIteration:
            self._cut = False
            await self.aclose()
            raise
        except GeneratorExit:  # nothing can be awaited any more
            raise
        except EmailValidationError:
            await self.aclose()
            raise
        except Exception as exc:
            failure = detached(read_failure(exc), cause_without_key(exc, self._key))
        except BaseException:  # a cancellation or an interruption ends the stream
            await self.aclose()
            raise
        else:
            self._cut = False
            return chunk
        # after the except block: neither the error raised nor a cancellation of the close has the read's error as its
        # context
        await self.aclose()
        raise failure

    async def read(self) -> bytes:
        return b"".join([chunk async for chunk in self])

    async def aclose(self) -> None:
        if self._done:
            return
        self._done = True
        stream, self._stream = self._stream, None
        if stream is not None:
            try:
                await stream.aclose()
            except Exception:
                pass
