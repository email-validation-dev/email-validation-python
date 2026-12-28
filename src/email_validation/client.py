"""Synchronous client.

Retries: our answers 429 and 503 are never charged, so they are retried with backoff (honouring ``Retry-After``) up to
``max_retries`` times unless the requested wait is longer than ``max_retry_wait`` seconds. Network failures, and a 429
or 503 of something in between (a proxy, a gateway), are retried only for reads (GET) and for ``bulk.create``, whose ``Idempotency-Key`` makes a second upload the first job:
another call that reached the service may already have been charged.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from typing import Any, cast

from . import _core
from ._stream import ResultsStream, Stalled, Worker, buffered, read_all
from ._transport import HttpRequest, HttpResponse, HttpStream, Transport, TransportError, authorized
from .constants import TERMINAL_BULK_JOB_STATUSES
from .errors import APIConnectionError, EmailValidationError
from .types import BatchItem, BulkJob, BulkJobPage, Credits, ServiceStatus, UsageResponse, ValidationResult

DEFAULT_CHUNK_SIZE = 65536


class EmailValidation:
    """Client for the email-validation.org REST API.

    >>> ev = EmailValidation(os.environ["EV_API_KEY"])
    >>> ev.validate("accepted@sandbox.email-validation.org")["status"]

    ``timeout`` (seconds, default 30) bounds each attempt of a JSON call as a whole; for uploads, results
    downloads and ``validate_batch`` it is an idle timeout (no byte sent or received for that long). Every method takes
    ``request_timeout=`` to replace it for that one call. ``sleep`` and ``clock`` are injectable for tests.
    """

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str | None = None,
        timeout: float = 30.0,
        max_retries: int = 2,
        max_retry_wait: float = 10.0,
        transport: Transport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        try:
            key = _core.hidden_key(api_key)
        finally:
            del api_key
        self._config = _core.Config.build(
            key,
            base_url=base_url,
            timeout=timeout,
            max_retries=max_retries,
            max_retry_wait=max_retry_wait,
            clock=clock,
        )
        from ._transport import HttpxTransport

        if transport is None:
            transport = HttpxTransport()
        self._transport = transport
        # our own httpx transport, and a wrapper that declares it hands requests on to one, takes the key as an ApiKey;
        # any other transport gets it in the request's headers
        self._keyed = getattr(transport, "keyed_requests", False) is True
        self._sleep = sleep
        self.bulk = BulkJobs(self)

    def __repr__(self) -> str:
        return f"EmailValidation(base_url={self._config.base_url!r})"

    # ---- lifecycle ----

    def close(self) -> None:
        self._transport.close()

    def __enter__(self) -> EmailValidation:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- endpoints ----

    def validate(
        self,
        email: str,
        *,
        ip_address: str | None = None,
        timeout: int | None = None,
        fresh: bool | None = None,
        request_timeout: float | None = None,
    ) -> ValidationResult:
        """Checks one address. Costs 1 credit unless the result is ``unknown`` or the answer is local (free).

        ``timeout`` (5–15 s) is the time the service may spend on the check; keep the client's ``timeout`` a few
        seconds above it. ``fresh=True`` checks the address again even when it was checked in the last 12 months
        (by default such a check's definite result may be returned instead; ``processed_at`` is when the answer was
        produced).
        """
        body = _core.validate_body(email, ip_address, timeout, fresh)
        return cast(
            ValidationResult,
            self._json("POST", "/v1/validate", json_body=body, request_timeout=request_timeout),
        )

    def validate_batch(
        self,
        emails: Sequence[str],
        *,
        timeout: int | None = None,
        fresh: bool | None = None,
        request_timeout: float | None = None,
    ) -> list[BatchItem]:
        """Checks up to 25 addresses in one call and returns one item per address, in the order you sent them:
        ``{"index", "result", "error"}``, with ``error`` set when that address could not be checked. Each address costs
        what ``validate`` costs.

        The answer arrives line by line, so the client's ``timeout`` is the longest wait for the next line. An answer that
        breaks off keeps the results that arrived; the other addresses get a ``connection_error`` or ``timeout`` item
        (their check may still have been charged). Nothing is sent again once the answer began. For longer lists use
        ``bulk.create``.
        """
        body = _core.batch_body(emails, timeout, fresh)
        request = self._request(
            "POST",
            "/v1/validate/batch",
            json_body=body,
            accept="application/x-ndjson",
            transfer=True,
            request_timeout=request_timeout,
        )
        key = self._config.api_key
        reader = _core.BatchReader(len(body["emails"]), key)
        stream = ResultsStream(lambda: self._open_stream(request, DEFAULT_CHUNK_SIZE, None), request.timeout, key)
        with stream as chunks:
            status, request_id = chunks.status, chunks.headers.get("x-request-id")
            try:
                for chunk in chunks:
                    if reader.done:
                        break
                    reader.feed(chunk)
            except APIConnectionError as exc:
                reader.failure = exc
        return reader.items(status, request_id)

    def credits(self, *, request_timeout: float | None = None) -> Credits:
        """Balance, debt, pending credits and credit lots (soonest-expiring first)."""
        return cast(Credits, self._json("GET", "/v1/credits", request_timeout=request_timeout))

    def usage(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        group_by: str | None = None,
        request_timeout: float | None = None,
    ) -> UsageResponse:
        """Credit usage by day (default) or by API key. Dates are ``YYYY-MM-DD`` (UTC)."""
        query = {"from": from_date, "to": to_date, "group_by": group_by}
        return cast(UsageResponse, self._json("GET", "/v1/usage", query=query, request_timeout=request_timeout))

    def status(self, *, request_timeout: float | None = None) -> ServiceStatus:
        """Public service status."""
        return cast(ServiceStatus, self._json("GET", "/v1/status", request_timeout=request_timeout))

    # ---- plumbing ----

    def _request(self, method: str, path: str, *, request_timeout: float | None = None, **kwargs: Any) -> HttpRequest:
        return _core.build_request(self._config, method, path, timeout=request_timeout, **kwargs)

    def _json(self, method: str, path: str, **kwargs: Any) -> Any:
        return _core.decode_json(self._send(self._request(method, path, **kwargs)), self._config.api_key)


    def _outgoing(self, request: HttpRequest) -> HttpRequest:
        """The request as the transport takes it: ours, or one declaring ``keyed_requests``, a ``KeyedRequest`` (httpx
        adds the header from its ``ApiKey``), any other one with ``authorization`` in its headers. Called in the
        transport call's argument, so no frame of the SDK keeps a request with the key in plain text in a local."""
        return request if self._keyed else authorized(request)

    def _send(self, request: HttpRequest) -> HttpResponse:
        attempt = 0
        while True:
            failure: APIConnectionError | None = None
            retry: float | None = None
            try:
                resp = self._transport.send(self._outgoing(request))
            except TransportError as exc:
                retry = _core.connection_wait(request.method, attempt, self._config, _core.is_keyed(request))
                if retry is None:
                    failure = _core.connection_failure(exc.timeout, exc, self._config.api_key)
            # after the except block: neither the error raised nor an interruption of the retry wait (KeyboardInterrupt)
            # has the network error as its context
            if failure is not None:
                raise failure
            if retry is not None:
                self._sleep(retry)
                attempt += 1
                continue
            if 200 <= resp.status < 300:
                return resp
            error = _core.error_from_response(resp, self._config.clock, self._config.api_key)
            wait = _core.retry_wait(error, attempt, self._config, request.method, _core.is_keyed(request))
            if wait is None:
                raise error
            self._sleep(wait)
            attempt += 1

    def _stream_attempt(self, request: HttpRequest, chunk_size: int) -> tuple[HttpStream, Worker | None]:
        stream = getattr(self._transport, "stream", None)
        if stream is None:  # a transport without streaming: the whole body through send()
            return buffered(self._transport.send(self._outgoing(request)), chunk_size), None
        worker = Worker()
        try:
            return worker.call(lambda: stream(self._outgoing(request), chunk_size), request.timeout), worker
        except Stalled:
            raise TransportError("The request timed out.", timeout=True) from None
        except BaseException:
            worker.stop()
            raise

    def _open_stream(
        self, request: HttpRequest, chunk_size: int, range_header: str | None, *, whole: bool = False
    ) -> tuple[HttpStream, Worker | None]:
        """Sends a streamed request with the normal retry rules (all before the first chunk reaches the caller).

        ``whole``: the successful body is read here as well, so a failure while reading it is retried like one
        before the answer (a whole-body GET), and the stream returned holds it in one chunk."""
        attempt = 0
        while True:
            worker: Worker | None = None
            failure: APIConnectionError | None = None
            retry: float | None = None
            read: HttpStream | None = None  # a body read here (an error answer, or a whole one): released below
            try:
                stream, worker = self._stream_attempt(request, chunk_size)
                if 200 <= stream.status < 300:
                    try:
                        if request.headers.get("accept") == "text/csv":  # a batch answers with JSON lines
                            _core.check_csv_response(stream, self._config.api_key)
                        _core.check_range_response(stream, range_header, self._config.api_key)
                    except EmailValidationError:
                        _release(stream, worker)  # unread: a refused range can be the whole file
                        raise
                    if not whole:
                        return stream, worker
                read = stream
                body = read_all(stream, worker, request.timeout)
            except TransportError as exc:
                retry = _core.connection_wait(request.method, attempt, self._config)
                if retry is None:
                    failure = _core.connection_failure(exc.timeout, exc, self._config.api_key)
            except BaseException:
                if read is not None:
                    _release(read, worker)
                raise
            # after the except blocks: neither the error raised nor an interruption of the release or of the retry wait
            # (KeyboardInterrupt) has the network error as its context
            if read is not None:
                _release(read, worker)
            if failure is not None:
                raise failure
            if retry is not None:
                self._sleep(retry)
                attempt += 1
                continue
            if 200 <= stream.status < 300:
                return buffered(HttpResponse(stream.status, body, stream.headers), max(len(body), 1)), None
            error = _core.error_from_response(
                HttpResponse(stream.status, body, stream.headers), self._config.clock, self._config.api_key
            )
            wait = _core.retry_wait(error, attempt, self._config, request.method)
            if wait is None:
                raise error
            self._sleep(wait)
            attempt += 1


def _release(stream: HttpStream, worker: Worker | None) -> None:
    try:
        stream.close()
    except Exception:
        pass
    if worker is not None:
        worker.stop()


class BulkJobs:
    """``client.bulk``: create, list, get, start, cancel, results, results_stream, download, wait."""

    def __init__(self, client: EmailValidation) -> None:
        self._client = client

    def create(
        self,
        *,
        emails: Sequence[str] | None = None,
        file: bytes | bytearray | memoryview | str | os.PathLike[str] | Any | None = None,
        content_type: str = "text/csv",
        column: int | str | None = None,
        has_header: bool | None = None,
        start: bool | None = None,
        webhook_endpoint_id: str | None = None,
        idempotency_key: str | None = None,
        request_timeout: float | None = None,
    ) -> BulkJob:
        """Creates a job from ``emails`` (sent as JSON) or a CSV / plain-text ``file``. Needs the ``bulk`` scope.

        ``file`` is bytes, text (``str`` is the content, sent UTF-8), a path (``pathlib.Path``) or a binary file
        object (read to its end once, so a retry sends the same bytes with a ``Content-Length``).

        Sent with an ``Idempotency-Key``, the same on every attempt of this call, so a retry after a lost answer makes
        no second job. To be safe across two runs of your program, pass your own ``idempotency_key`` (1 to 255 visible
        ASCII characters), the same for the same list, such as the SHA-256 of the file.
        """
        args = _core.bulk_create_args(
            emails, file, content_type, column, has_header, start, webhook_endpoint_id, idempotency_key
        )
        return cast(BulkJob, self._client._json("POST", "/v1/bulk", request_timeout=request_timeout, **args))

    def list(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        request_timeout: float | None = None,
    ) -> BulkJobPage:
        """The jobs this API key created on this server, newest first, one page at a time: finds a job again when its id
        was lost. Pass ``next_cursor`` as ``cursor`` for the next page. Days are ``YYYY-MM-DD`` (UTC, included). Jobs of
        other keys and of the dashboard are not listed."""
        query = {"from": from_date, "to": to_date, "limit": limit, "cursor": cursor}
        return cast(
            BulkJobPage, self._client._json("GET", "/v1/bulk", query=query, request_timeout=request_timeout)
        )

    def get(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        return cast(BulkJob, self._client._json("GET", _core.job_path(job_id), request_timeout=request_timeout))

    def start(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        """Starts a job in ``ready``; credits are held now."""
        return cast(
            BulkJob, self._client._json("POST", _core.job_path(job_id, "/start"), request_timeout=request_timeout)
        )

    def cancel(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        """Cancels a job; unused credits are returned."""
        return cast(BulkJob, self._client._json("DELETE", _core.job_path(job_id), request_timeout=request_timeout))

    def _results_request(
        self,
        job_id: str,
        filter: str | Iterable[str] | None,  # noqa: A002
        columns: str | None,
        escape_formulas: bool | None,
        range: str | None,  # noqa: A002
        request_timeout: float | None,
        stream: bool = False,
    ) -> HttpRequest:
        path = _core.job_path(job_id, "/results")
        query = {"filter": _core.results_filter(filter), "columns": columns, "escape_formulas": escape_formulas}
        headers: dict[str, str] = {"range": range} if range else {}
        if stream or range:  # byte offsets of a resumed download count in the file itself, never in a compressed body
            headers["accept-encoding"] = "identity"
        return self._client._request(
            "GET",
            path,
            query=query,
            accept="text/csv",
            headers=headers,
            transfer=True,
            request_timeout=request_timeout,
        )

    def results(
        self,
        job_id: str,
        *,
        filter: str | Iterable[str] | None = None,  # noqa: A002 - mirrors the API parameter
        columns: str | None = None,
        escape_formulas: bool | None = None,
        range: str | None = None,  # noqa: A002
        request_timeout: float | None = None,
    ) -> bytes:
        """The result CSV (UTF-8 bytes). ``filter`` is ``"all"``, a status, or a non-empty list of statuses.

        ``range`` (e.g. ``"bytes=0-1048575"``) fetches one part of the file, to resume a download: ``filter="all"``
        with ``columns="original"``. A shape that cannot be served in parts raises ``InvalidRequestError`` instead of
        returning the whole file. For large files prefer ``results_stream`` or ``download``.
        """
        request = self._results_request(job_id, filter, columns, escape_formulas, range, request_timeout)
        if range:  # the status decides before any body byte is read: a refused range can be the whole file
            stream, _ = self._client._open_stream(request, DEFAULT_CHUNK_SIZE, range, whole=True)
            return b"".join(stream.chunks)
        resp = self._client._send(request)
        _core.check_csv_response(resp, self._client._config.api_key)
        return resp.content

    def results_stream(
        self,
        job_id: str,
        *,
        filter: str | Iterable[str] | None = None,  # noqa: A002
        columns: str | None = None,
        escape_formulas: bool | None = None,
        range: str | None = None,  # noqa: A002
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        request_timeout: float | None = None,
    ) -> ResultsStream:
        """The result CSV as byte chunks, without holding the file in memory::

            with ev.bulk.results_stream(job_id) as chunks:
                for chunk in chunks:
                    out.write(chunk)

        Arguments as for ``results``. Error answers are retried by the normal rules before the first chunk; a range
        answered without 206 raises ``InvalidRequestError`` and the body is closed unread.
        """
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")
        request = self._results_request(job_id, filter, columns, escape_formulas, range, request_timeout, True)
        return ResultsStream(
            lambda: self._client._open_stream(request, chunk_size, range), request.timeout, self._client._config.api_key
        )

    def download(
        self,
        job_id: str,
        path: str | os.PathLike[str],
        *,
        resume: bool = True,
        filter: str | Iterable[str] | None = None,  # noqa: A002
        columns: str | None = None,
        escape_formulas: bool | None = None,
        request_timeout: float | None = None,
    ) -> int:
        """Streams the result CSV into a file and returns the size of the file at ``path`` in bytes.

        The download goes into ``<path>.<job_id>.<shape>.part`` beside ``path`` (e.g.
        ``results.csv.job_….all-original-escaped.part``) and is moved onto ``path`` once complete, replacing a file
        there; a call that fails leaves ``path`` as it was. With ``resume`` (default) only the missing end of that
        job's own partial file is fetched (``Range``), never the file at ``path``: the same path can be reused across
        jobs, and a second call after success downloads again. A failure keeps the partial file, so the next call
        resumes it; shapes the API cannot serve in parts (several statuses, ``catch_all`` or ``disposable`` alone,
        ``columns="email_only"``, one status with formula escaping) always start from byte 0. Run one download per destination at a time.

        A symbolic link at ``path`` is followed (its target is replaced) and the file keeps its permissions; a
        directory or other non-file at ``path`` raises ``OSError`` before any request. The partial file is readable
        only by its owner (so is a new file at ``path``) and is never opened through a link: a symbolic link or other
        non-file at its name raises ``OSError`` before any request.
        """
        filter = _core.filter_once(filter)  # noqa: A001 - a generator is read once: by the shape and the request
        part = _core.PartFile(job_id, path, filter, columns, escape_formulas, resume, self._client._config.api_key)
        request = self._results_request(job_id, filter, columns, escape_formulas, part.range, request_timeout, True)
        # no 206 check in the stream: the part decides what a resume's answer means
        stream = ResultsStream(
            lambda: self._client._open_stream(request, DEFAULT_CHUNK_SIZE, None),
            request.timeout,
            self._client._config.api_key,
        )
        try:
            try:
                with stream as chunks, part.open(chunks.status, chunks.headers) as out:
                    for chunk in chunks:
                        out.write(chunk)
            except EmailValidationError as err:
                if part.complete(err):
                    return part.move()
                raise
            return part.finish()
        except BaseException:
            part.failed()
            raise

    def wait(
        self,
        job_id: str,
        *,
        interval: float | None = None,
        timeout: float | None = None,
        on_progress: Callable[[BulkJob], None] | None = None,
        request_timeout: float | None = None,
    ) -> BulkJob:
        """Polls a job and returns it once it is completed, failed, cancelled or expired, or once it is
        ``ready`` with an ``error_code`` (it could not start, e.g. ``insufficient_credits``: buy credits, then call
        ``start()``). Check ``job["status"]`` before downloading results. A job created with ``start=False`` waits in
        ``ready`` until you call ``start()``, so call ``start()`` before ``wait()``.

        ``interval`` defaults to 5 s (at least 1 s); ``timeout`` (default none) is the whole wait, ``request_timeout``
        each poll's.
        """
        interval = _core.poll_interval(interval)
        _core.job_path(job_id)
        if request_timeout is not None:
            _core.check_timeout(request_timeout, "request_timeout")
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            job = self.get(job_id, request_timeout=request_timeout)
            if on_progress is not None:
                on_progress(job)
            if job["status"] in TERMINAL_BULK_JOB_STATUSES or _core.is_stuck_ready(job):
                return job
            if deadline is not None and time.monotonic() + interval > deadline:
                raise _core.wait_timeout_error(job_id, job, self._client._config.api_key)
            self._client._sleep(interval)
