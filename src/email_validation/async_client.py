"""Asynchronous client (asyncio). Same surface and retry rules as the synchronous client.

Cancellation: cancelling the task (``task.cancel()``, ``asyncio.timeout``) raises ``asyncio.CancelledError`` at
once, during a request, a retry wait, a ``bulk.wait`` poll wait or a stream read, and nothing is retried after it.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from datetime import datetime
from typing import Any, cast

from . import _core
from ._stream import AsyncResultsStream, async_buffered, async_read_all
from ._transport import (
    AsyncHttpStream,
    AsyncTransport,
    HttpRequest,
    HttpResponse,
    TransportError,
    attempt_bound,
    authorized,
)
from .client import DEFAULT_CHUNK_SIZE
from .constants import TERMINAL_BULK_JOB_STATUSES
from .errors import APIConnectionError, EmailValidationError
from .types import BatchItem, BulkJob, BulkJobPage, Credits, ServiceStatus, UsageResponse, ValidationResult


class AsyncEmailValidation:
    """Async client for the email-validation.org REST API.

    >>> async with AsyncEmailValidation(os.environ["EV_API_KEY"]) as ev:
    ...     result = await ev.validate("accepted@sandbox.email-validation.org")
    """

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str | None = None,
        timeout: float = 30.0,
        max_retries: int = 2,
        max_retry_wait: float = 10.0,
        transport: AsyncTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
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
        from ._transport import AsyncHttpxTransport

        if transport is None:
            transport = AsyncHttpxTransport()
        self._transport = transport
        # our own httpx transport, and a wrapper that declares it hands requests on to one, takes the key as an ApiKey;
        # any other transport gets it in the request's headers
        self._keyed = getattr(transport, "keyed_requests", False) is True
        self._sleep = sleep
        self.bulk = AsyncBulkJobs(self)

    def __repr__(self) -> str:
        return f"AsyncEmailValidation(base_url={self._config.base_url!r})"

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def __aenter__(self) -> AsyncEmailValidation:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def validate(
        self,
        email: str,
        *,
        ip_address: str | None = None,
        timeout: int | None = None,
        fresh: bool | None = None,
        request_timeout: float | None = None,
    ) -> ValidationResult:
        body = _core.validate_body(email, ip_address, timeout, fresh)
        return cast(
            ValidationResult,
            await self._json("POST", "/v1/validate", json_body=body, request_timeout=request_timeout),
        )

    async def validate_batch(
        self,
        emails: Sequence[str],
        *,
        timeout: int | None = None,
        fresh: bool | None = None,
        request_timeout: float | None = None,
    ) -> list[BatchItem]:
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
        stream = AsyncResultsStream(lambda: self._open_stream(request, DEFAULT_CHUNK_SIZE, None), request.timeout, key)
        async with stream as chunks:
            status, request_id = chunks.status, chunks.headers.get("x-request-id")
            try:
                async for chunk in chunks:
                    if reader.done:
                        break
                    reader.feed(chunk)
            except APIConnectionError as exc:
                reader.failure = exc
        return reader.items(status, request_id)

    async def credits(self, *, request_timeout: float | None = None) -> Credits:
        return cast(Credits, await self._json("GET", "/v1/credits", request_timeout=request_timeout))

    async def usage(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        group_by: str | None = None,
        request_timeout: float | None = None,
    ) -> UsageResponse:
        query = {"from": from_date, "to": to_date, "group_by": group_by}
        return cast(
            UsageResponse, await self._json("GET", "/v1/usage", query=query, request_timeout=request_timeout)
        )

    async def status(self, *, request_timeout: float | None = None) -> ServiceStatus:
        return cast(ServiceStatus, await self._json("GET", "/v1/status", request_timeout=request_timeout))

    def _request(self, method: str, path: str, *, request_timeout: float | None = None, **kwargs: Any) -> HttpRequest:
        return _core.build_request(self._config, method, path, timeout=request_timeout, **kwargs)

    async def _json(self, method: str, path: str, **kwargs: Any) -> Any:
        return _core.decode_json(await self._send(self._request(method, path, **kwargs)), self._config.api_key)


    def _outgoing(self, request: HttpRequest) -> HttpRequest:
        """The request as the transport takes it: ours, or one declaring ``keyed_requests``, a ``KeyedRequest`` (httpx
        adds the header from its ``ApiKey``), any other one with ``authorization`` in its headers. Called in the
        transport call's argument, so no frame of the SDK keeps a request with the key in plain text in a local."""
        return request if self._keyed else authorized(request)

    async def _attempt(self, request: HttpRequest) -> HttpResponse:
        if request.transfer:  # idle timeouts only: the transport's per-operation timeouts
            return await self._transport.send(self._outgoing(request))
        try:  # a JSON call's whole attempt, whatever the transport does with request.timeout
            return await asyncio.wait_for(self._transport.send(self._outgoing(request)), attempt_bound(request))
        except asyncio.TimeoutError:
            raise TransportError("The request timed out.", timeout=True) from None

    async def _send(self, request: HttpRequest) -> HttpResponse:
        attempt = 0
        while True:
            failure: APIConnectionError | None = None
            retry: float | None = None
            try:
                resp = await self._attempt(request)
            except TransportError as exc:
                retry = _core.connection_wait(request.method, attempt, self._config, _core.is_keyed(request))
                if retry is None:
                    failure = _core.connection_failure(exc.timeout, exc, self._config.api_key)
            # after the except block: neither the error raised nor a cancellation of the retry wait has the network
            # error as its context
            if failure is not None:
                raise failure
            if retry is not None:
                await self._sleep(retry)
                attempt += 1
                continue
            if 200 <= resp.status < 300:
                return resp
            error = _core.error_from_response(resp, self._config.clock, self._config.api_key)
            wait = _core.retry_wait(error, attempt, self._config, request.method, _core.is_keyed(request))
            if wait is None:
                raise error
            await self._sleep(wait)
            attempt += 1

    async def _stream_attempt(self, request: HttpRequest, chunk_size: int) -> AsyncHttpStream:
        stream = getattr(self._transport, "stream", None)
        if stream is None:
            return async_buffered(await self._transport.send(self._outgoing(request)), chunk_size)
        try:
            return cast(AsyncHttpStream, await asyncio.wait_for(stream(self._outgoing(request), chunk_size), request.timeout))
        except asyncio.TimeoutError:
            raise TransportError("The request timed out.", timeout=True) from None

    async def _open_stream(
        self, request: HttpRequest, chunk_size: int, range_header: str | None, *, whole: bool = False
    ) -> AsyncHttpStream:
        """Like ``EmailValidation._open_stream``; ``whole`` reads the successful body here too (retried as a GET)."""
        attempt = 0
        while True:
            failure: APIConnectionError | None = None
            retry: float | None = None
            read: AsyncHttpStream | None = None  # a body read here (an error answer, or a whole one): released below
            try:
                stream = await self._stream_attempt(request, chunk_size)
                if 200 <= stream.status < 300:
                    try:
                        if request.headers.get("accept") == "text/csv":  # a batch answers with JSON lines
                            _core.check_csv_response(stream, self._config.api_key)
                        _core.check_range_response(stream, range_header, self._config.api_key)
                    except EmailValidationError:
                        await _release(stream)  # unread: a refused range can be the whole file
                        raise
                    if not whole:
                        return stream
                read = stream
                body = await async_read_all(stream, request.timeout)
            except TransportError as exc:
                retry = _core.connection_wait(request.method, attempt, self._config)
                if retry is None:
                    failure = _core.connection_failure(exc.timeout, exc, self._config.api_key)
            except BaseException:
                if read is not None:
                    await _release(read)
                raise
            # after the except blocks: neither the error raised nor a cancellation of the release or of the retry wait
            # has the network error as its context
            if read is not None:
                await _release(read)
            if failure is not None:
                raise failure
            if retry is not None:
                await self._sleep(retry)
                attempt += 1
                continue
            if 200 <= stream.status < 300:
                return async_buffered(HttpResponse(stream.status, body, stream.headers), max(len(body), 1))
            error = _core.error_from_response(
                HttpResponse(stream.status, body, stream.headers), self._config.clock, self._config.api_key
            )
            wait = _core.retry_wait(error, attempt, self._config, request.method)
            if wait is None:
                raise error
            await self._sleep(wait)
            attempt += 1


async def _release(stream: AsyncHttpStream) -> None:
    try:
        await stream.aclose()
    except Exception:
        pass


class AsyncBulkJobs:
    def __init__(self, client: AsyncEmailValidation) -> None:
        self._client = client

    async def create(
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
        args = _core.bulk_create_args(
            emails, file, content_type, column, has_header, start, webhook_endpoint_id, idempotency_key
        )
        return cast(BulkJob, await self._client._json("POST", "/v1/bulk", request_timeout=request_timeout, **args))

    async def list(
        self,
        *,
        from_date: str | None = None,
        to_date: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        request_timeout: float | None = None,
    ) -> BulkJobPage:
        query = {"from": from_date, "to": to_date, "limit": limit, "cursor": cursor}
        return cast(
            BulkJobPage, await self._client._json("GET", "/v1/bulk", query=query, request_timeout=request_timeout)
        )

    async def get(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        return cast(
            BulkJob, await self._client._json("GET", _core.job_path(job_id), request_timeout=request_timeout)
        )

    async def start(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        return cast(
            BulkJob,
            await self._client._json("POST", _core.job_path(job_id, "/start"), request_timeout=request_timeout),
        )

    async def cancel(self, job_id: str, *, request_timeout: float | None = None) -> BulkJob:
        return cast(
            BulkJob, await self._client._json("DELETE", _core.job_path(job_id), request_timeout=request_timeout)
        )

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
        if stream or range:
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

    async def results(
        self,
        job_id: str,
        *,
        filter: str | Iterable[str] | None = None,  # noqa: A002
        columns: str | None = None,
        escape_formulas: bool | None = None,
        range: str | None = None,  # noqa: A002
        request_timeout: float | None = None,
    ) -> bytes:
        request = self._results_request(job_id, filter, columns, escape_formulas, range, request_timeout)
        if range:  # the status decides before any body byte is read: a refused range can be the whole file
            stream = await self._client._open_stream(request, DEFAULT_CHUNK_SIZE, range, whole=True)
            return b"".join([chunk async for chunk in stream.chunks])
        resp = await self._client._send(request)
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
    ) -> AsyncResultsStream:
        """Like ``BulkJobs.results_stream``; use ``async with`` and ``async for``."""
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")
        request = self._results_request(job_id, filter, columns, escape_formulas, range, request_timeout, True)
        return AsyncResultsStream(
            lambda: self._client._open_stream(request, chunk_size, range), request.timeout, self._client._config.api_key
        )

    async def download(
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
        """Like ``BulkJobs.download``: streams the result CSV into ``<path>.<job_id>.<shape>.part`` (resumed with
        ``resume``) and moves it onto ``path`` once complete; a call that fails or is cancelled leaves ``path`` as it
        was."""
        filter = _core.filter_once(filter)  # noqa: A001 - a generator is read once: by the shape and the request
        part = _core.PartFile(job_id, path, filter, columns, escape_formulas, resume, self._client._config.api_key)
        request = self._results_request(job_id, filter, columns, escape_formulas, part.range, request_timeout, True)
        # no 206 check in the stream: the part decides what a resume's answer means
        stream = AsyncResultsStream(
            lambda: self._client._open_stream(request, DEFAULT_CHUNK_SIZE, None),
            request.timeout,
            self._client._config.api_key,
        )
        try:
            try:
                async with stream as chunks:
                    with part.open(chunks.status, chunks.headers) as out:  # opened only once the answer arrived
                        async for chunk in chunks:
                            out.write(chunk)
            except EmailValidationError as err:
                if part.complete(err):
                    return part.move()
                raise
            return part.finish()
        except BaseException:  # asyncio.CancelledError included
            part.failed()
            raise

    async def wait(
        self,
        job_id: str,
        *,
        interval: float | None = None,
        timeout: float | None = None,
        on_progress: Callable[[BulkJob], None] | None = None,
        request_timeout: float | None = None,
    ) -> BulkJob:
        """Like ``BulkJobs.wait``: returns at a final status, or at ``ready`` with an ``error_code``."""
        interval = _core.poll_interval(interval)
        _core.job_path(job_id)
        if request_timeout is not None:
            _core.check_timeout(request_timeout, "request_timeout")
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            job = await self.get(job_id, request_timeout=request_timeout)
            if on_progress is not None:
                on_progress(job)
            if job["status"] in TERMINAL_BULK_JOB_STATUSES or _core.is_stuck_ready(job):
                return job
            if deadline is not None and time.monotonic() + interval > deadline:
                raise _core.wait_timeout_error(job_id, job, self._client._config.api_key)
            await self._client._sleep(interval)

