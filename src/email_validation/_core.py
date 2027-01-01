"""Transport-independent request building, error mapping and retry policy shared by both clients."""

from __future__ import annotations

import json
import errno
import hashlib
import math
import ntpath
import os
import pathlib
import random
import re
import secrets
import stat
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol, TypeVar, Union, cast
from urllib.parse import quote, urlencode

from ._transport import ApiKey, HttpRequest, HttpResponse, KeyedRequest, TransportError, bare
from ._version import __version__
from .constants import BULK_JOB_STATUSES, DEFAULT_BASE_URL, ERROR_CODES, STATUSES
from .errors import (
    APIConnectionError,
    EmailValidationError,
    InvalidRequestError,
    error_for_status,
)
from .types import BatchError, BatchItem, ValidationResult

RETRY_STATUSES = frozenset({429, 503})
IDEMPOTENCY_KEY = "idempotency-key"
# The single statuses the API serves in parts; catch_all and disposable share one stored file, so either alone is
# answered with the whole file, built on the fly.
RANGED_STATUSES = frozenset({"valid", "invalid", "unknown"})
NO_RETRY_CODES = frozenset({"key_daily_cap"})
_JOB_ID = re.compile(r"^job_[0-9A-Za-z]{22}\Z")
# one word of printable ASCII, as every key is
_KEY = re.compile(r"^[!-~]+\Z")
# https, or plain http to a loopback host only
_BASE_URL = re.compile(r"^(?:https://|http://(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]+)?(?:/|\Z))")
_AUTHORITY = re.compile(r"[^/\\?#]*")
_ESCAPE = re.compile(r"%([0-9A-Fa-f]{2})")
_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")

QueryValue = Union[str, int, bool, None]
Clock = Callable[[], datetime]
# The largest wait a Retry-After can ask for (it saturates here; longer than any max_retry_wait, so never waited).
_MAX_RETRY_AFTER = 2**63 - 1


def _names_host(url: str) -> bool:
    """Whether a base URL names a host.

    The authority (after ``://``, up to the first ``/``, ``\\``, ``?`` or ``#``) without its user info and port, or the
    inside of its ``[...]``, percent-decoded, must hold a character other than ``.`` and ``:``, and no space or control
    character.
    """
    authority = _AUTHORITY.match(url, url.find("://") + 3)
    host = authority.group(0).rpartition("@")[2] if authority else ""
    if host.startswith("["):
        end = host.find("]")
        if end < 0:
            return False
        host = host[1:end]
    else:
        host = host.partition(":")[0]
    if _BAD_ESCAPE.search(host):
        return False
    codes = [ord(c) for c in _ESCAPE.sub(lambda m: chr(int(m.group(1), 16)), host)]
    return any(c not in (0x2E, 0x3A) for c in codes) and all(c > 0x20 and c != 0x7F for c in codes)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def check_timeout(value: object, name: str = "timeout") -> float:
    """A positive, finite number of seconds (``ValueError`` otherwise, also for ``None``, NaN and booleans)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number of seconds")
    return float(value)


def hidden_key(api_key: object) -> ApiKey | None:
    """The key as an ``ApiKey``, or None when it cannot be one."""
    failed: BaseException
    try:
        return ApiKey(api_key) if isinstance(api_key, str) and _KEY.match(api_key) else None
    except BaseException as error:  # noqa: BLE001 - raised again below
        failed = error
    finally:
        del api_key
    raise bare(failed)


@dataclass(frozen=True)
class Config:
    # Never in plain text, in repr/str or anywhere reachable: error trackers that capture frame locals and debug logs
    # print these objects (ApiKey).
    api_key: ApiKey = field(repr=False)
    base_url: str = DEFAULT_BASE_URL
    timeout: float = 30.0
    max_retries: int = 2
    max_retry_wait: float = 10.0
    clock: Clock = field(default=utc_now, repr=False, compare=False)

    @staticmethod
    def build(
        api_key: str | ApiKey | None,
        *,
        base_url: str | None,
        timeout: float,
        max_retries: int,
        max_retry_wait: float,
        clock: Clock | None = None,
    ) -> Config:
        key = api_key if isinstance(api_key, ApiKey) else hidden_key(api_key)
        del api_key
        if key is None:
            raise ValueError("api_key is required")
        # only None means the default: an empty string (an unset environment variable read with a default of "") is
        # refused below, never the US endpoint in place of the EU one the caller meant
        raw = DEFAULT_BASE_URL if base_url is None else base_url
        url = raw.rstrip("/")
        # plain http only to this machine: anywhere else the key would cross the network in clear; and the URL must
        # name a host (``https:///v1`` would otherwise give every call the host ``v1``)
        if not _BASE_URL.match(url) or not _names_host(raw):
            raise ValueError("base_url must be an https URL (plain http only to localhost)")
        return Config(
            key,
            url,
            check_timeout(timeout),
            max(0, int(max_retries)),
            max(0.0, float(max_retry_wait)),
            clock or utc_now,
        )


def _query_value(value: QueryValue) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def build_request(
    config: Config,
    method: str,
    path: str,
    *,
    query: Mapping[str, QueryValue] | None = None,
    json_body: Any = None,
    content: bytes | None = None,
    content_type: str | None = None,
    accept: str = "application/json",
    headers: Mapping[str, str] | None = None,
    timeout: float | None = None,
    transfer: bool = False,
) -> HttpRequest:
    """``timeout`` is the call's ``request_timeout`` (None: the client's); ``transfer`` marks uploads and downloads."""
    attempt_timeout = config.timeout if timeout is None else check_timeout(timeout, "request_timeout")
    url = config.base_url + path
    params = {k: _query_value(v) for k, v in (query or {}).items() if v is not None}
    if params:
        url = f"{url}?{urlencode(params)}"
    # no authorization header: the key travels as the request's ApiKey, and only the transport call adds the header
    # (httpx.Auth, or ``authorized`` for a custom transport), so no frame of the SDK holds it in plain text
    h = {
        "accept": accept,
        "user-agent": f"email-validation-python/{__version__}",
    }
    body = content
    if json_body is not None:
        body = json.dumps(json_body, separators=(",", ":")).encode("utf-8")
        h["content-type"] = "application/json"
    elif content_type is not None:
        h["content-type"] = content_type
    if headers:
        h.update({k.lower(): v for k, v in headers.items()})
    return KeyedRequest(
        method=method, url=url, headers=h, content=body, timeout=attempt_timeout, transfer=transfer, key=config.api_key
    )


def poll_interval(interval: float | None) -> float:
    """``bulk.wait``'s interval: 5 s when unset, at least 1 s."""
    if interval is None:
        return 5.0
    if isinstance(interval, bool) or not isinstance(interval, (int, float)) or math.isnan(interval):
        raise ValueError("interval must be a number of seconds")
    return max(1.0, float(interval))


def already_complete(error: EmailValidationError, size: int) -> bool:
    """A resumed download answered ``416`` with ``Content-Range: bytes */<size>``: the file is already whole."""
    return error.status == 416 and error.headers.get("content-range", "").strip() == f"bytes */{size}"


def is_stuck_ready(job: Mapping[str, Any]) -> bool:
    """A job left in ``ready`` because its start was refused (it has an ``error_code``): it never moves on."""
    code = job.get("error_code")
    return job.get("status") == "ready" and isinstance(code, str) and code != ""


_MONTHS = "Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec"
_MONTH_NUMBER = {m: i + 1 for i, m in enumerate(_MONTHS.split("|"))}
_IMF_FIXDATE = re.compile(
    rf"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), ([0-9]{{2}}) ({_MONTHS}) ([0-9]{{4}}) ([0-9]{{2}}):([0-9]{{2}}):([0-9]{{2}}) GMT"
)
_RFC850 = re.compile(
    rf"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), ([0-9]{{2}})-({_MONTHS})-([0-9]{{2}}) "
    r"([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT"
)
_ASCTIME = re.compile(
    rf"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) ({_MONTHS}) ([ 0-9][0-9]) ([0-9]{{2}}):([0-9]{{2}}):([0-9]{{2}}) ([0-9]{{4}})"
)


def _utc(year: str | int, month: str, day: str, hh: str, mm: str, ss: str) -> datetime:
    return datetime(int(year), _MONTH_NUMBER[month], int(day), int(hh), int(mm), int(ss), tzinfo=timezone.utc)


def _http_date(value: str, this_year: int) -> datetime | None:
    """RFC 9110 §5.6.7 dates (IMF-fixdate, RFC 850, asctime) in UTC; anything else (ISO dates included) is None.
    ``this_year`` is the clock's year: it decides the century of an RFC 850 two-digit year."""
    try:
        if m := _IMF_FIXDATE.fullmatch(value):
            day, month, year, hh, mm, ss = m.groups()
            return _utc(year, month, day, hh, mm, ss)
        if m := _RFC850.fullmatch(value):
            day, month, yy, hh, mm, ss = m.groups()
            # a two-digit year more than 50 years ahead is in the past century (RFC 9110 section 5.6.7)
            year = 2000 + int(yy)
            return _utc(year - 100 if year > this_year + 50 else year, month, day, hh, mm, ss)
        if m := _ASCTIME.fullmatch(value):
            month, day, hh, mm, ss, year = m.groups()
            return _utc(year, month, day, hh, mm, ss)
    except ValueError:  # e.g. 31 Feb
        return None
    return None


def parse_retry_after(value: str | None, clock: Clock = utc_now) -> int | None:
    """Whole seconds from ``Retry-After``: ASCII digits, or an HTTP date (``ceil(date - now)``, at least 0).
    Anything else is None; never raises."""
    if value is None:
        return None
    value = value.strip(" \t")
    if value.isascii() and value.isdigit():
        digits = value.lstrip("0") or "0"
        if len(digits) > 19:  # longer than any wait (and int() refuses more than 4300 digits)
            return _MAX_RETRY_AFTER
        return min(int(digits), _MAX_RETRY_AFTER)
    try:
        now = clock()
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        when = _http_date(value, now.astimezone(timezone.utc).year)
        if when is None:
            return None
        return max(0, math.ceil((when - now).total_seconds()))
    except Exception:  # a broken injected clock must not turn an API error into a crash
        return None


_REQUEST_ID = re.compile(r"req_[A-Za-z0-9]{1,60}\Z")


def shares_key(text: str, key: ApiKey | None, *, lower: bool = False) -> bool:
    """True when ``text`` holds 12 or more characters of the key in a row (the whole of a shorter key): such a value
    is never kept. ``lower``: a run of the key in lower case."""
    return key is not None and key.shares(text, lower=lower)


def quotes_request(text: str, key: ApiKey | None, *, lower: bool = False) -> bool:
    """True when ``text`` holds the key (:func:`shares_key`) or an address (an ``@``, or the ``%40`` a URL has for it):
    a proxy in front of the API can answer with the request it saw, and an error's text ends in logs."""
    return "@" in text or "%40" in text or shares_key(text, key, lower=lower)


def request_id_of(value: object, key: ApiKey | None = None) -> str | None:
    """A request id of our shape (``req_`` and letters or digits) quoting no run of the key, else None: a broken or
    hostile proxy in front of the API could fill it with the Authorization header."""
    return value if isinstance(value, str) and _REQUEST_ID.match(value) and not shares_key(value, key) else None


# How many errors of a network failure's chain a kept cause names, and how much of each one's message
_CAUSE_DEPTH = 6
_CAUSE_PART = 300


def _described(exc: BaseException) -> str:
    try:
        message = str(exc)
    except Exception:  # a broken __str__ must not turn a network failure into a crash
        message = "<unprintable>"
    return message if isinstance(exc, TransportError) else f"{type(exc).__name__}: {message}"


def cause_without_key(exc: BaseException, key: ApiKey | None = None) -> TransportError | None:
    """A stand-in for ``exc`` to keep as the cause of an SDK error, for debugging: a new ``TransportError`` that names
    each error of ``exc``'s chain by its type and message, and holds nothing else.

    Never ``exc`` itself: a network library's error holds its request (httpx's ``ConnectError.request``, with the
    ``Authorization`` header) and a traceback whose frames hold the request headers as locals, all of which an error
    tracker or a handler walking the chain can read. The stand-in is never raised, so it has no traceback, cause or
    context. None (no cause) when that description quotes a run of the key or an address: a malformed status line can quote
    what a broken or hostile proxy sent."""
    parts: list[str] = []
    seen: list[BaseException] = []
    current: BaseException | None = exc
    while current is not None and len(seen) < _CAUSE_DEPTH and not any(current is s for s in seen):
        seen.append(current)
        part = _described(current)
        if not parts or parts[-1] != part:  # httpx's error, httpcore's and the OS error often share one message
            parts.append(part)
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    if quotes_request("\n".join(parts), key):
        return None
    parts = [p if len(p) <= _CAUSE_PART else p[:_CAUSE_PART] + "..." for p in parts]
    text = parts[0] if len(parts) == 1 else f"{parts[0]} ({'; '.join(parts[1:])})"
    return TransportError(text, timeout=getattr(exc, "timeout", False) is True)


_E = TypeVar("_E", bound=BaseException)


def detached(error: _E, cause: BaseException | None = None) -> _E:
    """``error`` with ``cause`` (or none) as its whole chain, to be raised after the ``except`` block that made it.

    ``raise error from None`` inside an ``except`` block only hides the error being handled from a printed traceback:
    Python still sets it as ``error.__context__``, where an error tracker or a handler walking the chain finds it
    (a network error quoting the key, or a JSON error holding the raw body). Raised outside the block, the error gets no
    context; ``__suppress_context__`` keeps any later one out of its traceback too."""
    error.__cause__ = cause
    error.__context__ = None
    error.__suppress_context__ = True
    return error


def wait_timeout_error(job_id: str, job: Mapping[str, Any], key: ApiKey | None = None) -> APIConnectionError:
    """``bulk.wait``'s deadline error: the caller's checked job id, and the status only when it is one of ours that
    quotes no run of the key (the answer comes from the API, or from whatever sits in front of it)."""
    status = job.get("status")
    if isinstance(status, str) and status in BULK_JOB_STATUSES and not shares_key(status, key):
        return APIConnectionError(f"Bulk job {job_id} is still {status}.", status=0, code="timeout")
    return APIConnectionError(f"Bulk job {job_id} is still in an unknown state.", status=0, code="timeout")


def error_from_response(
    resp: HttpResponse, clock: Clock = utc_now, key: ApiKey | None = None
) -> EmailValidationError:
    request_id = request_id_of(resp.header("x-request-id"), key)
    retry_after = parse_retry_after(resp.header("retry-after"), clock)
    try:
        envelope = json.loads(resp.content.decode("utf-8"))
    except (ValueError, RecursionError):  # RecursionError: nested deeper than the reader goes
        envelope = None
    err = envelope.get("error") if isinstance(envelope, dict) else None
    # a header whose value, or whose name (lower case, as transports give names), quotes a run of the key or an
    # address is left out
    headers = {
        name: value
        for name, value in resp.headers.items()
        if not quotes_request(value, key) and not quotes_request(name.lower(), key, lower=True)
    }
    if isinstance(err, dict) and err.get("code") in ERROR_CODES:
        # the message is kept only when it quotes no run of the key and no address, else the code stands in for it
        raw = err.get("message")
        message = raw if isinstance(raw, str) and not quotes_request(raw, key) else err["code"]
        rid = request_id_of(err.get("request_id"), key) or request_id
        return error_for_status(
            resp.status, message, code=err["code"], request_id=rid, retry_after=retry_after, headers=headers
        )
    return error_for_status(
        resp.status,
        f"Unexpected HTTP {resp.status} from the API.",
        code="unexpected_response",
        request_id=request_id,
        retry_after=retry_after,
        headers=headers,
    )


def backoff(attempt: int) -> float:
    """Exponential backoff with jitter: ~0.5 s, 1 s, 2 s … capped at 8 s."""
    base = min(8.0, 0.5 * 2**attempt)
    return base / 2 + random.random() * base / 2


def retry_wait(
    error: EmailValidationError, attempt: int, config: Config, method: str, keyed: bool = False
) -> float | None:
    """Seconds to wait before retrying an error answer, or None to give up."""
    repeatable = method == "GET" or keyed  # a repeat costs nothing
    # a 409 with Retry-After: the first upload with this Idempotency-Key is still being stored
    arriving = keyed and error.status == 409 and error.retry_after is not None
    # a 429 or 503 of a proxy or gateway does not say whether the API got the request: like no answer
    ours = error.code != "unexpected_response" and (error.request_id or "").startswith("req_")
    busy = error.status in RETRY_STATUSES and error.code not in NO_RETRY_CODES and (ours or repeatable)
    if not arriving and not busy:
        return None
    if attempt >= config.max_retries:
        return None
    wait = float(error.retry_after) if error.retry_after is not None else backoff(attempt)
    return wait if wait <= config.max_retry_wait else None


def connection_wait(method: str, attempt: int, config: Config, keyed: bool = False) -> float | None:
    """Only reads, and a list sent with its Idempotency-Key, are retried after a network failure: another call that
    reached us may have been charged."""
    if (method != "GET" and not keyed) or attempt >= config.max_retries:
        return None
    return backoff(attempt)


def connection_error(timeout: bool) -> APIConnectionError:
    if timeout:
        return APIConnectionError("The request timed out.", status=0, code="timeout")
    return APIConnectionError("The API could not be reached.", status=0, code="connection_error")


def connection_failure(timeout: bool, exc: BaseException, key: ApiKey | None = None) -> APIConnectionError:
    """The error for a network failure that is not retried, with a key-free description of ``exc`` as its cause
    (``cause_without_key``); raise it after the ``except`` block (``detached``)."""
    return detached(connection_error(timeout), cause_without_key(exc, key))


def decode_json(resp: HttpResponse, key: ApiKey | None = None) -> Any:
    try:
        body = json.loads(resp.content.decode("utf-8"))
    except (ValueError, RecursionError):  # RecursionError: nested deeper than the reader goes
        body = None
    # every JSON answer of the API is an object: null, a list, a text, a number or true is not a result
    if isinstance(body, dict):
        return body
    # raised here, after the except block: the JSON error (its .doc is the whole body) is never the context (detached)
    raise detached(
        EmailValidationError(
            "The API answered with something other than JSON.",
            status=resp.status,
            code="unexpected_response",
            request_id=request_id_of(resp.header("x-request-id"), key),
        )
    )


def job_path(job_id: str, suffix: str = "") -> str:
    if not isinstance(job_id, str) or not _JOB_ID.match(job_id):
        raise InvalidRequestError(
            "Not a bulk job id (expected job_ followed by 22 letters and digits).", status=0, code="invalid_request"
        )
    return f"/v1/bulk/{quote(job_id)}{suffix}"


_FILTER_MESSAGE = 'filter must be "all", a status, or a non-empty list of statuses'


def results_filter(value: str | Iterable[str] | None) -> str | None:
    """The ``filter`` query value: ``"all"``, one status, or a non-empty collection of statuses (a list, tuple, set
    or any other iterable, as in 1.0; joined with ``,``).

    Anything else (an empty collection, ``"all"`` inside one, a retired name such as ``spamtrap`` or ``risky``)
    raises ``ValueError`` before any request.
    """
    if value is None:
        return None
    if isinstance(value, str):
        if value == "all" or value in STATUSES:
            return value
        raise ValueError(f"{_FILTER_MESSAGE} (got {value!r})")
    if isinstance(value, (bytes, bytearray, memoryview)) or not isinstance(value, Iterable):
        raise ValueError(_FILTER_MESSAGE)
    parts = list(value)
    if not parts:
        raise ValueError(_FILTER_MESSAGE)
    for p in parts:
        if not isinstance(p, str) or p not in STATUSES:
            raise ValueError(f"{_FILTER_MESSAGE} (got {p!r} in the list)")
    return ",".join(parts)


def filter_once(value: str | Iterable[str] | None) -> str | Iterable[str] | None:
    """A ``filter`` that is an iterator (e.g. a generator) as a list, so it can be read more than once."""
    if isinstance(value, Iterator):
        return list(value)
    return value


PARTIAL_MISMATCH = "The partial download does not match the result file."
_CONTENT_RANGE = re.compile(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)\Z")


def destination(path: str | os.PathLike[str]) -> pathlib.Path:
    """``bulk.download``'s destination: ``path``, or the file a symbolic link there resolves to (every link). A link
    that does not resolve (dangling, a loop) or a destination that is not a regular file raises ``OSError``. A path
    too long for Windows is given in its long form, so these checks and the move onto it reach the file."""
    target = _long_form(pathlib.Path(path))
    if target.is_symlink():
        target = _long_form(pathlib.Path(os.path.realpath(target, strict=True)))  # OSError when it does not resolve
    try:
        mode = os.stat(target).st_mode
    except FileNotFoundError:
        return target
    if stat.S_ISDIR(mode):
        raise IsADirectoryError(errno.EISDIR, "bulk.download needs a file path, not a directory", str(target))
    if not stat.S_ISREG(mode):
        raise OSError(errno.EINVAL, "bulk.download writes only to a regular file (stream the results)", str(target))
    return target


_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)  # POSIX; Windows has none (the same-file checks cover it there)
_O_BINARY = getattr(os, "O_BINARY", 0)  # Windows: no newline translation


_WINDOWS = os.name == "nt"
_MAX_NAME = 255  # the longest file name (bytes on Linux; Windows and macOS count fewer for the same name)
_MAX_WINDOWS_PATH = 259  # the longest whole path Windows takes without the ``\\\\?\\`` prefix


def _size(text: str) -> int:
    """The UTF-8 length: never less than what any system counts."""
    return len(text.encode("utf-8", "surrogatepass"))


def _windows_path(path: str) -> str:
    """``path``, or its ``\\\\?\\`` form when it is longer than Windows takes without that prefix."""
    full = ntpath.abspath(path)
    if _size(full) <= _MAX_WINDOWS_PATH or full.startswith(("\\\\?\\", "\\\\.\\")):
        return path
    return "\\\\?\\UNC\\" + full[2:] if full.startswith("\\\\") else "\\\\?\\" + full


def _long_form(path: pathlib.Path) -> pathlib.Path:
    """``path`` as the file calls take it: on Windows, in its long form when it is too long."""
    return pathlib.Path(_windows_path(str(path))) if _WINDOWS else path


def _part_path(target: pathlib.Path, suffix: str) -> pathlib.Path:
    """The part beside ``target``: its name plus ``suffix``. Where that name would be too long, a hash stands for
    ``target``'s own name; where the whole path would be too long for Windows, it is given in its long form."""
    name = target.name + suffix
    if _size(name) > _MAX_NAME:
        name = hashlib.sha256(target.name.encode("utf-8", "surrogatepass")).hexdigest() + suffix
    return _long_form(target.with_name(name))


def _part_stat(part: pathlib.Path) -> os.stat_result | None:
    """The part's own ``lstat`` (a link is never followed), or None when there is none. Anything but a regular file
    there raises ``OSError``: it is never written through or replaced."""
    try:
        st = os.lstat(part)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(st.st_mode):
        raise OSError(errno.EEXIST, "bulk.download's partial file is not a regular file: remove it", str(part))
    return st


def _own(st: os.stat_result) -> bool:
    """A part that may be continued: one name only, and (POSIX) owned by this user."""
    return st.st_nlink == 1 and (os.name == "nt" or st.st_uid == os.geteuid())


def _ident(st: os.stat_result) -> tuple[int, int]:
    return (st.st_dev, st.st_ino)


def _changed(part: pathlib.Path) -> OSError:
    return OSError(errno.EEXIST, "bulk.download's partial file was replaced during the download", str(part))


class PartFile:
    """``bulk.download``'s own partial file: ``<path>.<job_id>.<shape>.part`` beside
    ``path``. The download is written there and moved onto ``path`` only once complete, so the file at ``path`` is never
    read, appended to or returned as this job's result. Only this file is ever resumed: its name binds the job and the
    shape, so it can only hold a prefix of exactly these bytes. Where that name would be longer than 255 bytes, the
    SHA-256 of ``path``'s file name stands in place of the file name.

    The shape key is ``<filter>-<columns>-<escaping>``: ``all`` / one status / statuses joined with ``+`` in the order
    given; ``original`` / ``email_only``; ``escaped`` / ``raw``. A shape is resumable when the API serves it in parts:
    the original columns, and ``filter="all"`` or ``valid``, ``invalid`` or ``unknown`` alone with
    ``escape_formulas=False``.

    Before any request the destination is settled: a symbolic link at ``path`` is resolved (every link), so the part
    sits beside the real file and the move replaces the link's target; a link that does not resolve, or a destination
    that is not a regular file (a directory, a FIFO, a device), raises ``OSError``. The move keeps the permission bits
    of a file at the destination.

    The part is never opened through a link: anything but a regular file at its name (a symbolic link, a directory, a
    FIFO) raises ``OSError`` before any request, and nothing it points to is read or written. Only a part this user
    owns with no other name (one hard link) is continued; any other file there is replaced, never appended to. A new
    part is created by this call alone (``O_CREAT | O_EXCL``, which never follows a link) and readable only by its
    owner (``0600``), and every later step checks it is still that same file. On POSIX the opens also carry
    ``O_NOFOLLOW``; Windows has no such flag, and there the exclusive create and the same-file check (``st_dev`` /
    ``st_ino``) give the same result.
    """

    def __init__(
        self,
        job_id: str,
        path: str | os.PathLike[str],
        filter: str | Iterable[str] | None,  # noqa: A002 - mirrors the API parameter
        columns: str | None,
        escape_formulas: bool | None,
        resume: bool,
        key: ApiKey | None = None,
    ) -> None:
        job_path(job_id)  # the checked id goes into the file name
        self._key = key
        joined = results_filter(filter)
        original = columns in (None, "original")
        shape = "-".join(
            (
                "all" if joined in (None, "all") else str(joined).replace(",", "+"),
                "original" if original else "email_only",
                "raw" if escape_formulas is False else "escaped",
            )
        )
        self.target = destination(path)
        self.part = _part_path(self.target, f".{job_id}.{shape}.part")
        ranged = joined in RANGED_STATUSES and escape_formulas is False
        self.resumable = original and (joined in (None, "all") or ranged)
        found = _part_stat(self.part)  # before any request: a link or other non-file there raises OSError
        cont = found is not None and found.st_size > 0 and resume and self.resumable and _own(found)
        self._ident = _ident(found) if found is not None and cont else None
        self.size = found.st_size if found is not None and cont else 0
        self._total: int | None = None
        self._status = 0
        self._request_id: str | None = None

    @property
    def range(self) -> str | None:
        """The ``Range`` header that continues the part, or None to download from byte 0."""
        return f"bytes={self.size}-" if self.size > 0 else None

    def open(self, status: int, headers: Mapping[str, str]) -> Any:
        """The part opened for the answer's body (only once the answer arrived): a 206 that continues it is appended,
        any other 2xx (the whole file) is written from byte 0. A 206 that starts elsewhere is an
        ``unexpected_response`` (part untouched)."""
        self._status, self._request_id = status, request_id_of(headers.get("x-request-id"), self._key)
        if self.size > 0 and status == 206:
            match = _CONTENT_RANGE.match(headers.get("content-range", "").strip())
            if match is None:
                raise self._mismatch()
            start, last, total = (int(g) for g in match.groups())
            if start != self.size or last < start or total <= last:
                raise self._mismatch()
            self._total = total
            return self._append()
        self._total = None
        return self._create()

    def _append(self) -> Any:
        """The checked part, opened to append: never through a link, and only the very file checked before the
        request (same device and inode, one name, as long as it was)."""
        fd = os.open(self.part, os.O_WRONLY | os.O_APPEND | _O_NOFOLLOW | _O_BINARY)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or _ident(st) != self._ident or st.st_nlink != 1 or st.st_size != self.size:
                raise _changed(self.part)
            if os.name != "nt":  # a part left by an older version: readable by its owner only from now on
                os.fchmod(fd, 0o600)
            return os.fdopen(fd, "ab")
        except BaseException:
            os.close(fd)
            raise

    def _create(self) -> Any:
        """A new part of this call's own, readable by its owner only: whatever sits at its name is removed first (a
        link itself, never what it points to), and the exclusive create fails rather than open a name that came
        back."""
        try:
            os.unlink(self.part)
        except FileNotFoundError:
            pass
        fd = os.open(self.part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW | _O_BINARY, 0o600)
        try:
            self._ident = _ident(os.fstat(fd))
            return os.fdopen(fd, "wb")
        except BaseException:
            os.close(fd)
            raise

    def _checked(self) -> os.stat_result:
        """The part, still the file this call wrote or checked (never a link): its ``lstat``, else ``OSError``."""
        st = os.lstat(self.part)
        if not stat.S_ISREG(st.st_mode) or _ident(st) != self._ident or st.st_nlink != 1:
            raise _changed(self.part)
        return st

    def finish(self) -> int:
        """After the body: an appended part must now be as long as the announced total (else an
        ``unexpected_response``, part kept); then it is moved onto ``path``."""
        if self._total is not None and self._checked().st_size != self._total:
            raise self._mismatch()
        return self.move()

    def move(self) -> int:
        """Moves the part onto ``path`` (an atomic rename, replacing a file there, whose permission bits it keeps) and
        returns ``path``'s length."""
        self._checked()
        if os.name != "nt":  # Windows has no POSIX permission bits
            try:
                st = os.stat(self.target)
            except FileNotFoundError:
                st = None
            if st is not None and stat.S_ISREG(st.st_mode):
                os.chmod(self.part, stat.S_IMODE(st.st_mode))
        os.replace(self.part, self.target)
        return self.target.stat().st_size

    def complete(self, error: EmailValidationError) -> bool:
        """A 416 to the resume: True when it says the part is already complete (``bytes */<size>``). Any other 416
        deletes the part (it is longer than the result file, so not a prefix of it) and the caller raises."""
        if self.size == 0 or error.status != 416:
            return False
        if already_complete(error, self.size):
            return True
        self.discard()
        return False

    def failed(self) -> None:
        """After a failure a resumable part keeps its bytes for the next call; any other part is useless: deleted."""
        if not self.resumable:
            self.discard()

    def discard(self) -> None:
        try:
            self.part.unlink()
        except OSError:
            pass

    def _mismatch(self) -> EmailValidationError:
        return EmailValidationError(
            PARTIAL_MISMATCH, status=self._status, code="unexpected_response", request_id=self._request_id
        )


class _Answer(Protocol):
    status: int

    def header(self, name: str) -> str | None: ...


def check_csv_response(resp: _Answer, key: ApiKey | None = None) -> None:
    """Results are taken only from an answer that says CSV: a proxy's web page must never become the result file."""
    media_type = (resp.header("content-type") or "").split(";")[0].strip().lower()
    if media_type == "text/csv":
        return
    # any other header text is a stranger's and is not quoted
    named = media_type in ("text/html", "text/plain", "application/json")
    said = media_type if named else "another type" if media_type else "no content type"
    raise EmailValidationError(
        f"The API answered with something other than CSV (HTTP {resp.status}, {said}).",
        status=resp.status,
        code="unexpected_response",
        request_id=request_id_of(resp.header("x-request-id"), key),
    )


def check_range_response(resp: _Answer, range_header: str | None, key: ApiKey | None = None) -> None:
    """A ranged download must come back as a part (206): a whole file would duplicate data when parts are joined."""
    if range_header and resp.status != 206:
        raise InvalidRequestError(
            'This download cannot be fetched in parts: use filter="all" (or valid, invalid or unknown alone with '
            'escape_formulas=False) and columns="original" with a range.',
            status=resp.status,
            code="invalid_request",
            request_id=request_id_of(resp.header("x-request-id"), key),
        )


def validate_body(email: str, ip_address: str | None, timeout: int | None, fresh: bool | None) -> dict[str, Any]:
    if not isinstance(email, str):
        raise TypeError("email must be a string")
    body: dict[str, Any] = {"email": email}
    if ip_address is not None:
        body["ip_address"] = ip_address
    if timeout is not None:
        body["timeout"] = timeout
    if fresh is not None:
        body["fresh"] = fresh
    return body


def batch_body(emails: Sequence[str], timeout: int | None, fresh: bool | None) -> dict[str, Any]:
    if isinstance(emails, str):
        raise TypeError("emails must be a list of strings, not a string")
    body: dict[str, Any] = {"emails": list(emails)}
    if timeout is not None:
        body["timeout"] = timeout
    if fresh is not None:
        body["fresh"] = fresh
    return body


class BatchReader:
    """Reads a ``validate_batch`` answer (one JSON line per address, in any order) into one item per address."""

    def __init__(self, count: int, key: ApiKey | None = None) -> None:
        self._count = count
        self._key = key
        self._rest = b""
        self._items: dict[int, BatchItem] = {}
        self.failure: APIConnectionError | None = None

    @property
    def done(self) -> bool:
        """Every result is here: what still comes is not ours to wait for."""
        return 0 < self._count == len(self._items) and all(item["result"] for item in self._items.values())

    def feed(self, chunk: bytes) -> None:
        *lines, self._rest = (self._rest + chunk).split(b"\n")
        for line in lines:
            self._line(line)

    def _line(self, text: bytes) -> None:
        """Keeps a line's item; ignores what is not one (a line cut short, an index outside the list). An error never
        takes the place of a result, which was paid for."""
        try:
            line = json.loads(text.decode("utf-8"))
        except (ValueError, RecursionError):  # UnicodeDecodeError included; a line nested deeper than the reader goes
            return
        index = line.get("index") if isinstance(line, dict) else None
        if type(index) is not int or not 0 <= index < self._count:
            return
        result, error = line.get("result"), line.get("error")
        if isinstance(result, dict):
            self._items[index] = {"index": index, "result": cast(ValidationResult, result), "error": None}
        elif isinstance(error, dict) and not (index in self._items and self._items[index]["result"]):
            code = error.get("code")
            if code not in ERROR_CODES:
                code = "unexpected_response"
            message, wait = error.get("message"), line.get("retry_after_s")
            # the API's own message, unless it quotes the key or an address
            quotable = isinstance(message, str) and not quotes_request(message, self._key)
            self._items[index] = {
                "index": index,
                "result": None,
                "error": {
                    "code": code,
                    "message": message if quotable else code,
                    "request_id": request_id_of(error.get("request_id"), self._key),
                    "retry_after_s": wait if type(wait) is int else None,
                },
            }

    def items(self, status: int, request_id: str | None) -> list[BatchItem]:
        """One item per address, in the order sent. No line at all is an error of the call."""
        self._line(self._rest)  # the last line may lack its line end; one cut short is not JSON and is ignored
        if self._count and not self._items:
            raise self.failure or EmailValidationError(
                "The API answered with something other than batch results.",
                status=status,
                code="unexpected_response",
                request_id=request_id_of(request_id, self._key),
            )
        missing: BatchError = {
            "code": "timeout" if self.failure is not None and self.failure.code == "timeout" else "connection_error",
            "message": "The answer ended before this address. Its check may have been charged.",
            "request_id": None,
            "retry_after_s": None,
        }
        return [
            self._items.get(i) or {"index": i, "result": None, "error": missing.copy()} for i in range(self._count)
        ]


def file_content(file: object) -> bytes:
    """The upload body, read once (a stream to its end) so a retry re-sends the same bytes with a Content-Length.
    A plain ``str`` is file content, never a path: pass a ``pathlib.Path`` for a file on disk."""
    if isinstance(file, str):
        return file.encode("utf-8")
    if isinstance(file, bytes):
        return file
    if isinstance(file, (bytearray, memoryview)):
        return bytes(file)
    if isinstance(file, os.PathLike):
        return pathlib.Path(file).read_bytes()
    read = getattr(file, "read", None)
    if callable(read):
        data = read()
        if isinstance(data, (bytes, bytearray, memoryview)):
            return bytes(data)
        raise TypeError("file objects must be opened in binary mode (read() must return bytes)")
    raise TypeError("file must be bytes, str (the content), an os.PathLike path or a binary file object")


def is_keyed(request: HttpRequest) -> bool:
    """Whether the request carries an ``Idempotency-Key`` (``bulk.create``), so sending it again is safe."""
    return IDEMPOTENCY_KEY in request.headers


def list_key(given: str | None) -> str:
    """The caller's ``Idempotency-Key``, checked, or a new random one for this call."""
    if given is None:
        return secrets.token_hex(16)
    if not isinstance(given, str) or not re.fullmatch(r"[\x21-\x7e]{1,255}", given):
        raise ValueError("idempotency_key must be 1 to 255 visible ASCII characters without spaces")
    return given


def bulk_create_args(
    emails: Sequence[str] | None,
    file: object,
    content_type: str,
    column: int | str | None,
    has_header: bool | None,
    start: bool | None,
    webhook_endpoint_id: str | None,
    idempotency_key: str | None,
) -> dict[str, Any]:
    if (emails is None) == (file is None):
        raise ValueError("pass exactly one of emails= or file=")
    if content_type not in ("text/csv", "text/plain"):
        raise ValueError("content_type must be text/csv or text/plain")
    query: dict[str, QueryValue] = {
        "column": column,
        "has_header": has_header,
        "start": start,
        "webhook_endpoint_id": webhook_endpoint_id,
    }
    headers = {IDEMPOTENCY_KEY: list_key(idempotency_key)}
    if emails is not None:
        if isinstance(emails, str):
            raise TypeError("emails must be a list of strings, not a string")
        return {"query": query, "headers": headers, "json_body": {"emails": list(emails)}}
    content = file_content(file)
    return {"query": query, "headers": headers, "content": content, "content_type": content_type, "transfer": True}
