"""Typed errors. Branch on the class or on ``code``; never on the message."""

from __future__ import annotations

from collections.abc import Mapping


class EmailValidationError(Exception):
    """Base class for every error the client raises.

    Attributes:
        status: HTTP status, or 0 when no answer arrived.
        code: an API error code (``insufficient_credits``, ``rate_limited`` …) or one of the client's own
            (``connection_error``, ``timeout``, ``unexpected_response``).
        request_id: our id for the request (quote it to support), when the API answered.
        retry_after: seconds to wait before retrying, from ``Retry-After``.
        headers: the error answer's response headers (names in lower case; empty when no answer arrived), e.g.
            ``content-range`` of a 416.

    ``str(error)`` shows the message, the kind, status, code and request id; ``message`` is the bare message. Neither
    ever holds the API key, the request body or a checked address.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int,
        code: str,
        request_id: str | None = None,
        retry_after: int | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.request_id = request_id
        self.retry_after = retry_after
        self.headers: dict[str, str] = dict(headers or {})

    @property
    def kind(self) -> str:
        """The public class name (``RateLimitError`` …)."""
        return type(self).__name__

    def __str__(self) -> str:
        return (
            f"{self.message} ({self.kind}, status {self.status}, code {self.code}, "
            f"request id {self.request_id or 'none'})"
        )

    def __repr__(self) -> str:
        return f"{self.kind}(status={self.status}, code={self.code!r}, request_id={self.request_id!r})"


class InvalidRequestError(EmailValidationError):
    """400, 411, 413 and other 4xx: fix the request. Also raised before sending (status 0) for a malformed job id,
    and for a range download answered without 206."""


class AuthenticationError(EmailValidationError):
    """401: missing, malformed, revoked or rolled key."""


class InsufficientCreditsError(EmailValidationError):
    """402: not enough credits. Nothing was charged."""


class PermissionDeniedError(EmailValidationError):
    """403: missing scope, disallowed origin, suspended account or billing hold."""


class NotFoundError(EmailValidationError):
    """404: no such resource for this account."""


class ConflictError(EmailValidationError):
    """409: the resource is in the wrong state."""


class RateLimitError(EmailValidationError):
    """429: slow down. Retried automatically when the wait is short."""


class ServiceUnavailableError(EmailValidationError):
    """503: temporarily unavailable, nothing charged. Retried automatically like 429."""


class ServerError(EmailValidationError):
    """500 and unexpected answers. Nothing was charged."""


class APIConnectionError(EmailValidationError):
    """No answer: network failure (``connection_error``), attempt timeout or ``bulk.wait`` deadline (``timeout``)."""


class WebhookVerificationError(Exception):
    """A webhook delivery failed signature, header or timestamp checks."""


_BY_STATUS: dict[int, type[EmailValidationError]] = {
    400: InvalidRequestError,
    401: AuthenticationError,
    402: InsufficientCreditsError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
    411: InvalidRequestError,
    413: InvalidRequestError,
    429: RateLimitError,
    503: ServiceUnavailableError,
}


def error_for_status(
    status: int,
    message: str,
    *,
    code: str,
    request_id: str | None,
    retry_after: int | None,
    headers: Mapping[str, str] | None = None,
) -> EmailValidationError:
    cls = _BY_STATUS.get(status)
    if cls is None:
        cls = InvalidRequestError if 400 <= status < 500 else ServerError
    return cls(message, status=status, code=code, request_id=request_id, retry_after=retry_after, headers=headers)
