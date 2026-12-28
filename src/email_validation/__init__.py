"""Official Python client for the email-validation.org API.

    from email_validation import EmailValidation

    with EmailValidation(os.environ["EV_API_KEY"]) as ev:
        result = ev.validate("accepted@sandbox.email-validation.org")
        print(result["status"], result["reason"], result["action"])
"""

from ._stream import AsyncResultsStream, ResultsStream
from ._transport import (
    AsyncHttpStream,
    AsyncHttpxTransport,
    HttpRequest,
    HttpResponse,
    HttpStream,
    HttpxTransport,
    TransportError,
)
from ._version import __version__
from .async_client import AsyncBulkJobs, AsyncEmailValidation
from .client import BulkJobs, EmailValidation
from .constants import (
    ACTIONS,
    BULK_JOB_STATUSES,
    DEFAULT_BASE_URL,
    DEFAULT_WEBHOOK_TOLERANCE,
    EU_BASE_URL,
    ERROR_CODES,
    REASONS,
    REASONS_BY_STATUS,
    SANDBOX_DOMAIN,
    SMTP_PROVIDERS,
    STATUSES,
    TERMINAL_BULK_JOB_STATUSES,
    WEBHOOK_EVENTS,
    Action,
    BulkJobStatus,
    Reason,
    Status,
    is_reason,
    is_status,
    sandbox_address,
)
from .errors import (
    APIConnectionError,
    AuthenticationError,
    ConflictError,
    EmailValidationError,
    InsufficientCreditsError,
    InvalidRequestError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    ServerError,
    ServiceUnavailableError,
    WebhookVerificationError,
)
from .webhooks import WebhookHeaders, sign_webhook, verify_webhook

__all__ = [
    "ACTIONS",
    "APIConnectionError",
    "Action",
    "AsyncBulkJobs",
    "AsyncEmailValidation",
    "AsyncHttpStream",
    "AsyncHttpxTransport",
    "AsyncResultsStream",
    "AuthenticationError",
    "BULK_JOB_STATUSES",
    "BulkJobStatus",
    "BulkJobs",
    "ConflictError",
    "DEFAULT_BASE_URL",
    "DEFAULT_WEBHOOK_TOLERANCE",
    "EU_BASE_URL",
    "ERROR_CODES",
    "EmailValidation",
    "EmailValidationError",
    "HttpRequest",
    "HttpResponse",
    "HttpStream",
    "HttpxTransport",
    "InsufficientCreditsError",
    "InvalidRequestError",
    "NotFoundError",
    "PermissionDeniedError",
    "REASONS",
    "REASONS_BY_STATUS",
    "RateLimitError",
    "Reason",
    "ResultsStream",
    "SANDBOX_DOMAIN",
    "SMTP_PROVIDERS",
    "STATUSES",
    "ServerError",
    "ServiceUnavailableError",
    "Status",
    "TERMINAL_BULK_JOB_STATUSES",
    "TransportError",
    "WEBHOOK_EVENTS",
    "WebhookHeaders",
    "WebhookVerificationError",
    "__version__",
    "is_reason",
    "is_status",
    "sandbox_address",
    "sign_webhook",
    "verify_webhook",
]
