"""Public vocabulary of the email-validation.org API.

These lists mirror the OpenAPI document.
"""

from __future__ import annotations

from typing import Final, Literal, TypeGuard

DEFAULT_BASE_URL: Final = "https://api.email-validation.org"
# EU data residency: validated and stored in the EU. Pass it as base_url to use the EU endpoint.
EU_BASE_URL: Final = "https://api-eu.email-validation.org"
SANDBOX_DOMAIN: Final = "sandbox.email-validation.org"
"""Free test addresses: ``<reason>@sandbox.email-validation.org`` returns that reason and costs nothing."""

Status = Literal["valid", "invalid", "catch_all", "unknown", "disposable"]
STATUSES: Final[tuple[Status, ...]] = ("valid", "invalid", "catch_all", "unknown", "disposable")

REASONS_BY_STATUS: Final[dict[str, tuple[str, ...]]] = {
    "valid": (
        "accepted",
        "alias",
        "normalized",
        "low_engagement",
        "high_engagement",
        "trusted_catch_all",
        "ai_agent",
        "role_account",
        "abuse_linked",
        "suppressed",
        "trap_pattern",
        "spamtrap",
        "complainer",
    ),
    "invalid": (
        "no_mailbox",
        "no_inbound_mail",
        "invalid_syntax",
        "likely_typo",
        "no_dns",
        "mailbox_full",
        "unroutable",
        "unspecified",
    ),
    "catch_all": ("catch_all", "role_catch_all", "forwarding_domain"),
    "unknown": (
        "server_unavailable",
        "temporary_error",
        "greylisted",
        "anti_spam_block",
        "timeout",
        "internal_error",
    ),
    "disposable": ("disposable",),
}
# catalogue order: by status, unknown last
_REASON_ORDER: Final = ("valid", "invalid", "catch_all", "disposable", "unknown")
REASONS: Final[tuple[str, ...]] = tuple(r for s in _REASON_ORDER for r in REASONS_BY_STATUS[s])

Reason = Literal[
    "accepted",
    "alias",
    "normalized",
    "low_engagement",
    "high_engagement",
    "trusted_catch_all",
    "ai_agent",
    "role_account",
    "abuse_linked",
    "suppressed",
    "trap_pattern",
    "spamtrap",
    "complainer",
    "no_mailbox",
    "no_inbound_mail",
    "invalid_syntax",
    "likely_typo",
    "no_dns",
    "mailbox_full",
    "unroutable",
    "unspecified",
    "catch_all",
    "role_catch_all",
    "forwarding_domain",
    "disposable",
    "server_unavailable",
    "temporary_error",
    "greylisted",
    "anti_spam_block",
    "timeout",
    "internal_error",
]
"""The reasons this SDK version knows. A newer API can send others: results keep the raw string."""


def is_status(value: object) -> TypeGuard[Status]:
    """True for one of the five public statuses (``STATUSES``)."""
    return isinstance(value, str) and value in STATUSES


def is_reason(value: object) -> TypeGuard[Reason]:
    """True for a reason this SDK version knows (``REASONS``)."""
    return isinstance(value, str) and value in REASONS


Action = Literal["send", "send_with_caution", "remove", "retry_later"]
ACTIONS: Final[tuple[Action, ...]] = ("send", "send_with_caution", "remove", "retry_later")

SMTP_PROVIDERS: Final[tuple[str, ...]] = (
    "google",
    "microsoft",
    "yahoo",
    "apple",
    "zoho",
    "proton",
    "fastmail",
    "gmx",
    "yandex",
    "mailru",
    "amazon",
    "mimecast",
    "proofpoint",
    "barracuda",
    "other",
)

BulkJobStatus = Literal[
    "analyzing",
    "ready",
    "queued",
    "running",
    "cancelling",
    "finalizing",
    "completed",
    "failed",
    "cancelled",
    "expired",
]
BULK_JOB_STATUSES: Final[tuple[str, ...]] = (
    "analyzing",
    "ready",
    "queued",
    "running",
    "cancelling",
    "finalizing",
    "completed",
    "failed",
    "cancelled",
    "expired",
)
TERMINAL_BULK_JOB_STATUSES: Final[frozenset[str]] = frozenset({"completed", "failed", "cancelled", "expired"})

ERROR_CODES: Final[tuple[str, ...]] = (
    "invalid_request",
    "unauthorized",
    "insufficient_credits",
    "forbidden",
    "forbidden_origin",
    "not_found",
    "conflict",
    "length_required",
    "payload_too_large",
    "rate_limited",
    "abuse_throttled",
    "key_daily_cap",
    "internal_error",
    "service_unavailable",
    "upstream_capacity",
)

DEFAULT_WEBHOOK_TOLERANCE: Final = 300
"""Seconds a webhook timestamp may differ from now (``verify_webhook``'s default ``tolerance``)."""

# Every ``type`` a webhook delivery can carry; ``webhook.test`` is sent only by "Send test" in the dashboard.
WEBHOOK_EVENTS: Final[tuple[str, ...]] = (
    "bulk.completed",
    "bulk.failed",
    "credits.low",
    "credits.expiring",
    "webhook.test",
)


def sandbox_address(reason: str) -> str:
    """``<reason>@sandbox.email-validation.org`` (raises ``ValueError`` for an unknown reason)."""
    if reason not in REASONS:
        raise ValueError(f"unknown reason: {reason!r}")
    return f"{reason}@{SANDBOX_DOMAIN}"
