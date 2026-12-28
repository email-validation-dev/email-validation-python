"""Typed shapes of API responses (plain dicts at runtime). See the OpenAPI document for every field."""

from __future__ import annotations

from typing import Literal, TypedDict, Union

from .constants import Action, BulkJobStatus, Status


class ValidationResult(TypedDict):
    email: str
    status: Status
    reason: str
    action: Action
    account: str | None
    domain: str | None
    did_you_mean: str | None
    free_email: bool | None
    role_account: bool | None
    disposable: bool | None
    catch_all_domain: bool | None
    mx_found: bool | None
    mx_record: str | None
    smtp_provider: str | None
    domain_age_days: int | None
    processed_at: str
    credits_used: Literal[0, 1]
    request_id: str


class CreditLot(TypedDict):
    remaining: int
    expires_at: str


class Credits(TypedDict):
    balance: int
    debt: int
    pending: int
    lots: list[CreditLot]


class StatusCounts(TypedDict, total=False):
    valid: int
    invalid: int
    catch_all: int
    unknown: int
    disposable: int


class UsageDay(TypedDict):
    date: str
    credits_used: int
    by_status: StatusCounts


class UsageByKey(TypedDict):
    key_id: str
    name: str | None
    last4: str | None
    credits_used: int


class UsageTotals(TypedDict):
    credits_used: int
    by_status: StatusCounts


# Functional syntax because "from" is a Python keyword.
UsageResponse = TypedDict(
    "UsageResponse",
    {
        "from": str,
        "to": str,
        "group_by": Literal["day", "key"],
        "totals": UsageTotals,
        "items": list[Union[UsageDay, UsageByKey]],
    },
)


class BulkJob(TypedDict):
    id: str
    status: BulkJobStatus
    filename: str | None
    total_rows: int | None
    unique_emails: int | None
    duplicates: int | None
    syntax_invalid: int | None
    local_answered: int | None
    processed: int
    credits_reserved: int
    credits_charged: int
    counts: StatusCounts
    error_code: str | None
    webhook_endpoint_id: str | None
    created_at: str
    started_at: str | None
    finished_at: str | None
    expires_at: str


class BulkJobPage(TypedDict):
    """One page of ``bulk.list``: newest first; ``next_cursor`` is ``None`` on the last page."""

    items: list[BulkJob]
    next_cursor: str | None


class BatchError(TypedDict):
    """Why one address of ``validate_batch`` has no result: the API's code, or ``connection_error`` / ``timeout`` when
    the answer ended before this address's line."""

    code: str
    message: str
    request_id: str | None
    retry_after_s: int | None


class BatchItem(TypedDict):
    """One address of ``validate_batch``: ``index`` is its place in the list; exactly one of the other two is set."""

    index: int
    result: ValidationResult | None
    error: BatchError | None


class ServiceStatus(TypedDict):
    status: Literal["operational", "degraded", "outage"]
    components: dict[str, str]
    updated_at: str


class WebhookEvent(TypedDict):
    type: Literal["bulk.completed", "bulk.failed", "credits.low", "credits.expiring", "webhook.test"]
    timestamp: str
    data: dict[str, object]
