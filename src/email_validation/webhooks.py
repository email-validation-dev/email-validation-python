"""Webhook signature verification (Standard Webhooks scheme).

Signed content: ``{webhook-id}.{webhook-timestamp}.{raw body}``; HMAC-SHA256 with the endpoint secret (the part after
``whsec_``, base64-decoded); header ``webhook-signature: v1,<base64> [v1,<base64> …]``.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
import time
from collections.abc import Iterable, Sequence
from typing import Protocol, Union, cast

from .constants import DEFAULT_WEBHOOK_TOLERANCE
from .errors import WebhookVerificationError
from .types import WebhookEvent

DEFAULT_TOLERANCE = DEFAULT_WEBHOOK_TOLERANCE
"""Former name of ``DEFAULT_WEBHOOK_TOLERANCE`` (kept for 1.0 callers)."""

_SPACES = re.compile(r" +")


class WebhookHeaders(Protocol):
    """Anything whose ``items()`` gives ``(name, value)`` pairs, the value a string or a list of strings: a ``dict``,
    any ``Mapping[str, str]`` or ``Mapping[str, list[str]]``, or a web framework's header object (Flask's
    ``request.headers``, a Werkzeug ``Headers``, which is not a ``Mapping``; Django, Starlette and aiohttp headers).
    Repeated pairs and names differing only in case are joined with one space."""

    def items(self) -> Iterable[tuple[str, Union[str, Sequence[str]]]]: ...


def _missing() -> WebhookVerificationError:
    return WebhookVerificationError("Missing webhook headers.")


def _header(headers: WebhookHeaders, name: str) -> str | None:
    """Every value of ``name`` (any case), joined with one space; None when absent."""
    try:
        pairs = list(headers.items())
    except (AttributeError, TypeError, ValueError):
        raise _missing() from None
    values: list[str] = []
    for pair in pairs:
        try:
            key, value = pair
        except (TypeError, ValueError):
            raise _missing() from None
        if not isinstance(key, str) or key.lower() != name:
            continue
        if isinstance(value, str):
            values.append(value)
        elif isinstance(value, (list, tuple)) and all(isinstance(v, str) for v in value):
            values.extend(value)
        else:
            raise _missing()
    return " ".join(values) if values else None


def _keyed(secret: object) -> hmac.HMAC | str:
    """The HMAC of the secret, or why there is none."""
    if not isinstance(secret, str) or not secret:
        return "Missing webhook secret."
    try:
        key = base64.b64decode(secret.removeprefix("whsec_"), validate=True)
    except (binascii.Error, ValueError):
        key = b""
    if not key:
        return "The webhook secret is not valid (expected whsec_ followed by base64)."
    return hmac.new(key, digestmod=hashlib.sha256)


def _as_bytes(payload: bytes | str) -> bytes:
    return payload.encode("utf-8", "surrogatepass") if isinstance(payload, str) else bytes(payload)


def sign_webhook(msg_id: str, timestamp: int, payload: bytes | str, secret: str) -> str:
    """The ``webhook-signature`` value for a payload (useful to test your endpoint locally)."""
    mac = _keyed(secret)
    del secret
    signed = f"{msg_id}.{timestamp}.".encode() + _as_bytes(payload)
    if isinstance(mac, str):
        raise WebhookVerificationError(mac)
    mac.update(signed)
    return "v1," + base64.b64encode(mac.digest()).decode("ascii")


def _matches(mac: hmac.HMAC, signed: bytes, signatures: str) -> bool:
    """Whether one of the header's ``v1`` signatures is the one of ``signed``."""
    mac.update(signed)
    expected = mac.digest()
    # Split on runs of spaces; a stack that joins repeated header lines with ", " leaves one trailing comma.
    for entry in _SPACES.split(signatures):
        version, _, sig = entry.removesuffix(",").partition(",")
        if version != "v1" or not sig:
            continue
        try:
            given = base64.b64decode(sig, validate=True)
        except (binascii.Error, ValueError):
            continue
        if hmac.compare_digest(given, expected):
            return True
    return False


def verify_webhook(
    payload: bytes | str,
    headers: WebhookHeaders,
    secret: str,
    *,
    tolerance: int | None = DEFAULT_WEBHOOK_TOLERANCE,
    now: int | None = None,
) -> WebhookEvent:
    """Verifies a delivery and returns the parsed event.

    Pass the raw request body (before any JSON parsing) and the request headers (a mapping or a framework's header object such as Flask's ``request.headers``; names in
    any case).
    Raises ``WebhookVerificationError`` when headers are missing, the timestamp is outside ``tolerance`` seconds
    (``None``: ``DEFAULT_WEBHOOK_TOLERANCE``), no signature matches or the signed body is not a JSON object.
    Deduplicate on the ``webhook-id`` header: retries reuse it.
    """
    mac = _keyed(secret)
    del secret
    msg_id = _header(headers, "webhook-id")
    timestamp = _header(headers, "webhook-timestamp")
    signatures = _header(headers, "webhook-signature")
    if not msg_id or not timestamp or not signatures:
        raise WebhookVerificationError("Missing webhook headers.")
    if not (timestamp.isascii() and timestamp.isdigit()) or len(timestamp) > 12:
        raise WebhookVerificationError("Invalid webhook timestamp.")
    current = int(time.time()) if now is None else now
    # not (… <= …): a tolerance or time that is not a number refuses the delivery
    if not abs(current - int(timestamp)) <= (DEFAULT_WEBHOOK_TOLERANCE if tolerance is None else tolerance):
        raise WebhookVerificationError("Webhook timestamp is outside the allowed tolerance.")

    body = _as_bytes(payload)
    if isinstance(mac, str):
        raise WebhookVerificationError(mac)
    if not _matches(mac, _as_bytes(f"{msg_id}.{timestamp}.") + body, signatures):
        raise WebhookVerificationError("No webhook signature matched.")
    try:
        event = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError):  # RecursionError: nested deeper than the reader goes
        event = None
    if not isinstance(event, dict):
        raise WebhookVerificationError("The webhook body is not JSON.")
    return cast(WebhookEvent, event)
