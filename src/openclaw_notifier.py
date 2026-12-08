"""Send a fixed notification through OpenClaw's authenticated message tool."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from typing import Any, Iterator
from urllib.parse import urlsplit

import requests


class OpenClawNotificationError(RuntimeError):
    """A sanitized configuration, transport, or delivery failure."""


@dataclass(frozen=True)
class OpenClawConfig:
    base_url: str = ""
    token: str = field(default="", repr=False)
    timeout_seconds: float = 15.0


_ENVELOPE_KEYS = (
    "details",
    "payload",
    "result",
    "results",
    "sendResult",
    "toolResult",
    "structuredContent",
    "messageDelivery",
    "content",
)
_FAILURE_STATUSES = {
    "error", "failed", "incomplete", "partial", "partial_failed", "suppressed",
    "skipped", "dry_run", "dryrun", "queued", "pending", "unknown", "not_delivered",
    "not_sent", "noop", "no_op",
}


def _status(value: Any) -> str:
    return value.strip().lower().replace("-", "_") if isinstance(value, str) else ""


def _result_records(value: Any, *, depth: int = 0, kind: str = "") -> Iterator[tuple[dict, str]]:
    """Visit known tool envelopes, including JSON serialized in text content."""
    if depth > 8:
        return
    if isinstance(value, list):
        for item in value:
            yield from _result_records(item, depth=depth + 1, kind=kind)
    elif isinstance(value, dict):
        yield value, kind
        text = value.get("text")
        if isinstance(text, str):
            try:
                parsed = json.loads(text)
            except (ValueError, TypeError):
                pass
            else:
                yield from _result_records(parsed, depth=depth + 1)
        for key in _ENVELOPE_KEYS:
            if key in value:
                yield from _result_records(value[key], depth=depth + 1, kind=key)


def _delivery_confirmed(result: Any) -> bool:
    records = list(_result_records(result))
    confirmed = False
    for record, kind in records:
        statuses = {_status(record.get("status")), _status(record.get("deliveryStatus"))}
        if (
            record.get("isError") is True
            or record.get("ok") is False
            or record.get("success") is False
            or record.get("delivered") is False
            or record.get("complete") is False
            or record.get("sent") is False
            or record.get("dryRun") is True
            or record.get("partialDelivery") is True
            or record.get("sentBeforeError") is True
            or bool(record.get("error"))
            or statuses.intersection(_FAILURE_STATUSES)
        ):
            return False
        message_id = record.get("messageId") or record.get("primaryPlatformMessageId")
        if _status(message_id) in {"skipped", "suppressed"}:
            return False
        # Current core tools attach a delivery fact. Older tools return the
        # provider's messageId in details and/or JSON text content instead.
        if (
            (kind == "messageDelivery" and _status(record.get("status")) == "settled")
            or statuses.intersection({"sent", "delivered"})
            or record.get("delivered") is True
            or (isinstance(message_id, str) and bool(message_id.strip()))
            or (isinstance(message_id, int) and not isinstance(message_id, bool) and message_id > 0)
        ):
            confirmed = True
    return confirmed


def _validate_config(config: OpenClawConfig) -> tuple[str, str, float]:
    try:
        base_url = config.base_url.strip()
        parsed = urlsplit(base_url)
        token = config.token.strip()
        timeout = float(config.timeout_seconds)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.port == 0
            or any(ord(char) < 32 or ord(char) == 127 for char in base_url)
            or not token
            or any(ord(char) < 32 or ord(char) >= 127 for char in token)
            or isinstance(config.timeout_seconds, bool)
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise OpenClawNotificationError("OpenClaw configuration is invalid.") from None
    return base_url.rstrip("/") + "/tools/invoke", token, timeout


def send_openclaw_message(
    config: OpenClawConfig,
    *,
    channel: str,
    target: str,
    message: str,
    account_id: str = "",
) -> None:
    """Send once; only a confirmed tool delivery counts as success.

    Failures contain no credentials, gateway URL, or provider response text.
    The caller owns retry and deduplication policy; this function never retries
    an ambiguous transport outcome or performs an agent/model turn.
    """
    endpoint, token, timeout = _validate_config(config)
    if (
        any(not isinstance(value, str) or not value.strip() for value in (channel, target, message))
        or not isinstance(account_id, str)
    ):
        raise OpenClawNotificationError("OpenClaw message parameters are invalid.")
    args: dict[str, Any] = {
        "action": "send",
        "channel": channel.strip(),
        "target": target.strip(),
        "message": message,
    }
    if account_id.strip():
        args["accountId"] = account_id.strip()
    try:
        response = requests.post(
            endpoint,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"tool": "message", "args": args},
            timeout=timeout,
            allow_redirects=False,
        )
    except requests.Timeout:
        raise OpenClawNotificationError("OpenClaw request timed out; delivery is unknown.") from None
    except (requests.RequestException, ValueError):
        raise OpenClawNotificationError("OpenClaw request failed; delivery is unknown.") from None
    if response.status_code != 200:
        raise OpenClawNotificationError(f"OpenClaw returned HTTP {response.status_code}.")
    try:
        payload = response.json()
    except (ValueError, TypeError):
        raise OpenClawNotificationError("OpenClaw returned an invalid response.") from None
    if (
        not isinstance(payload, dict)
        or payload.get("ok") is not True
        or payload.get("isError") is True
        or not _delivery_confirmed(payload.get("result"))
    ):
        raise OpenClawNotificationError("OpenClaw did not confirm message delivery.")
