from __future__ import annotations

import json
from collections.abc import Set
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from uuid import UUID

import rfc8785

MAX_EVENT_BYTES = 8_000_000
MAX_BODY_BYTES = 1_000_000
EVENT_TYPE = "communication.email.retrieved"
EVENT_VERSION = "2"
EVENT_SOURCE = "robe-svc-communication-email-gmail"
GENERATION_LOCK_SEED = 673845219
PARTIAL_REASONS = frozenset(
    {
        "body_limit",
        "event_size_limit",
        "external_body_unavailable",
        "invalid_body",
        "mime_structure_limit",
        "provider_response_limit",
    }
)


class InvalidEvent(ValueError):
    """A retrieved-email event does not satisfy the v2 contract."""


class EventTooLarge(InvalidEvent):
    """A serialized retrieved-email event exceeds its transport bound."""


@dataclass(frozen=True)
class RetrievedEmailEvent:
    event_id: UUID
    occurred_at: datetime
    provider: str
    account_generation_id: str
    source_message_id: str
    source_thread_id: str | None
    sender_name: str | None
    sender_address: str | None
    subject: str | None
    received_at: datetime | None
    body_text: str
    body_complete: bool
    partial_reason: str | None
    normalization_warnings: tuple[str, ...]
    canonical_content_hash: bytes


def _object(
    value: object,
    field: str,
    required: Set[str],
    optional: Set[str] = frozenset(),
) -> dict[str, object]:
    if not isinstance(value, dict):
        raise InvalidEvent(f"{field} must be an object.")
    if required - value.keys() or value.keys() - required - optional:
        raise InvalidEvent(f"{field} has missing or unsupported fields.")
    return value


def _text(value: object, field: str, *, max_length: int | None = None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"{field} must be non-empty text.")
    if max_length is not None and len(value) > max_length:
        raise InvalidEvent(f"{field} exceeds its character limit.")
    return value


def _optional_text(
    value: object, field: str, *, max_length: int | None = None
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidEvent(f"{field} must be text or null.")
    if max_length is not None and len(value) > max_length:
        raise InvalidEvent(f"{field} exceeds its character limit.")
    return value


def _timestamp(value: object, field: str, *, require_utc: bool = False) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidEvent(f"{field} must be an ISO 8601 timestamp or null.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise InvalidEvent(f"{field} must be an ISO 8601 timestamp.") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise InvalidEvent(f"{field} must include a timezone.")
    if require_utc and parsed.utcoffset() != timedelta(0):
        raise InvalidEvent(f"{field} must use UTC.")
    return parsed.astimezone(timezone.utc)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise InvalidEvent("Event JSON must not contain duplicate object keys.")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise InvalidEvent(f"Event JSON contains unsupported numeric constant {value}.")


def parse_retrieved_event(data: bytes) -> RetrievedEmailEvent:
    if len(data) > MAX_EVENT_BYTES:
        raise EventTooLarge("Serialized event exceeds the 8,000,000-byte limit.")
    try:
        raw_event = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidEvent("Event data must be UTF-8 JSON.") from error

    envelope = _object(
        raw_event,
        "event",
        {
            "event_id",
            "event_type",
            "contract_version",
            "occurred_at",
            "source",
            "correlation_id",
            "causation_id",
            "payload",
        },
    )
    if envelope["event_type"] != EVENT_TYPE or envelope["contract_version"] != EVENT_VERSION:
        raise InvalidEvent("Unsupported retrieved-email event type or version.")
    if envelope["source"] != EVENT_SOURCE:
        raise InvalidEvent("Unexpected retrieved-email event source.")
    event_id_text = _text(envelope["event_id"], "event_id")
    try:
        event_id = UUID(event_id_text)
    except ValueError as error:
        raise InvalidEvent("event_id must be a UUID.") from error
    if str(event_id) != event_id_text:
        raise InvalidEvent("event_id must use canonical lowercase UUID form.")
    occurred_at = _timestamp(envelope["occurred_at"], "occurred_at", require_utc=True)
    if occurred_at is None:
        raise InvalidEvent("occurred_at is required.")
    _text(envelope["correlation_id"], "correlation_id", max_length=256)
    _text(envelope["causation_id"], "causation_id", max_length=256)

    payload = _object(
        envelope["payload"],
        "payload",
        {
            "email_identity",
            "sender",
            "subject",
            "received_at",
            "body_text",
            "body_complete",
            "partial_reason",
            "normalization_warnings",
        },
    )
    identity = _object(
        payload["email_identity"],
        "email_identity",
        {"provider", "source_account_id", "source_message_id"},
        {"source_thread_id"},
    )
    provider = _text(identity["provider"], "email_identity.provider", max_length=64)
    if provider != "gmail":
        raise InvalidEvent("Only the Gmail provider is supported by this contract increment.")
    account_generation_id = _text(
        identity["source_account_id"], "email_identity.source_account_id", max_length=256
    )
    source_message_id = _text(
        identity["source_message_id"], "email_identity.source_message_id", max_length=256
    )
    source_thread_id = identity.get("source_thread_id")
    if source_thread_id is not None:
        source_thread_id = _text(
            source_thread_id, "email_identity.source_thread_id", max_length=256
        )

    sender = _object(payload["sender"], "sender", {"name", "address"})
    sender_name = _optional_text(sender["name"], "sender.name", max_length=1024)
    sender_address = _optional_text(
        sender["address"], "sender.address", max_length=320
    )
    subject = _optional_text(payload["subject"], "subject", max_length=4096)
    received_at = _timestamp(payload["received_at"], "received_at")
    body_text = payload["body_text"]
    if not isinstance(body_text, str):
        raise InvalidEvent("body_text must be text.")
    try:
        body_bytes = body_text.encode("utf-8", errors="strict")
    except UnicodeEncodeError as error:
        raise InvalidEvent("body_text must contain valid Unicode.") from error
    if len(body_bytes) > MAX_BODY_BYTES:
        raise InvalidEvent("body_text exceeds the 1,000,000-byte limit.")

    body_complete = payload["body_complete"]
    if not isinstance(body_complete, bool):
        raise InvalidEvent("body_complete must be a boolean.")
    partial_reason = payload["partial_reason"]
    if body_complete:
        if partial_reason is not None:
            raise InvalidEvent("Complete body content must not have a partial reason.")
    elif not isinstance(partial_reason, str) or partial_reason not in PARTIAL_REASONS:
        raise InvalidEvent("Incomplete body content must have a supported partial reason.")

    warnings = payload["normalization_warnings"]
    if (
        not isinstance(warnings, list)
        or len(warnings) > 32
        or any(not isinstance(item, str) or not item or len(item) > 64 for item in warnings)
        or len(set(warnings)) != len(warnings)
    ):
        raise InvalidEvent("normalization_warnings must contain at most 32 unique codes.")

    try:
        canonical_hash = sha256(rfc8785.dumps(raw_event)).digest()
    except (TypeError, ValueError) as error:
        raise InvalidEvent("Event content cannot be canonicalized.") from error
    return RetrievedEmailEvent(
        event_id=event_id,
        occurred_at=occurred_at,
        provider=provider,
        account_generation_id=account_generation_id,
        source_message_id=source_message_id,
        source_thread_id=source_thread_id,
        sender_name=sender_name,
        sender_address=sender_address,
        subject=subject,
        received_at=received_at,
        body_text=body_text,
        body_complete=body_complete,
        partial_reason=partial_reason,
        normalization_warnings=tuple(warnings),
        canonical_content_hash=canonical_hash,
    )
