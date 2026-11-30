from __future__ import annotations

import json
from uuid import uuid4

import pytest

from robe_svc_communication_email_persistence.events import (
    MAX_BODY_BYTES,
    MAX_EVENT_BYTES,
    EventTooLarge,
    InvalidEvent,
    parse_retrieved_event,
)


def event_payload(
    *,
    body_text: str = "Synthetic email body",
    body_complete: bool = True,
    partial_reason: str | None = None,
) -> dict[str, object]:
    return {
        "event_id": str(uuid4()),
        "event_type": "communication.email.retrieved",
        "contract_version": "2",
        "occurred_at": "2026-03-08T12:00:00.123456Z",
        "source": "robe-svc-communication-email-gmail",
        "correlation_id": str(uuid4()),
        "causation_id": str(uuid4()),
        "payload": {
            "email_identity": {
                "provider": "gmail",
                "source_account_id": "generation-001",
                "source_message_id": "message-001",
            },
            "sender": {"name": None, "address": "sender@example.test"},
            "subject": "Synthetic subject",
            "received_at": "2026-03-08T11:00:00Z",
            "body_text": body_text,
            "body_complete": body_complete,
            "partial_reason": partial_reason,
            "normalization_warnings": [],
        },
    }


def encode_event(event: dict[str, object]) -> bytes:
    return json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def test_parses_v2_event_and_hashes_semantic_json_independent_of_key_order() -> None:
    event = event_payload()
    parsed = parse_retrieved_event(encode_event(event))
    reordered = dict(reversed(list(event.items())))

    assert str(parsed.event_id) == str(event["event_id"])
    assert parsed.provider == "gmail"
    assert parsed.account_generation_id == "generation-001"
    assert parsed.source_message_id == "message-001"
    assert parsed.body_complete is True
    assert parsed.occurred_at.isoformat() == "2026-03-08T12:00:00.123456+00:00"
    assert parse_retrieved_event(encode_event(reordered)).canonical_content_hash == (
        parsed.canonical_content_hash
    )


@pytest.mark.parametrize(
    ("body_complete", "partial_reason"),
    [(False, None), (False, []), (True, "external_body_unavailable")],
)
def test_rejects_inconsistent_partial_outcomes(
    body_complete: bool, partial_reason: object
) -> None:
    event = event_payload(body_complete=body_complete)
    payload = event["payload"]
    assert isinstance(payload, dict)
    payload["partial_reason"] = partial_reason

    with pytest.raises(InvalidEvent):
        parse_retrieved_event(encode_event(event))


def test_accepts_identifiable_partial_content() -> None:
    event = event_payload(
        body_text="Available portion",
        body_complete=False,
        partial_reason="external_body_unavailable",
    )

    parsed = parse_retrieved_event(encode_event(event))

    assert parsed.body_text == "Available portion"
    assert parsed.body_complete is False
    assert parsed.partial_reason == "external_body_unavailable"


def test_enforces_body_limit_by_utf8_bytes_without_truncating() -> None:
    event = event_payload(body_text="é" * (MAX_BODY_BYTES // 2 + 1))

    with pytest.raises(InvalidEvent, match="1,000,000-byte limit"):
        parse_retrieved_event(encode_event(event))


def test_enforces_serialized_event_limit() -> None:
    with pytest.raises(EventTooLarge):
        parse_retrieved_event(b" " * (MAX_EVENT_BYTES + 1))


def test_rejects_duplicate_json_keys() -> None:
    with pytest.raises(InvalidEvent, match="duplicate object keys"):
        parse_retrieved_event(b'{"event_id":"first","event_id":"second"}')
