from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

from robe_svc_communication_email_persistence.database import _newer


def test_timestamp_ties_are_resolved_by_stable_event_id_order() -> None:
    occurred_at = datetime(2026, 3, 8, 12, 0, tzinfo=timezone.utc)
    lower_id = UUID("00000000-0000-0000-0000-000000000001")
    higher_id = UUID("00000000-0000-0000-0000-000000000002")

    assert _newer(occurred_at, higher_id, (occurred_at, lower_id))
    assert not _newer(occurred_at, lower_id, (occurred_at, higher_id))
