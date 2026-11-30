from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from psycopg.errors import ForeignKeyViolation, InsufficientPrivilege

from robe_svc_communication_email_persistence.database import (
    DatabaseSettings,
    ErasedAccountGeneration,
    EventIdentityConflict,
    apply_event,
    erase_account_generation,
)
from robe_svc_communication_email_persistence.events import parse_retrieved_event
from robe_svc_communication_email_persistence.migrate import migrate

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def database() -> DatabaseSettings:
    required = (
        "DATABASE_MIGRATION_HOST",
        "DATABASE_MIGRATION_NAME",
        "DATABASE_MIGRATION_USER",
        "DATABASE_MIGRATION_PASSWORD",
        "DATABASE_APP_PASSWORD",
        "DATABASE_ERASURE_PASSWORD",
        "DATABASE_ERASURE_HOST",
        "DATABASE_ERASURE_NAME",
        "DATABASE_ERASURE_USER",
        "DATABASE_HOST",
        "DATABASE_NAME",
        "DATABASE_USER",
        "DATABASE_PASSWORD",
    )
    if any(not os.environ.get(name) for name in required):
        pytest.skip("Set isolated PostgreSQL 17 migration and runtime credentials.")
    migrate()
    return DatabaseSettings.from_environment()


@pytest.fixture
def erasure_database() -> DatabaseSettings:
    return DatabaseSettings.from_environment("DATABASE_ERASURE_")


@pytest.fixture
def migration_database(database) -> DatabaseSettings:
    return DatabaseSettings.from_environment("DATABASE_MIGRATION_")


def _event(
    account_id: str,
    message_id: str,
    *,
    occurred_at: datetime,
    body: str,
    complete: bool = True,
    partial_reason: str | None = None,
    event_id: str | None = None,
):
    value = {
        "event_id": event_id or str(uuid4()),
        "event_type": "communication.email.retrieved",
        "contract_version": "2",
        "occurred_at": occurred_at.isoformat(timespec="microseconds").replace(
            "+00:00", "Z"
        ),
        "source": "robe-svc-communication-email-gmail",
        "correlation_id": str(uuid4()),
        "causation_id": str(uuid4()),
        "payload": {
            "email_identity": {
                "provider": "gmail",
                "source_account_id": account_id,
                "source_message_id": message_id,
            },
            "sender": {"name": None, "address": "synthetic@example.test"},
            "subject": "Synthetic integration event",
            "received_at": None,
            "body_text": body,
            "body_complete": complete,
            "partial_reason": partial_reason,
            "normalization_warnings": [],
        },
    }
    return parse_retrieved_event(
        json.dumps(value, separators=(",", ":")).encode("utf-8")
    )


def _utc(minutes: int = 0) -> datetime:
    return datetime(2026, 3, 8, 12, tzinfo=timezone.utc) + timedelta(minutes=minutes)


def test_transactional_deduplication_rejects_conflicting_event_id(
    database, erasure_database
) -> None:
    account_id = f"integration-{uuid4()}"
    first = _event(account_id, "message-1", occurred_at=_utc(), body="Complete body")
    try:
        assert apply_event(database, first).status == "applied"
        assert apply_event(database, first).status == "duplicate"
        conflicting = _event(
            account_id,
            "message-1",
            occurred_at=_utc(),
            body="Changed body",
            event_id=str(first.event_id),
        )
        with pytest.raises(EventIdentityConflict):
            apply_event(database, conflicting)

        with database.connect() as connection:
            assert connection.execute(
                """
                SELECT count(*)
                FROM communication_email.email
                WHERE account_generation_id = %s
                """,
                (account_id,),
            ).fetchone()[0] == 1
            assert connection.execute(
                """
                SELECT count(*)
                FROM communication_email.event_receipt AS receipt
                JOIN communication_email.email AS email USING (email_id)
                WHERE email.account_generation_id = %s
                """,
                (account_id,),
            ).fetchone()[0] == 1
    finally:
        erase_account_generation(erasure_database, account_id)


def test_latest_outcome_and_latest_complete_content_are_distinct(
    database, erasure_database, migration_database
) -> None:
    account_id = f"integration-{uuid4()}"
    try:
        complete_first = _event(
            account_id, "message-1", occurred_at=_utc(), body="Original complete body"
        )
        partial_latest = _event(
            account_id,
            "message-1",
            occurred_at=_utc(5),
            body="Partial fragment",
            complete=False,
            partial_reason="external_body_unavailable",
        )
        complete_between = _event(
            account_id,
            "message-1",
            occurred_at=_utc(3),
            body="Newer complete body",
        )
        out_of_order = _event(
            account_id, "message-1", occurred_at=_utc(-1), body="Old body"
        )

        assert apply_event(database, complete_first).content_applied
        assert apply_event(database, partial_latest).latest_outcome_applied
        between_result = apply_event(database, complete_between)
        assert between_result.content_applied
        assert not between_result.latest_outcome_applied
        assert apply_event(database, complete_between).status == "duplicate"
        assert apply_event(database, out_of_order).status == "stale"

        with migration_database.connect() as connection:
            row = connection.execute(
                """
                SELECT content.body_text, latest.outcome, latest.partial_reason,
                       latest.partial_body_text
                FROM communication_email.email AS email
                JOIN communication_email.email_content AS content USING (email_id)
                JOIN communication_email.latest_retrieval AS latest USING (email_id)
                WHERE email.account_generation_id = %s
                """,
                (account_id,),
            ).fetchone()
        assert row == (
            "Newer complete body",
            "partial",
            "external_body_unavailable",
            "Partial fragment",
        )
    finally:
        erase_account_generation(erasure_database, account_id)


def test_concurrent_out_of_order_events_converge_on_latest_complete_content(
    database, erasure_database, migration_database
) -> None:
    account_id = f"integration-{uuid4()}"
    events = [
        _event(account_id, "message-1", occurred_at=_utc(), body="Earlier complete"),
        _event(account_id, "message-1", occurred_at=_utc(1), body="Latest complete"),
    ]
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda event: apply_event(database, event), events))
        assert {result.status for result in results} <= {"applied", "stale"}
        with migration_database.connect() as connection:
            body = connection.execute(
                """
                SELECT body_text FROM communication_email.email_content AS content
                JOIN communication_email.email USING (email_id)
                WHERE account_generation_id = %s
                """,
                (account_id,),
            ).fetchone()[0]
        assert body == "Latest complete"
    finally:
        erase_account_generation(erasure_database, account_id)


def test_receipt_provenance_foreign_key_requires_same_email(
    database, erasure_database
) -> None:
    account_id = f"integration-{uuid4()}"
    first = _event(account_id, "message-1", occurred_at=_utc(), body="Complete body")
    second = _event(
        account_id,
        "message-2",
        occurred_at=_utc(),
        body="Partial body",
        complete=False,
        partial_reason="external_body_unavailable",
    )
    try:
        apply_event(database, first)
        apply_event(database, second)
        with database.connect() as connection:
            email_ids = connection.execute(
                """
                SELECT email_id FROM communication_email.email
                WHERE account_generation_id = %s
                ORDER BY source_message_id
                """,
                (account_id,),
            ).fetchall()
            with pytest.raises(ForeignKeyViolation):
                connection.execute(
                    """
                    INSERT INTO communication_email.email_content (
                        email_id, body_text, content_event_id
                    )
                    VALUES (%s, %s, %s)
                    """,
                    (email_ids[1][0], "Invalid provenance", first.event_id),
                )
            connection.rollback()
    finally:
        erase_account_generation(erasure_database, account_id)


def test_erasure_fences_a_generation_that_was_never_persisted(
    database, erasure_database
) -> None:
    account_id = f"erased-before-ingestion-{uuid4()}"
    event = _event(account_id, "message-1", occurred_at=_utc(), body="Late body")

    erase_account_generation(erasure_database, account_id)

    with pytest.raises(ErasedAccountGeneration):
        apply_event(database, event)
    with database.connect() as connection:
        row = connection.execute(
            """
            SELECT provider, erased_at
            FROM communication_email.account_generation
            WHERE account_generation_id = %s
            """,
            (account_id,),
        ).fetchone()
    assert row is not None
    assert row[0] is None
    assert row[1] is not None


def test_consumer_role_cannot_delete_or_erase(database) -> None:
    with database.connect() as connection:
        assert connection.execute(
            """
            SELECT
                has_column_privilege(
                    current_user,
                    'communication_email.content_warning',
                    'email_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.content_warning',
                    'warning_code',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.retrieval_warning',
                    'email_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.retrieval_warning',
                    'warning_code',
                    'SELECT'
                ),
                has_table_privilege(
                    current_user,
                    'communication_email.email_content',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.email_content',
                    'email_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.email_content',
                    'content_event_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.email_content',
                    'body_text',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.email_content',
                    'sender_address',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.email_content',
                    'subject',
                    'SELECT'
                ),
                has_table_privilege(
                    current_user,
                    'communication_email.latest_retrieval',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.latest_retrieval',
                    'email_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.latest_retrieval',
                    'latest_event_id',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.latest_retrieval',
                    'outcome',
                    'SELECT'
                ),
                has_column_privilege(
                    current_user,
                    'communication_email.latest_retrieval',
                    'partial_body_text',
                    'SELECT'
                )
            """
        ).fetchone() == (
            True,
            False,
            True,
            False,
            False,
            True,
            True,
            False,
            False,
            False,
            False,
            True,
            True,
            False,
            False,
        )
        with pytest.raises(InsufficientPrivilege):
            connection.execute(
                "SELECT body_text FROM communication_email.email_content LIMIT 0"
            )
        connection.rollback()
        with pytest.raises(InsufficientPrivilege):
            connection.execute(
                "SELECT partial_body_text FROM communication_email.latest_retrieval LIMIT 0"
            )
        connection.rollback()
        with pytest.raises(InsufficientPrivilege):
            connection.execute(
                "DELETE FROM communication_email.email_content WHERE false"
            )
        connection.rollback()
        with pytest.raises(InsufficientPrivilege):
            connection.execute(
                "SELECT communication_email.erase_account_generation(%s)",
                ("synthetic-denied-erasure",),
            )
        connection.rollback()
