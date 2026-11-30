from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

import psycopg
from psycopg.errors import SerializationFailure

from robe_svc_communication_email_persistence.events import (
    GENERATION_LOCK_SEED,
    RetrievedEmailEvent,
)


class EventIdentityConflict(Exception):
    """An event ID was reused for different semantic content."""


class ErasedAccountGeneration(Exception):
    """An event belongs to an erased authorization generation."""


@dataclass(frozen=True)
class DatabaseSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)

    @classmethod
    def from_environment(cls, prefix: str = "DATABASE_") -> DatabaseSettings:
        required = ("HOST", "NAME", "USER", "PASSWORD")
        missing = [f"{prefix}{key}" for key in required if not os.environ.get(f"{prefix}{key}")]
        if missing:
            raise RuntimeError(f"Missing database settings: {', '.join(missing)}")
        try:
            port = int(os.environ.get(f"{prefix}PORT", "5432"))
        except ValueError as error:
            raise RuntimeError(f"{prefix}PORT must be an integer.") from error
        if not 1 <= port <= 65535:
            raise RuntimeError(f"{prefix}PORT is outside the TCP port range.")
        return cls(
            host=os.environ[f"{prefix}HOST"],
            port=port,
            dbname=os.environ[f"{prefix}NAME"],
            user=os.environ[f"{prefix}USER"],
            password=os.environ[f"{prefix}PASSWORD"],
        )

    def connect(self) -> psycopg.Connection[tuple]:
        return psycopg.connect(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
            autocommit=False,
            connect_timeout=5,
        )


@dataclass(frozen=True)
class ApplyResult:
    status: Literal["applied", "duplicate", "stale"]
    content_applied: bool
    latest_outcome_applied: bool


def _newer(
    occurred_at: datetime,
    event_id: UUID,
    existing: tuple[datetime, UUID] | None,
) -> bool:
    if existing is None:
        return True
    return (occurred_at, str(event_id)) > (existing[0], str(existing[1]))


def apply_event(settings: DatabaseSettings, event: RetrievedEmailEvent) -> ApplyResult:
    with settings.connect() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT pg_advisory_xact_lock_shared(
                    hashtextextended(%s, %s)
                )
                """,
                (event.account_generation_id, GENERATION_LOCK_SEED),
            )
            cursor.execute(
                """
                INSERT INTO communication_email.account_generation (
                    account_generation_id, provider
                )
                VALUES (%s, %s)
                ON CONFLICT (account_generation_id) DO NOTHING
                """,
                (event.account_generation_id, event.provider),
            )
            cursor.execute(
                """
                SELECT provider, erased_at
                FROM communication_email.account_generation
                WHERE account_generation_id = %s
                """,
                (event.account_generation_id,),
            )
            generation = cursor.fetchone()
            if generation is None or generation[1] is not None:
                raise ErasedAccountGeneration
            if generation[0] != event.provider:
                raise EventIdentityConflict("Account generation provider changed.")

            email_lock_key = (
                f"{len(event.account_generation_id)}:{event.account_generation_id}"
                f"{len(event.source_message_id)}:{event.source_message_id}"
            )
            cursor.execute(
                """
                SELECT pg_advisory_xact_lock(
                    hashtextextended(%s, %s)
                )
                """,
                (email_lock_key, GENERATION_LOCK_SEED + 1),
            )
            new_email_id = uuid4()
            cursor.execute(
                """
                INSERT INTO communication_email.email (
                    email_id, account_generation_id, source_message_id
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (account_generation_id, source_message_id) DO NOTHING
                RETURNING email_id
                """,
                (
                    new_email_id,
                    event.account_generation_id,
                    event.source_message_id,
                ),
            )
            email_row = cursor.fetchone()
            if email_row is None:
                cursor.execute(
                    """
                    SELECT email_id
                    FROM communication_email.email
                    WHERE account_generation_id = %s
                      AND source_message_id = %s
                    """,
                    (
                        event.account_generation_id,
                        event.source_message_id,
                    ),
                )
                email_row = cursor.fetchone()
                if email_row is None:
                    raise SerializationFailure("Email business key disappeared during ingestion.")
                email_id = email_row[0]
            else:
                email_id = email_row[0]

            cursor.execute(
                """
                INSERT INTO communication_email.event_receipt (
                    event_id,
                    email_id,
                    canonical_content_hash,
                    occurred_at
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event.event_id,
                    email_id,
                    event.canonical_content_hash,
                    event.occurred_at,
                ),
            )
            inserted_receipt = cursor.fetchone()
            if inserted_receipt is None:
                cursor.execute(
                    """
                    SELECT email_id, canonical_content_hash
                    FROM communication_email.event_receipt
                    WHERE event_id = %s
                    """,
                    (event.event_id,),
                )
                existing = cursor.fetchone()
                if existing is None:
                    raise SerializationFailure("Conflicting event receipt disappeared during ingestion.")
                if (
                    existing[0] != email_id
                    or bytes(existing[1]) != event.canonical_content_hash
                ):
                    raise EventIdentityConflict(str(event.event_id))
                return ApplyResult("duplicate", False, False)

            cursor.execute(
                """
                SELECT receipt.occurred_at, receipt.event_id
                FROM communication_email.email_content AS content
                JOIN communication_email.event_receipt AS receipt
                  ON receipt.email_id = content.email_id
                 AND receipt.event_id = content.content_event_id
                WHERE content.email_id = %s
                """,
                (email_id,),
            )
            current_content = cursor.fetchone()
            content_applied = False
            if event.body_complete and _newer(
                event.occurred_at,
                event.event_id,
                current_content,
            ):
                content_values = (
                    email_id,
                    event.source_thread_id,
                    event.sender_name,
                    event.sender_address,
                    event.subject,
                    event.received_at,
                    event.body_text,
                    event.event_id,
                )
                if current_content is None:
                    cursor.execute(
                        """
                        INSERT INTO communication_email.email_content (
                            email_id, source_thread_id, sender_name, sender_address,
                            subject, received_at, body_text, content_event_id
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        content_values,
                    )
                else:
                    cursor.execute(
                        """
                        UPDATE communication_email.email_content
                        SET source_thread_id = %s,
                            sender_name = %s,
                            sender_address = %s,
                            subject = %s,
                            received_at = %s,
                            body_text = %s,
                            content_event_id = %s
                        WHERE email_id = %s
                        """,
                        (
                            event.source_thread_id,
                            event.sender_name,
                            event.sender_address,
                            event.subject,
                            event.received_at,
                            event.body_text,
                            event.event_id,
                            email_id,
                        ),
                    )
                cursor.execute(
                    "DELETE FROM communication_email.content_warning WHERE email_id = %s",
                    (email_id,),
                )
                cursor.executemany(
                    """
                    INSERT INTO communication_email.content_warning (email_id, warning_code)
                    VALUES (%s, %s)
                    """,
                    [(email_id, warning) for warning in event.normalization_warnings],
                )
                content_applied = True

            cursor.execute(
                """
                SELECT receipt.occurred_at, receipt.event_id
                FROM communication_email.latest_retrieval AS latest
                JOIN communication_email.event_receipt AS receipt
                  ON receipt.email_id = latest.email_id
                 AND receipt.event_id = latest.latest_event_id
                WHERE latest.email_id = %s
                """,
                (email_id,),
            )
            current_outcome = cursor.fetchone()
            latest_outcome_applied = _newer(
                event.occurred_at,
                event.event_id,
                current_outcome,
            )
            if latest_outcome_applied:
                outcome_values = (
                    event.event_id,
                    "complete" if event.body_complete else "partial",
                    event.partial_reason,
                    None if event.body_complete else event.body_text,
                )
                if current_outcome is None:
                    cursor.execute(
                        """
                        INSERT INTO communication_email.latest_retrieval (
                            email_id, latest_event_id, outcome, partial_reason,
                            partial_body_text
                        )
                        VALUES (%s, %s, %s, %s, %s)
                        """,
                        (email_id, *outcome_values),
                    )
                else:
                    cursor.execute(
                        """
                        UPDATE communication_email.latest_retrieval
                        SET latest_event_id = %s,
                            outcome = %s,
                            partial_reason = %s,
                            partial_body_text = %s
                        WHERE email_id = %s
                        """,
                        (*outcome_values, email_id),
                    )
                cursor.execute(
                    "DELETE FROM communication_email.retrieval_warning WHERE email_id = %s",
                    (email_id,),
                )
                cursor.executemany(
                    """
                    INSERT INTO communication_email.retrieval_warning (email_id, warning_code)
                    VALUES (%s, %s)
                    """,
                    [(email_id, warning) for warning in event.normalization_warnings],
                )

            cursor.execute(
                """
                UPDATE communication_email.event_receipt
                SET content_applied = %s,
                    latest_outcome_applied = %s
                WHERE event_id = %s
                """,
                (content_applied, latest_outcome_applied, event.event_id),
            )
    status: Literal["applied", "stale"] = (
        "applied" if content_applied or latest_outcome_applied else "stale"
    )
    return ApplyResult(status, content_applied, latest_outcome_applied)


def erase_account_generation(
    settings: DatabaseSettings, account_generation_id: str
) -> None:
    if not isinstance(account_generation_id, str) or not account_generation_id.strip():
        raise ValueError("An account generation identifier is required.")
    if len(account_generation_id) > 256:
        raise ValueError("Account generation identifier exceeds 256 characters.")
    with settings.connect() as connection:
        connection.execute(
            "SELECT communication_email.erase_account_generation(%s)",
            (account_generation_id,),
        )
