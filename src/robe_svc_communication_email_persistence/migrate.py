from __future__ import annotations

import os
from hashlib import sha256
from importlib.resources import files

import psycopg
from psycopg import sql

from robe_svc_communication_email_persistence.database import DatabaseSettings

MIGRATION_VERSION = 1
MIGRATION_LOCK = 673845219


def _required_password(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} is required.")
    return value


def migrate() -> None:
    settings = DatabaseSettings.from_environment("DATABASE_MIGRATION_")
    app_password = _required_password("DATABASE_APP_PASSWORD")
    erasure_password = _required_password("DATABASE_ERASURE_PASSWORD")
    migration = (
        files("robe_svc_communication_email_persistence")
        .joinpath("migrations/001_initial.sql")
        .read_bytes()
    )
    checksum = sha256(migration).hexdigest()

    with settings.connect() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK,))
        schema = connection.execute(
            "SELECT to_regnamespace('communication_email')"
        ).fetchone()
        if schema is None:
            raise RuntimeError("Could not check the email persistence schema.")

        if schema[0] is None:
            existing_roles = connection.execute(
                """
                SELECT rolname FROM pg_roles
                WHERE rolname IN (
                    'email_persistence_owner',
                    'email_persistence_app',
                    'email_persistence_erasure'
                )
                """
            ).fetchall()
            if existing_roles:
                raise RuntimeError("Email persistence roles already exist without their schema.")
            connection.execute("CREATE ROLE email_persistence_owner NOLOGIN")
            connection.execute(
                sql.SQL("CREATE ROLE email_persistence_app LOGIN PASSWORD {}").format(
                    sql.Literal(app_password)
                )
            )
            connection.execute(
                sql.SQL(
                    "CREATE ROLE email_persistence_erasure LOGIN PASSWORD {}"
                ).format(sql.Literal(erasure_password))
            )
            connection.execute(
                "CREATE SCHEMA communication_email AUTHORIZATION email_persistence_owner"
            )
            connection.execute("SET LOCAL ROLE email_persistence_owner")
            connection.execute(
                """
                CREATE TABLE communication_email.schema_migrations (
                    version INTEGER PRIMARY KEY,
                    checksum TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(migration.decode("utf-8"))
            connection.execute(
                """
                INSERT INTO communication_email.schema_migrations (version, checksum)
                VALUES (%s, %s)
                """,
                (MIGRATION_VERSION, checksum),
            )
        else:
            metadata = connection.execute(
                """
                SELECT pg_get_userbyid(nspowner),
                       to_regclass('communication_email.schema_migrations')
                FROM pg_namespace WHERE nspname = 'communication_email'
                """
            ).fetchone()
            if (
                metadata is None
                or metadata[0] != "email_persistence_owner"
                or metadata[1] is None
            ):
                raise RuntimeError("Existing email schema is not managed by this migration.")
            versions = connection.execute(
                """
                SELECT version, checksum
                FROM communication_email.schema_migrations
                """
            ).fetchall()
            if versions != [(MIGRATION_VERSION, checksum)]:
                raise RuntimeError("Email persistence migration version or checksum does not match.")

    for role, password in (
        ("email_persistence_app", app_password),
        ("email_persistence_erasure", erasure_password),
    ):
        with psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.dbname,
            user=role,
            password=password,
            connect_timeout=5,
        ) as connection:
            if role == "email_persistence_app":
                connection.execute(
                    "SELECT email_id FROM communication_email.email LIMIT 0"
                )
            else:
                connection.execute(
                    "SELECT communication_email.erase_account_generation(%s)",
                    ("migration-role-permission-check",),
                )
                connection.rollback()


if __name__ == "__main__":
    migrate()
