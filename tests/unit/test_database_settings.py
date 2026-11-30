from __future__ import annotations

from robe_svc_communication_email_persistence.database import DatabaseSettings


def test_database_settings_repr_does_not_expose_password() -> None:
    settings = DatabaseSettings(
        host="localhost",
        port=5432,
        dbname="test",
        user="email_worker",
        password="private-test-password",
    )

    assert "private-test-password" not in repr(settings)
