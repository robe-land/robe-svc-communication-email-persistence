from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Protocol

import psycopg
from google.cloud import pubsub_v1

from robe_svc_communication_email_persistence.database import (
    DatabaseSettings,
    ErasedAccountGeneration,
    EventIdentityConflict,
    apply_event,
)
from robe_svc_communication_email_persistence.events import (
    InvalidEvent,
    parse_retrieved_event,
)

LOGGER = logging.getLogger(__name__)


class Delivery(Protocol):
    data: bytes

    def ack(self) -> None: ...

    def nack(self) -> None: ...


@dataclass(frozen=True)
class WorkerSettings:
    project_id: str
    subscription_id: str

    @classmethod
    def from_environment(cls) -> WorkerSettings:
        names = {
            "project_id": "PUBSUB_PROJECT_ID",
            "subscription_id": "EMAIL_RETRIEVED_SUBSCRIPTION_ID",
        }
        values = {field: os.environ.get(name, "").strip() for field, name in names.items()}
        missing = [names[field] for field, value in values.items() if not value]
        if missing:
            raise RuntimeError(f"Missing Pub/Sub settings: {', '.join(missing)}")
        return cls(**values)


def process_delivery(
    delivery: Delivery,
    database: DatabaseSettings,
) -> None:
    try:
        event = parse_retrieved_event(delivery.data)
    except InvalidEvent as error:
        LOGGER.error(
            "Rejected retrieved-email event validation_error=%s",
            type(error).__name__,
        )
        delivery.nack()
        return

    try:
        result = apply_event(database, event)
    except ErasedAccountGeneration:
        LOGGER.warning(
            "Acknowledged retrieved event for erased generation event_id=%s",
            event.event_id,
        )
        delivery.ack()
        return
    except EventIdentityConflict:
        LOGGER.error("Conflicting event identity event_id=%s", event.event_id)
        delivery.nack()
        return
    except psycopg.Error as error:
        LOGGER.error(
            "Transient persistence failure event_id=%s error_type=%s",
            event.event_id,
            type(error).__name__,
        )
        delivery.nack()
        return

    LOGGER.info(
        "Processed retrieved-email event event_id=%s outcome=%s",
        event.event_id,
        result.status,
    )
    delivery.ack()


def run() -> None:
    database = DatabaseSettings.from_environment()
    worker = WorkerSettings.from_environment()
    subscriber = pubsub_v1.SubscriberClient()
    subscription = subscriber.subscription_path(
        worker.project_id, worker.subscription_id
    )
    future = subscriber.subscribe(
        subscription,
        callback=lambda delivery: process_delivery(delivery, database),
        flow_control=pubsub_v1.types.FlowControl(max_messages=20),
    )
    LOGGER.info("Listening for retrieved-email events subscription=%s", worker.subscription_id)
    try:
        future.result()
    except KeyboardInterrupt:
        future.cancel()


if __name__ == "__main__":
    run()
