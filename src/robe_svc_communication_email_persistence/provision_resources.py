from __future__ import annotations

from google.api_core.exceptions import AlreadyExists, NotFound
from google.cloud import pubsub_v1

from robe_svc_communication_email_persistence.worker import WorkerSettings

EVENT_TOPIC_ID = "communication-email-retrieved-v2"
DEAD_LETTER_TOPIC_ID = "communication-email-persistence-dead-letter"
DEAD_LETTER_SUBSCRIPTION_ID = "communication-email-persistence-dead-letters"
MAX_DELIVERY_ATTEMPTS = 5


def provision() -> None:
    settings = WorkerSettings.from_environment()
    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()
    event_topic = publisher.topic_path(settings.project_id, EVENT_TOPIC_ID)
    dead_letter_topic = publisher.topic_path(settings.project_id, DEAD_LETTER_TOPIC_ID)

    for topic in (event_topic, dead_letter_topic):
        try:
            publisher.create_topic(request={"name": topic})
        except AlreadyExists:
            pass

    subscription = subscriber.subscription_path(
        settings.project_id, settings.subscription_id
    )
    try:
        subscriber.create_subscription(
            request={
                "name": subscription,
                "topic": event_topic,
                "filter": (
                    'attributes.event_type = "communication.email.retrieved" '
                    'AND attributes.contract_version = "2"'
                ),
                "dead_letter_policy": {
                    "dead_letter_topic": dead_letter_topic,
                    "max_delivery_attempts": MAX_DELIVERY_ATTEMPTS,
                },
            }
        )
    except AlreadyExists:
        existing = subscriber.get_subscription(request={"subscription": subscription})
        if (
            existing.topic != event_topic
            or existing.filter
            != (
                'attributes.event_type = "communication.email.retrieved" '
                'AND attributes.contract_version = "2"'
            )
            or existing.dead_letter_policy.dead_letter_topic != dead_letter_topic
            or existing.dead_letter_policy.max_delivery_attempts
            != MAX_DELIVERY_ATTEMPTS
        ):
            raise RuntimeError("Existing email persistence subscription has incompatible settings.")

    dead_letter_subscription = subscriber.subscription_path(
        settings.project_id, DEAD_LETTER_SUBSCRIPTION_ID
    )
    try:
        subscriber.create_subscription(
            request={"name": dead_letter_subscription, "topic": dead_letter_topic}
        )
    except AlreadyExists:
        existing = subscriber.get_subscription(
            request={"subscription": dead_letter_subscription}
        )
        if existing.topic != dead_letter_topic:
            raise RuntimeError("Existing email dead-letter subscription has an unexpected topic.")

    try:
        publisher.get_topic(request={"topic": event_topic})
    except NotFound as error:
        raise RuntimeError("Pub/Sub emulator did not retain the email event topic.") from error


if __name__ == "__main__":
    provision()
