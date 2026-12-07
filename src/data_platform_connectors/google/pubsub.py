"""Pub/Sub implementation of the platform ``EventBroker`` boundary (inactive provider).

The ``pubsub`` provider is registered as inactive: Pub/Sub requires billing, which stays
disabled, so ``PUBSUB_TOPIC`` is empty and :func:`open_broker` refuses. Kafka remains the
event broker. The adapter exists so activation is a configuration change rather than new
code; until then it is exercised only against fakes and never contacts Google. It never
creates topics or subscriptions: both are provisioned by the owner.

Pub/Sub is not Kafka. The differences this adapter makes explicit:

* **Consumer groups are subscriptions.** ``consume_one(topic, group_id)`` pulls from the
  subscription ``<topic>.<group_id>``, which must already exist. Each subscription
  receives every message, like a Kafka consumer group.
* **No partitions or offsets.** ``BrokerMessage.partition`` is always 0. ``offset`` is the
  numeric Pub/Sub message ID, which a redelivery keeps, so it identifies duplicates but
  does not order messages.
* **Keys.** A message key travels as the ``dpl_key`` attribute (base64url), so any bytes
  round-trip. Ordering keys are not used: without them Pub/Sub delivers in no particular
  order.
* **Delivery.** At least once. A message that is not acknowledged before its
  subscription's ack deadline is delivered again, as an uncommitted Kafka offset is.

The clients come from ``google-cloud-pubsub`` (``poetry install --extras pubsub``),
imported on first use, with ADC credentials.
"""

from __future__ import annotations

import base64
import re
from collections.abc import Callable
from importlib import import_module
from typing import Any

from data_platform_core.broker.store import BrokerMessage

from data_platform_connectors.google.auth import AdcCredentials
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, guard
from data_platform_connectors.google.settings import GcpProject, InactiveServices

KEY_ATTRIBUTE = "dpl_key"
MAX_MESSAGE_BYTES = 10_000_000  # Pub/Sub's limit on a message's data, in bytes.
# Topic and subscription IDs: a letter, then 2 to 254 of these characters; never "goog...".
_RESOURCE_ID = re.compile(r"[A-Za-z][A-Za-z0-9._~+%-]{2,254}")

ClientsFactory = Callable[[AdcCredentials], tuple[Any, Any]]


def default_clients(adc: AdcCredentials) -> tuple[Any, Any]:
    try:
        module: Any = import_module("google.cloud.pubsub_v1")
    except ImportError:
        raise GcpError(
            "open pubsub", "google-cloud-pubsub is not installed (poetry install --extras pubsub)"
        ) from None
    return (
        module.PublisherClient(credentials=adc.credentials),
        module.SubscriberClient(credentials=adc.credentials),
    )


def _resource_id(value: str, what: str) -> str:
    if not isinstance(value, str) or not _RESOURCE_ID.fullmatch(value):
        raise ValueError(f"invalid Pub/Sub {what} ID")
    if value.lower().startswith("goog"):
        raise ValueError(f"Pub/Sub {what} IDs must not start with 'goog'")
    return value


class PubSubEventBroker:
    """An :class:`~data_platform_core.broker.store.EventBroker` over existing Pub/Sub resources."""

    def __init__(
        self, project_id: str, publisher: Any, subscriber: Any, *, timeout_seconds: float = 30.0
    ) -> None:
        self._project = project_id
        self._publisher = publisher
        self._subscriber = subscriber
        self._timeout = timeout_seconds
        # Pulled, not yet acknowledged: (topic, offset) -> (subscription path, ack ID).
        self._pending: dict[tuple[str, int], tuple[str, str]] = {}
        self._closed = False

    def _topic_path(self, topic: str) -> str:
        return f"projects/{self._project}/topics/{_resource_id(topic, 'topic')}"

    def _subscription_path(self, topic: str, group_id: str) -> str:
        subscription = _resource_id(f"{_resource_id(topic, 'topic')}.{group_id}", "subscription")
        return f"projects/{self._project}/subscriptions/{subscription}"

    def _open(self) -> None:
        if self._closed:
            raise GcpPolicyError("the Pub/Sub broker is closed")

    def publish(self, topic: str, value: bytes, key: bytes | None = None) -> None:
        """Publish one message and wait for the server's message ID."""
        self._open()
        if not isinstance(value, bytes) or (key is not None and not isinstance(key, bytes)):
            raise TypeError("value and key must be bytes")
        if len(value) > MAX_MESSAGE_BYTES:
            raise GcpPolicyError("the message exceeds Pub/Sub's 10 MB data limit")
        path = self._topic_path(topic)
        attributes = {}
        if key is not None:
            attributes[KEY_ATTRIBUTE] = base64.urlsafe_b64encode(key).decode("ascii")
        with guard("pubsub publish"):
            self._publisher.publish(path, value, **attributes).result(timeout=self._timeout)

    def consume_one(
        self, topic: str, group_id: str, timeout_seconds: float = 10.0
    ) -> BrokerMessage | None:
        """Pull at most one message from ``<topic>.<group_id>``; ``None`` when none arrives."""
        self._open()
        path = self._subscription_path(topic, group_id)
        with guard("pubsub pull"):
            response = self._subscriber.pull(
                request={"subscription": path, "max_messages": 1}, timeout=timeout_seconds
            )
        received = list(getattr(response, "received_messages", None) or [])
        if not received:
            return None
        item = received[0]
        message = item.message
        message_id = str(message.message_id)
        if not message_id.isdigit():
            raise GcpError("pubsub pull", "the message ID is not numeric")
        encoded = dict(message.attributes or {}).get(KEY_ATTRIBUTE)
        try:
            key = None if encoded is None else base64.urlsafe_b64decode(encoded)
        except ValueError:
            raise GcpError("pubsub pull", "the message key attribute is malformed") from None
        offset = int(message_id)
        self._pending[(topic, offset)] = (path, str(item.ack_id))
        return BrokerMessage(topic, 0, offset, key, bytes(message.data))

    def acknowledge(self, message: BrokerMessage) -> None:
        """Acknowledge a message this broker pulled, after durable processing."""
        self._open()
        pending = self._pending.pop((message.topic, message.offset), None)
        if pending is None:
            raise GcpPolicyError(
                "the message was not pulled by this broker or is already acknowledged"
            )
        subscription, ack_id = pending
        with guard("pubsub acknowledge"):
            self._subscriber.acknowledge(
                request={"subscription": subscription, "ack_ids": [ack_id]}
            )

    def close(self) -> None:
        """Stop the publisher (flushing queued messages) and close the subscriber."""
        if self._closed:
            return
        self._closed = True
        self._pending.clear()
        with guard("pubsub close"):
            self._publisher.stop()
            self._subscriber.close()


def open_broker(
    project: GcpProject,
    inactive: InactiveServices,
    adc: AdcCredentials,
    *,
    clients_factory: ClientsFactory = default_clients,
) -> PubSubEventBroker:
    """Open Pub/Sub clients; refuses while the provider is inactive (no topic)."""
    if not inactive.pubsub_topic:
        raise GcpPolicyError(
            "Pub/Sub is inactive: PUBSUB_TOPIC is empty. Pub/Sub requires billing, which is an "
            "owner decision (docs/google-cloud.md); Kafka remains the event broker."
        )
    publisher, subscriber = clients_factory(adc)
    return PubSubEventBroker(project.project_id, publisher, subscriber)
