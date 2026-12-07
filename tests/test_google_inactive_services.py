"""Cloud Storage and Pub/Sub adapters for inactive providers, against fakes only."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_core.broker.store import BrokerMessage, EventBroker
from dataexcept import StorageError
from gcp_fakes import ENVIRON, PROJECT, federated_credentials, loader_for, named_error

from data_platform_connectors.google import pubsub, storage
from data_platform_connectors.google.auth import load_credentials
from data_platform_connectors.google.errors import GcpError, GcpPolicyError
from data_platform_connectors.google.settings import resolve_inactive, resolve_project
from data_platform_connectors.object_storage.local import (
    BlobStore,
    StorageKeyError,
    StoredObject,
)

SECRET = "internal detail that must never surface"


def _adc() -> Any:
    project = resolve_project(environ={**ENVIRON, "GCP_AUTH_MODE": "workload-identity"})
    return load_credentials(project, loader=loader_for(federated_credentials()))


# Cloud Storage ---------------------------------------------------------------------------


@dataclass
class FakeStorage:
    objects: dict[str, bytes] = field(default_factory=dict)
    error: Exception | None = None
    buckets: list[str] = field(default_factory=list)

    def _check(self) -> None:
        if self.error is not None:
            raise self.error

    def bucket(self, name: str) -> Any:
        self.buckets.append(name)
        fake = self

        class Blob:
            def __init__(self, blob_name: str) -> None:
                self.name = blob_name

            def upload_from_string(self, data: bytes, content_type: str) -> None:
                fake._check()
                assert content_type == storage.CONTENT_TYPE
                fake.objects[self.name] = data

            def download_as_bytes(self) -> bytes:
                fake._check()
                if self.name not in fake.objects:
                    raise named_error("NotFound", SECRET, code=404)
                return fake.objects[self.name]

            def exists(self) -> bool:
                fake._check()
                return self.name in fake.objects

        return SimpleNamespace(blob=Blob)

    def list_blobs(self, bucket: str, prefix: str) -> Any:
        self._check()
        for name in sorted(self.objects, reverse=True):  # The adapter sorts.
            if name.startswith(prefix):
                yield SimpleNamespace(name=name, size=len(self.objects[name]))
        yield SimpleNamespace(name=f"{prefix}folder/", size=0)  # A folder placeholder.


def test_the_gcs_store_is_a_blob_store_with_a_key_namespace() -> None:
    fake = FakeStorage(objects={"elsewhere/x.bin": b"other"})
    store = storage.GcsBlobStore(fake, "dpl-bucket", key_prefix="raw/")
    assert isinstance(store, BlobStore)
    assert store.put_bytes("b/two.json", b"22") == StoredObject("b/two.json", 2)
    store.put_bytes("a/one.json", b"1")
    assert fake.objects["raw/a/one.json"] == b"1"
    assert store.get_bytes("a/one.json") == b"1"
    assert store.exists("a/one.json") and not store.exists("a/missing.json")
    assert store.list_objects() == [StoredObject("a/one.json", 1), StoredObject("b/two.json", 2)]
    assert store.list_objects("b") == [StoredObject("b/two.json", 2)]
    store.put_bytes("a/one.json", b"replaced")  # Same semantics as S3: replace.
    assert store.get_bytes("a/one.json") == b"replaced"


def test_gcs_keys_cannot_escape_the_namespace() -> None:
    store = storage.GcsBlobStore(FakeStorage(), "dpl-bucket", key_prefix="raw")
    for key in ("../x", "a/../../x", "/abs", ""):
        with pytest.raises(StorageKeyError):
            store.put_bytes(key, b"x")


def test_gcs_failures_are_sanitised_and_missing_objects_are_file_not_found() -> None:
    fake = FakeStorage()
    store = storage.GcsBlobStore(fake, "dpl-bucket")
    with pytest.raises(FileNotFoundError):
        store.get_bytes("missing.bin")
    fake.error = named_error("Forbidden", SECRET, code=403)
    for call in (
        lambda: store.put_bytes("k", b"x"),
        lambda: store.get_bytes("k"),
        lambda: store.exists("k"),
        lambda: store.list_objects(),
    ):
        with pytest.raises(StorageError) as caught:
            call()
        assert SECRET not in str(caught.value)
        assert (caught.value.location or "").startswith("gs://dpl-bucket")


def test_cloud_storage_refuses_while_inactive() -> None:
    project = resolve_project(environ=ENVIRON)
    inactive = resolve_inactive(environ={"GCS_BUCKET": ""})
    with pytest.raises(GcpPolicyError, match="GCS_BUCKET is empty"):
        storage.open_store(project, inactive, _adc(), client_factory=lambda *_: FakeStorage())
    fake = FakeStorage()
    store = storage.open_store(
        project,
        resolve_inactive(environ={"GCS_BUCKET": "dpl-bucket"}),
        _adc(),
        client_factory=lambda *_: fake,
    )
    assert store.bucket == "dpl-bucket" and fake.buckets == ["dpl-bucket"]


# Pub/Sub ---------------------------------------------------------------------------------


@dataclass
class FakePublisher:
    published: list[tuple[str, bytes, dict[str, str]]] = field(default_factory=list)
    timeouts: list[float | None] = field(default_factory=list)
    error: Exception | None = None
    stopped: bool = False

    def publish(self, topic: str, data: bytes, **attributes: str) -> Any:
        if self.error is not None:
            raise self.error
        self.published.append((topic, data, attributes))

        def result(timeout: float | None = None) -> str:
            self.timeouts.append(timeout)
            return str(len(self.published))

        return SimpleNamespace(result=result)

    def stop(self) -> None:
        self.stopped = True


@dataclass
class FakeSubscriber:
    queues: dict[str, list[Any]] = field(default_factory=dict)
    acknowledged: list[tuple[str, list[str]]] = field(default_factory=list)
    closed: bool = False

    def deliver(self, subscription: str, message_id: str, data: bytes, **attributes: str) -> None:
        message = SimpleNamespace(message_id=message_id, data=data, attributes=attributes)
        self.queues.setdefault(subscription, []).append(
            SimpleNamespace(ack_id=f"ack-{message_id}", message=message)
        )

    def pull(self, request: dict[str, Any], timeout: float) -> Any:
        assert request["max_messages"] == 1
        queue = self.queues.get(request["subscription"], [])
        return SimpleNamespace(received_messages=queue[:1])

    def acknowledge(self, request: dict[str, Any]) -> None:
        self.acknowledged.append((request["subscription"], request["ack_ids"]))

    def close(self) -> None:
        self.closed = True


SUBSCRIPTION = f"projects/{PROJECT}/subscriptions/dpl-events.ingest"


def _broker() -> tuple[pubsub.PubSubEventBroker, FakePublisher, FakeSubscriber]:
    publisher, subscriber = FakePublisher(), FakeSubscriber()
    return pubsub.PubSubEventBroker(PROJECT, publisher, subscriber), publisher, subscriber


def test_pubsub_publishes_with_the_key_as_an_attribute_and_waits() -> None:
    broker, publisher, _ = _broker()
    assert isinstance(broker, EventBroker)
    broker.publish("dpl-events", b"payload", key=b"\xff\x00key")
    broker.publish("dpl-events", b"no key")
    topic = f"projects/{PROJECT}/topics/dpl-events"
    encoded = base64.urlsafe_b64encode(b"\xff\x00key").decode()
    assert publisher.published == [
        (topic, b"payload", {pubsub.KEY_ATTRIBUTE: encoded}),
        (topic, b"no key", {}),
    ]
    assert publisher.timeouts == [30.0, 30.0]


def test_pubsub_groups_are_existing_subscriptions_and_acks_are_explicit() -> None:
    broker, _, subscriber = _broker()
    assert broker.consume_one("dpl-events", "ingest") is None
    key = base64.urlsafe_b64encode(b"\xff\x00key").decode()
    subscriber.deliver(SUBSCRIPTION, "4242", b"payload", **{pubsub.KEY_ATTRIBUTE: key})
    message = broker.consume_one("dpl-events", "ingest")
    assert message == BrokerMessage("dpl-events", 0, 4242, b"\xff\x00key", b"payload")
    broker.acknowledge(message)
    assert subscriber.acknowledged == [(SUBSCRIPTION, ["ack-4242"])]
    with pytest.raises(GcpPolicyError, match="already acknowledged"):
        broker.acknowledge(message)
    with pytest.raises(GcpPolicyError, match="not pulled by this broker"):
        broker.acknowledge(BrokerMessage("dpl-events", 0, 7, None, b""))


def test_pubsub_refuses_reserved_or_malformed_ids_and_oversized_messages() -> None:
    broker, publisher, _ = _broker()
    for topic in ("goog-events", "1events", "ab", "has space"):
        with pytest.raises(ValueError, match="Pub/Sub topic"):
            broker.publish(topic, b"x")
    with pytest.raises(GcpPolicyError, match="10 MB"):
        broker.publish("dpl-events", b"x" * (pubsub.MAX_MESSAGE_BYTES + 1))
    assert publisher.published == []


def test_pubsub_failures_are_sanitised_and_a_closed_broker_refuses() -> None:
    broker, publisher, subscriber = _broker()
    publisher.error = named_error("PermissionDenied", SECRET, code=403)
    with pytest.raises(GcpError) as caught:
        broker.publish("dpl-events", b"x")
    assert SECRET not in str(caught.value) and caught.value.status == 403
    broker.close()
    assert publisher.stopped and subscriber.closed
    with pytest.raises(GcpPolicyError, match="closed"):
        broker.consume_one("dpl-events", "ingest")
    broker.close()  # Idempotent.


def test_pubsub_refuses_while_inactive() -> None:
    project = resolve_project(environ=ENVIRON)
    with pytest.raises(GcpPolicyError, match="PUBSUB_TOPIC is empty"):
        pubsub.open_broker(
            project,
            resolve_inactive(environ={"PUBSUB_TOPIC": ""}),
            _adc(),
            clients_factory=lambda _: (FakePublisher(), FakeSubscriber()),
        )


# Activation stays an owner decision -------------------------------------------------------


def test_missing_libraries_are_reported_without_importing_at_module_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(name: str) -> Any:
        raise ImportError(name)

    monkeypatch.setattr(storage, "import_module", refuse)
    monkeypatch.setattr(pubsub, "import_module", refuse)
    project = resolve_project(environ=ENVIRON)
    with pytest.raises(GcpError, match="--extras gcs"):
        storage.default_client(project, _adc())
    with pytest.raises(GcpError, match="--extras pubsub"):
        pubsub.default_clients(_adc())
