"""The Google extras' real libraries, offline: the adapters build their clients, never use them.

Each test is skipped when its extra is not installed. Anonymous credentials stand in for
Application Default Credentials, so no token is fetched and no request is sent: the clients are
constructed, inspected and closed.
"""

from __future__ import annotations

import importlib
import inspect
from types import SimpleNamespace
from typing import Any

import pytest

from data_platform_connectors.google import auth, bigquery, firestore, pubsub, storage
from data_platform_connectors.google.auth import CredentialKind
from data_platform_connectors.google.errors import GcpPolicyError
from data_platform_connectors.google.settings import (
    BigQuerySettings,
    FirestoreSettings,
    GcpProject,
)

PROJECT = GcpProject("example-project-1", "123456789012", "adc", False)
SETTINGS = BigQuerySettings(PROJECT, "example_dataset", "US", "sandbox", 10_485_760)
FIRESTORE_SETTINGS = FirestoreSettings(PROJECT, "(default)", "nam5")
CREDENTIAL_CLASSES = {
    "google.oauth2.credentials": CredentialKind.USER,
    "google.auth.identity_pool": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.aws": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.pluggable": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.external_account": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.impersonated_credentials": CredentialKind.IMPERSONATED,
    "google.auth.compute_engine.credentials": CredentialKind.METADATA_SERVER,
    "google.oauth2.service_account": CredentialKind.SERVICE_ACCOUNT_KEY,
}
"""The google-auth modules whose ``Credentials`` class the credential policy recognises."""


def _anonymous() -> auth.AdcCredentials:
    module = pytest.importorskip("google.auth.credentials")
    return auth.AdcCredentials(module.AnonymousCredentials(), CredentialKind.USER, None)


@pytest.mark.parametrize(("module", "kind"), CREDENTIAL_CLASSES.items())
def test_the_credential_policy_recognises_google_auth_s_own_classes(
    module: str, kind: CredentialKind
) -> None:
    """Classification is by class name, so it must name the classes google-auth really has."""
    pytest.importorskip("google.auth")
    cls = importlib.import_module(module).Credentials
    assert (cls.__module__, cls.__qualname__) == (module, "Credentials")
    if inspect.isabstract(cls):  # external_account: a concrete subclass of the same name
        stubs = {name: lambda *_: None for name in cls.__abstractmethods__}
        names = {"__module__": module, "__qualname__": "Credentials"}
        cls = type("Credentials", (cls,), {**stubs, **names})
    assert auth.classify(object.__new__(cls)) is kind


def test_a_user_credential_from_the_loader_gets_the_configured_quota_project() -> None:
    credentials = pytest.importorskip("google.oauth2.credentials")

    def load(*, scopes: list[str], quota_project_id: str) -> tuple[Any, None]:
        found = credentials.Credentials(token=None, scopes=scopes)
        return found.with_quota_project(quota_project_id), None

    adc = auth.load_credentials(PROJECT, loader=load)
    assert adc.kind is CredentialKind.USER
    assert adc.describe() == {
        "credential_kind": "user",
        "principal": None,
        "quota_project": "example-project-1",
    }
    assert adc.credentials.scopes == list(auth.SCOPES)


def test_the_request_and_session_come_from_google_auth() -> None:
    transport = pytest.importorskip("google.auth.transport.requests")
    assert isinstance(auth.default_request(), transport.Request)
    assert callable(auth.session_transport(_anonymous(), timeout=5.0))


def test_the_bigquery_extra_builds_a_client_pinned_to_the_settings() -> None:
    pytest.importorskip("google.cloud.bigquery")
    client = bigquery.default_client(SETTINGS, _anonymous())
    try:
        assert (client.project, client.location) == ("example-project-1", "US")
    finally:
        client.close()


def test_the_bigquery_extra_accepts_the_adapter_s_job_configuration() -> None:
    module = pytest.importorskip("google.cloud.bigquery")
    configs: list[Any] = []

    def query(sql: str, job_config: Any, location: str | None = None) -> Any:
        configs.append(job_config)
        return SimpleNamespace(statement_type="SELECT", total_bytes_processed=0, location=location)

    client = SimpleNamespace(query=query)
    adapter = bigquery.BigQueryAdapter(SETTINGS, client_factory=lambda *_: client)
    plan = adapter.dry_run("SELECT @n", {"n": 7})
    assert adapter.module is module and plan.location == "US"
    (config,) = configs
    assert isinstance(config, module.QueryJobConfig)
    assert (config.dry_run, config.use_query_cache, config.maximum_bytes_billed) == (
        True,
        False,
        10_485_760,
    )
    assert config.labels == {"dpl": "data-platform-lab", "dpl-operation": "dry-run"}
    assert [(item.name, item.type_, item.value) for item in config.query_parameters] == [
        ("n", "INT64", 7)
    ]


def test_the_gcs_extra_builds_a_client_and_names_objects_locally() -> None:
    pytest.importorskip("google.cloud.storage")
    client = storage.default_client(PROJECT, _anonymous())
    try:
        assert client.project == "example-project-1"
        store = storage.GcsBlobStore(client, "example-bucket", key_prefix="raw")
        assert (store.bucket, store.key_prefix) == ("example-bucket", "raw")
        blob = client.bucket("example-bucket").blob("raw/a/one.json")
        assert (blob.bucket.name, blob.name) == ("example-bucket", "raw/a/one.json")
    finally:
        client.close()


def test_the_pubsub_extra_builds_both_clients_and_the_broker_closes_them() -> None:
    pytest.importorskip("google.cloud.pubsub_v1")
    publisher, subscriber = pubsub.default_clients(_anonymous())
    assert publisher.topic_path("example-project-1", "events") == (
        "projects/example-project-1/topics/events"
    )
    assert subscriber.subscription_path("example-project-1", "events.ingest") == (
        "projects/example-project-1/subscriptions/events.ingest"
    )
    broker = pubsub.PubSubEventBroker("example-project-1", publisher, subscriber)
    broker.close()
    with pytest.raises(GcpPolicyError, match="closed"):
        broker.publish("events", b"x")


def test_the_firestore_extra_builds_a_client_pinned_to_the_database() -> None:
    pytest.importorskip("google.cloud.firestore")
    client = firestore.default_client(FIRESTORE_SETTINGS, _anonymous())
    try:
        assert client.project == "example-project-1"
        assert client._database_string == "projects/example-project-1/databases/(default)"
    finally:
        client.close()


def test_the_firestore_extra_has_what_the_adapter_uses() -> None:
    """Filters, ordering, document references and the transaction decorator, built offline."""
    module = pytest.importorskip("google.cloud.firestore")
    client = firestore.default_client(FIRESTORE_SETTINGS, _anonymous())
    adapter = firestore.FirestoreAdapter(FIRESTORE_SETTINGS, client_factory=lambda *_: client)
    try:
        assert adapter.module is module and adapter.client is client
        filters: list[tuple[str, str, object]] = [("n", ">=", 1), ("tags", "in", ["a"])]
        query = adapter._filtered("c", filters)
        query = query.order_by("n", direction=module.Query.DESCENDING).limit(2)
        assert isinstance(query, module.Query)
        identifier = firestore.document_id('["PRT",2020]')
        reference = client.collection(firestore.CONTRACTS).document(identifier)
        assert reference.path == f"dpl_contracts/{identifier}"
        assert callable(module.transactional) and callable(client.transaction)
    finally:
        adapter.close()


def test_the_library_refuses_the_hyphenated_array_operators() -> None:
    """Kept from the lab: ``OPERATORS`` spells two array operators with hyphens, and
    google-cloud-firestore spells them ``array_contains`` and ``array_contains_any``, so a filter
    with either fails in the library with its ``ValueError``; the other eight are accepted."""
    module = pytest.importorskip("google.cloud.firestore")
    client = firestore.default_client(FIRESTORE_SETTINGS, _anonymous())
    adapter = firestore.FirestoreAdapter(FIRESTORE_SETTINGS, client_factory=lambda *_: client)
    refused = {"array-contains", "array-contains-any"}
    try:
        for operator in sorted(firestore.OPERATORS):
            value: object = ["a"] if operator in {"in", "not-in", "array-contains-any"} else 1
            filters: list[tuple[str, str, object]] = [("n", operator, value)]
            if operator in refused:
                with pytest.raises(ValueError, match=r"Operator string .* is invalid"):
                    adapter._filtered("c", filters)
            else:
                assert isinstance(adapter._filtered("c", filters), module.Query)
    finally:
        adapter.close()
