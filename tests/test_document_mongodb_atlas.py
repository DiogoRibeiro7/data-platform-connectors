"""MongoDB Atlas adapter, capability probes, quota figures and Administration API helpers,
against an in-memory fake driver.

No test connects to a real server: the store receives a fake ``pymongo``-shaped driver. The
fake enforces ``$jsonSchema`` validators and raises driver errors whose messages contain
secrets, so sanitisation is exercised too. Capability reports and quota assessments read the
provider registry, which the tests fill with ``install_providers`` and restore afterwards.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote_plus

import pytest
from data_platform_core.config.environment import default_root
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Action, Basis, Capability, Evidence

from data_platform_connectors import vector
from data_platform_connectors.document.mongodb import capabilities
from data_platform_connectors.document.mongodb import quota as mongodb_quota
from data_platform_connectors.document.mongodb.atlas import (
    AtlasApiError,
    parse_cluster,
    require_free_tier,
    runner_address,
)
from data_platform_connectors.document.mongodb.settings import resolve_mongodb
from data_platform_connectors.document.mongodb.store import (
    MongoDocumentStore,
    MongoStoreError,
    sanitise,
)
from data_platform_connectors.providers import registry as provider_registry
from data_platform_connectors.providers.documented import MONGODB_ATLAS
from data_platform_connectors.providers.registry import provider

HOST = "example-cluster.ab12cd.mongodb.net"
USER = "dpl_user"
PASSWORD = "Secret#Pass/1"
PROJECT = "0123456789abcdef01234567"
CLIENT_SECRET = "mdb_sa_sk_TopSecretValue123"
TOKEN = "atlas-access-token-value"
SECRETS = (PASSWORD, quote_plus(PASSWORD), USER, HOST, CLIENT_SECRET, TOKEN, PROJECT)


# Fake driver ------------------------------------------------------------------------------


class OperationFailure(Exception):
    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


_TYPES: dict[str, Any] = {
    "string": lambda v: isinstance(v, str),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool) and -(2**31) <= v < 2**31,
    "long": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "double": lambda v: isinstance(v, float),
    "bool": lambda v: isinstance(v, bool),
    "date": lambda v: isinstance(v, datetime),
    "null": lambda v: v is None,
    "object": lambda v: isinstance(v, dict),
}


def _valid(schema: Mapping[str, Any], document: Mapping[str, Any]) -> bool:
    if any(name not in document for name in schema.get("required", [])):
        return False
    properties = schema.get("properties", {})
    if schema.get("additionalProperties") is False and set(document) - set(properties):
        return False
    for name, spec in properties.items():
        if name in document:
            kinds = spec["bsonType"]
            kinds = [kinds] if isinstance(kinds, str) else kinds
            if not any(_TYPES[kind](document[name]) for kind in kinds):
                return False
    return True


@dataclass
class Server:
    databases: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    validators: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    uris: list[str] = field(default_factory=list)
    options: list[dict[str, Any]] = field(default_factory=list)
    fail: Exception | None = None
    closed: int = 0
    data_size: int = 0

    def driver(self) -> SimpleNamespace:
        def client(uri: str, **options: Any) -> Client:
            self.uris.append(uri)
            self.options.append(options)
            return Client(self)

        def replace_one(
            filter: dict[str, Any], doc: dict[str, Any], upsert: bool
        ) -> tuple[Any, ...]:
            return ("replace", filter, doc, upsert)

        return SimpleNamespace(MongoClient=client, ReplaceOne=replace_one)


class Cursor:
    def __init__(self, documents: list[dict[str, Any]]) -> None:
        self._documents = documents

    def limit(self, count: int) -> Cursor:
        return Cursor(self._documents[:count])

    def sort(self, key: str, direction: int) -> Cursor:
        return Cursor(sorted(self._documents, key=lambda item: item[key]))

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self._documents)


class Collection:
    def __init__(self, server: Server, database: str, name: str) -> None:
        self.server, self.database, self.name = server, database, name

    @property
    def _docs(self) -> dict[Any, dict[str, Any]]:
        """Documents for writing; creates the collection like MongoDB does on first write."""
        return self.server.databases.setdefault(self.database, {}).setdefault(self.name, {})

    @property
    def _existing(self) -> dict[Any, dict[str, Any]]:
        return self.server.databases.get(self.database, {}).get(self.name, {})

    def _check(self, document: dict[str, Any]) -> None:
        schema = self.server.validators.get((self.database, self.name))
        if schema is not None and not _valid(schema, document):
            raise OperationFailure(f"Document failed validation for {USER}", 121)

    def bulk_write(self, requests: list[tuple[Any, ...]], ordered: bool) -> SimpleNamespace:
        for _, filter, document, _ in requests:
            self._check(document)
            self._docs[filter["_id"]] = dict(document)
        return SimpleNamespace(acknowledged=True)

    def insert_one(self, document: dict[str, Any], session: Any = None) -> SimpleNamespace:
        if document["_id"] in self._docs:
            raise OperationFailure("E11000 duplicate key", 11000)
        self._check(document)
        self._docs[document["_id"]] = dict(document)
        return SimpleNamespace(inserted_id=document["_id"])

    def insert_many(self, documents: list[dict[str, Any]]) -> None:
        for document in documents:
            self.insert_one(document)

    def find(self, filter: dict[str, Any] | None = None, projection: Any = None) -> Cursor:
        return Cursor([dict(item) for item in self._existing.values()])

    def find_one(self, filter: dict[str, Any], projection: Any = None) -> dict[str, Any] | None:
        found = self._existing.get(filter["_id"])
        return None if found is None else dict(found)

    def update_one(self, filter: dict[str, Any], update: dict[str, Any]) -> SimpleNamespace:
        found = self._docs.get(filter["_id"])
        if found is not None:
            found.update(update["$set"])
        return SimpleNamespace(modified_count=int(found is not None))

    def delete_one(self, filter: dict[str, Any]) -> SimpleNamespace:
        return SimpleNamespace(deleted_count=int(self._docs.pop(filter["_id"], None) is not None))

    def count_documents(self, filter: dict[str, Any]) -> int:
        return len(self._existing)

    def index_information(self) -> dict[str, Any]:
        return {"_id_": {"key": [("_id", 1)]}}

    def list_search_indexes(self, name: str | None = None) -> list[dict[str, Any]]:
        return []


class Database:
    def __init__(self, server: Server, name: str) -> None:
        self.server, self.name = server, name

    def _collections(self) -> dict[str, dict[str, Any]]:
        return self.server.databases.setdefault(self.name, {})

    def list_collection_names(self, filter: Any = None) -> list[str]:
        return list(self._collections())

    def list_collections(self, filter: dict[str, Any]) -> list[dict[str, Any]]:
        name = filter["name"]
        if name not in self._collections():
            return []
        schema = self.server.validators.get((self.name, name))
        options = {} if schema is None else {"validator": {"$jsonSchema": schema}}
        return [{"name": name, "type": "collection", "options": options}]

    def create_collection(self, name: str, validator: Any = None, **options: Any) -> None:
        if name in self._collections():
            raise OperationFailure("Collection already exists", 48)
        self._collections()[name] = {}
        if validator is not None:
            assert options.get("validationAction", "error") == "error"
            self.server.validators[(self.name, name)] = validator["$jsonSchema"]

    def drop_collection(self, name: str) -> None:
        self._collections().pop(name, None)
        self.server.validators.pop((self.name, name), None)

    def command(self, name: str, *args: Any) -> dict[str, Any]:
        if name == "collStats":
            return {"count": len(self._collections()[args[0]]), "size": 10, "storageSize": 4096}
        documents = sum(len(item) for item in self._collections().values())
        return {
            "dataSize": self.server.data_size + 100 * documents,
            "indexSize": 4096,
            "storageSize": 8192,
            "collections": len(self._collections()),
        }

    def __getitem__(self, name: str) -> Collection:
        return Collection(self.server, self.name, name)


class Admin:
    def __init__(self, server: Server) -> None:
        self.server = server

    def command(self, name: str) -> Any:
        if self.server.fail is not None:
            raise self.server.fail
        return {
            "ping": {"ok": 1},
            "buildInfo": {"version": "8.0.4"},
            "hello": {"setName": "atlas-x", "maxWireVersion": 25},
            "connectionStatus": {
                "authInfo": {
                    "authenticatedUsers": [{"user": USER, "db": "admin"}],
                    "authenticatedUserRoles": [{"role": "readWriteAnyDatabase", "db": "admin"}],
                }
            },
        }[name]


class Client:
    def __init__(self, server: Server) -> None:
        self.server = server
        self.admin = Admin(server)

    def __getitem__(self, name: str) -> Database:
        return Database(self.server, name)

    def list_database_names(self) -> list[str]:
        return [*self.server.databases, "admin", "local"]

    def close(self) -> None:
        self.server.closed += 1


# Helpers -----------------------------------------------------------------------------------


def _env(tmp_path: Path, *, atlas_api: bool = True, **extra: str) -> dict[str, str]:
    values = {
        "MONGODB_CLUSTER": "example-cluster",
        "MONGODB_HOST": HOST,
        "MONGODB_DATABASE": "example_db",
        "MONGODB_USERNAME": USER,
        "MONGODB_PASSWORD": PASSWORD,
        **(
            {
                "MONGODB_ATLAS_PROJECT_ID": PROJECT,
                "MONGODB_ATLAS_CLIENT_ID": "mdb_sa_id_client0001",
                "MONGODB_ATLAS_CLIENT_SECRET": CLIENT_SECRET,
            }
            if atlas_api
            else {}
        ),
        **extra,
    }
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.mongodb").write_text(
        "".join(f"{key}={value}\n" for key, value in values.items()), encoding="utf-8"
    )
    return {"DPL_ENV_DIR": str(tmp_path)}


def _store(tmp_path: Path, server: Server) -> MongoDocumentStore:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    return MongoDocumentStore(settings, driver=server.driver())


DEPLOYED = replace(
    MONGODB_ATLAS,
    capabilities={
        capability: Evidence.VERIFIED if evidence is Evidence.DOCUMENTED else evidence
        for capability, evidence in MONGODB_ATLAS.capabilities.items()
    },
)
"""A deployment's provider built from the documented profile; its probes verified everything."""


def _register(monkeypatch: pytest.MonkeyPatch, *providers: Any) -> None:
    """The registry holds ``providers`` only, as a deployment registers them; restored after."""
    monkeypatch.setattr(provider_registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(provider_registry, "_registered", {})
    provider_registry.install_providers({item.provider_id: item for item in providers})


@pytest.fixture
def deployed(monkeypatch: pytest.MonkeyPatch) -> None:
    _register(monkeypatch, DEPLOYED)


@pytest.fixture
def documented_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    _register(monkeypatch, MONGODB_ATLAS)


# Store -------------------------------------------------------------------------------------


def test_store_builds_the_client_from_runtime_settings(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    server = Server()
    with MongoDocumentStore(settings, driver=server.driver()) as store:
        store.ping()
        assert store.roles() == ["readWriteAnyDatabase@admin"]
        assert store.server_info()["replica_set"] is True
    assert server.uris == [f"mongodb+srv://{USER}:{quote_plus(PASSWORD)}@{HOST}/"]
    assert (
        server.options[0]["w"] == "majority" and server.options[0]["appname"] == "example-cluster"
    )
    assert server.closed == 1


def test_store_errors_are_sanitised(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    server = Server(fail=OperationFailure(f"bad auth : authentication failed {USER}", 8000))
    store = MongoDocumentStore(settings, driver=server.driver())
    with pytest.raises(MongoStoreError) as error:
        store.ping()
    assert error.value.code == 8000 and "authentication failed" in str(error.value)
    assert USER not in str(error.value) and error.value.__cause__ is None
    assert error.value.__suppress_context__


@pytest.mark.parametrize(
    ("error", "category"),
    [
        (OperationFailure(f"you are over your space quota {HOST}", 8000), "storage quota"),
        (
            OperationFailure("CMD not allowed in this atlas tier", 8000),
            "not available on this tier",
        ),
        (OperationFailure(f"something about {HOST}", 8000), "Atlas rejected"),
        (OperationFailure(f"Document failed validation {USER}", 121), "validation"),
        (type("ServerSelectionTimeoutError", (Exception,), {})(HOST), "no server reachable"),
        (type("ConfigurationError", (Exception,), {})(PASSWORD), "connection settings"),
        (RuntimeError(PASSWORD), "unexpected RuntimeError"),
    ],
)
def test_sanitise_maps_to_fixed_categories(error: Exception, category: str) -> None:
    result = sanitise("op", error)
    assert category in result.category
    for secret in SECRETS:
        assert secret not in str(result)


def test_bulk_write_errors_report_the_first_write_error_code() -> None:
    bulk = type("BulkWriteError", (Exception,), {})(PASSWORD)
    bulk.details = {"writeErrors": [{"code": 121, "errmsg": PASSWORD}]}
    result = sanitise("bulk upsert", bulk)
    assert result.code == 121 and PASSWORD not in str(result)


def test_validator_conflicts_and_batch_limits(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    store = MongoDocumentStore(settings, driver=Server().driver())
    schema = {
        "bsonType": "object",
        "required": ["_id"],
        "properties": {"_id": {"bsonType": "string"}},
    }
    store.ensure_collection("things", schema)
    store.ensure_collection("things", schema)  # identical: accepted
    with pytest.raises(MongoStoreError, match="validator differs"):
        store.ensure_collection("things", {**schema, "required": ["_id", "x"]})
    with pytest.raises(ValueError, match="batch_size"):
        store.upsert("things", [], 0)
    with pytest.raises(MongoStoreError) as refused:
        store.upsert("things", [{"_id": 1}], 10)
    assert refused.value.code == 121


# Atlas Administration API ------------------------------------------------------------------


def test_runner_address_accepts_public_addresses() -> None:
    assert runner_address(" 8.8.8.8 ") == "8.8.8.8"
    with pytest.raises(ValueError):
        runner_address("203.0.113.7")  # documentation range is not global


def test_require_free_tier_and_parsing(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    tier = parse_cluster(
        {
            "name": "example-cluster",
            "paused": True,
            "connectionStrings": {"standardSrv": f"mongodb+srv://{HOST.upper()}"},
            "replicationSpecs": [{"regionConfigs": [{"electableSpecs": {"instanceSize": "M0"}}]}],
        }
    )
    assert tier.srv_host == HOST and tier.is_free
    with pytest.raises(RuntimeError, match="paused"):
        require_free_tier(tier, settings)
    assert parse_cluster({}).instance_size is None
    error = AtlasApiError("token", 401, "INVALID_CREDENTIALS")
    assert str(error) == "Atlas API token failed (HTTP 401, INVALID_CREDENTIALS)."


# Capabilities ------------------------------------------------------------------------------


def test_document_probes_and_cleanup(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = resolve_mongodb(environ=environ, root=default_root(environ))
    server = Server()
    store = MongoDocumentStore(settings, driver=server.driver())
    assert capabilities.probe_crud(store).status == "verified"
    validation = capabilities.probe_validation(store)
    assert validation.status == "verified" and "121" in validation.detail
    assert capabilities.probe_vector_storage(store).status == "verified"
    dropped = capabilities.cleanup(store)
    assert set(dropped) == {"dpl_probe_documents", "dpl_probe_validated", "dpl_probe_vectors"}
    assert not any(name.startswith("dpl_probe_") for name in server.databases["example_db"])


def test_similarity_pipeline_matches_exact_cosine() -> None:
    vectors = capabilities._vectors()
    query = list(vectors[0])
    pipeline = capabilities.similarity_pipeline(query, 3)
    assert [next(iter(stage)) for stage in pipeline] == ["$project", "$sort", "$limit"]
    assert len(pipeline) < 50  # Free-tier aggregation stage limit


@pytest.mark.usefixtures("deployed")
def test_report_keeps_documented_and_observed_apart() -> None:
    report = capabilities.CapabilityReport(
        "mongodb-atlas",
        (
            capabilities.ProbeResult(Capability.CHANGE_STREAMS, "change-stream", "verified", "ok"),
            capabilities.ProbeResult(
                Capability.VECTOR_INDEX, "atlas-vector-search", "skipped", "x"
            ),
        ),
        {"version": "8.0.4"},
    ).describe()
    entries = report["capabilities"]
    assert isinstance(entries, dict)
    # The registry's evidence and this run's probe result stay separate entries.
    assert entries["change-streams"] == {"documented": "verified", "probe": "verified"}
    assert entries["vector-index"] == {"documented": "verified", "probe": "skipped"}
    assert entries["relational-sql"] == {"documented": "unsupported", "probe": "skipped"}
    registry = provider("mongodb-atlas")
    assert registry.evidence(Capability.CHANGE_STREAMS).value == "verified"
    assert {quota.metric for quota in registry.quotas} >= {"storage", "search-indexes"}


def test_a_report_needs_the_provider_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """Probes and ``outcome`` need no registry; ``describe`` fails as the lab's lookup does."""
    _register(monkeypatch)
    report = capabilities.CapabilityReport(
        "mongodb-atlas",
        (capabilities.ProbeResult(Capability.CHANGE_STREAMS, "change-stream", "verified", "ok"),),
        {},
    )
    assert report.outcome(Capability.CHANGE_STREAMS) == "verified"
    assert report.outcome(Capability.VECTOR_INDEX) == "skipped"
    with pytest.raises(KeyError, match=r"Unknown provider 'mongodb-atlas'; known: \."):
        report.describe()


@pytest.mark.usefixtures("documented_profile")
def test_the_documented_profile_reports_documented_evidence() -> None:
    described = capabilities.CapabilityReport("mongodb-atlas", (), {}).describe()
    assert described["capabilities"] == {
        capability.value: {"documented": evidence.value, "probe": "skipped"}
        for capability, evidence in MONGODB_ATLAS.capabilities.items()
    }


def test_discover_runs_every_probe_and_leaves_nothing_behind(tmp_path: Path) -> None:
    """Probes the fake cannot serve fail on their own; the cleanup still drops every probe."""
    server = Server()
    report = capabilities.discover(_store(tmp_path, server), provider_id="mongodb-atlas")
    assert [item.probe for item in report.results] == [
        "crud",
        "json-schema-validation",
        "aggregation",
        "multi-document",
        "change-stream",
        "text-index",
        "double-arrays",
        "aggregation-cosine",
    ]
    assert report.server["version"] == "8.0.4" and report.server["replica_set"] is True
    assert not any(name.startswith("dpl_probe_") for name in server.databases["example_db"])


def test_the_probe_vectors_use_the_module_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    """``VECTOR_SEED`` is neutral by default and read on every call, so a deployment can set it."""
    assert capabilities.VECTOR_SEED == "dpl-probe"
    assert capabilities._vectors() == vector.synthetic_vectors(32, 8, seed="dpl-probe")
    monkeypatch.setattr(capabilities, "VECTOR_SEED", "example-seed")
    assert capabilities._vectors() == vector.synthetic_vectors(32, 8, seed="example-seed")
    assert capabilities._vectors() != vector.synthetic_vectors(32, 8, seed="dpl-probe")


# Quota -------------------------------------------------------------------------------------


@pytest.mark.usefixtures("documented_profile")
def test_quota_report_keeps_unknowns_unknown(tmp_path: Path) -> None:
    server = Server()
    server.databases["example_db"] = {"a": {"1": {}}}
    by_metric = {
        item.quota.metric: item.describe()
        for item in provider_registry.assess(mongodb_quota.measure(_store(tmp_path, server)))
    }
    assert by_metric["storage"]["basis"] == "estimated"
    assert by_metric["collections"]["basis"] == "measured" and by_metric["collections"]["used"] == 1
    for metric in ("connections", "operations-per-second", "data-transfer-in", "data-transfer-out"):
        assert by_metric[metric]["action"] == "unknown" and by_metric[metric]["used"] is None


@pytest.mark.usefixtures("documented_profile")
def test_measurements_fit_the_documented_quotas(tmp_path: Path) -> None:
    """Every metric and unit is a quota of the profile, so ``assess`` accepts them all."""
    server = Server(data_size=100_000_000)
    server.databases["example_db"] = {"a": {"1": {}}, "b": {}}
    measured = mongodb_quota.measure(_store(tmp_path, server))
    assessed = {item.quota.metric: item for item in provider_registry.assess(measured)}
    assert set(assessed) == {item.metric for item in MONGODB_ATLAS.quotas}
    storage = next(item for item in measured if item.metric == "storage")
    assert storage.value == 100_000_000 + 100 + 4096 and storage.basis is Basis.ESTIMATED
    assert assessed["storage"].ratio == pytest.approx(storage.value / (0.5 * 10**9))
    assert assessed["collections"].measurement is not None
    assert assessed["collections"].measurement.value == 2
    assert assessed["search-indexes"].ratio == 0
    assert assessed["connections"].action is Action.UNKNOWN


def test_the_basis_follows_the_login_s_roles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Counts are measured only with a role that lists every database; otherwise lower bounds."""
    server = Server()
    server.databases["example_db"] = {"a": {}}
    store = _store(tmp_path, server)

    def bases() -> dict[str, Basis]:
        return {item.metric: item.basis for item in mongodb_quota.measure(store)}

    counted = ("databases", "collections", "search-indexes")
    assert {bases()[metric] for metric in counted} == {Basis.MEASURED}
    monkeypatch.setattr(store, "roles", lambda: ["readWriteAnyDatabase@example_db"])
    assert {bases()[metric] for metric in counted} == {Basis.LOWER_BOUND}

    def refused() -> list[str]:
        raise MongoStoreError("connection status", "not authorised for this operation", 13)

    monkeypatch.setattr(store, "roles", refused)
    assert {bases()[metric] for metric in counted} == {Basis.LOWER_BOUND}
    assert bases()["storage"] is Basis.ESTIMATED


def test_search_indexes_the_login_cannot_list_stay_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refused(self: Collection, name: str | None = None) -> list[dict[str, Any]]:
        raise OperationFailure("not supported", 115)

    monkeypatch.setattr(Collection, "list_search_indexes", refused)
    server = Server()
    server.databases["example_db"] = {"a": {}}
    measured = {item.metric: item for item in mongodb_quota.measure(_store(tmp_path, server))}
    assert measured["search-indexes"].value is None
    assert measured["search-indexes"].method == "$listSearchIndexes over 1 listable database(s)"
    assert measured["databases"].value == 1


def test_measurements_carry_the_provider_and_one_utc_time(tmp_path: Path) -> None:
    measured = mongodb_quota.measure(_store(tmp_path, Server()), provider_id="example-other")
    assert {item.provider_id for item in measured} == {"example-other"}
    stamps = {item.measured_at for item in measured}
    assert len(stamps) == 1
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00", stamps.pop() or "")
    assert [item.value for item in measured[4:]] == [None] * 4
