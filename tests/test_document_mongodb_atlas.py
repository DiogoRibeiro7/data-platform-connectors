"""MongoDB Atlas adapter and Administration API helpers, against an in-memory fake driver.

No test connects to a real server: the store receives a fake ``pymongo``-shaped driver. The
fake enforces ``$jsonSchema`` validators and raises driver errors whose messages contain
secrets, so sanitisation is exercised too.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote_plus

import pytest
from data_platform_core.config.environment import default_root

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
