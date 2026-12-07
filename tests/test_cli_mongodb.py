"""The mongodb CLI against an in-memory fake driver and a fake Atlas Administration API.

No test connects to a real server: the CLI receives a fake ``pymongo``-shaped driver and
the Atlas API a fake transport. The fake enforces ``$jsonSchema`` validators and raises
driver errors whose messages contain secrets, so sanitisation is exercised too. The quota
gate and the quota report read the provider registry, which every test fills, as a
deployment does, with the documented MongoDB Atlas profile, made operational.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote_plus

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import ProviderStatus
from data_platform_core.tables import SourceTable

from data_platform_connectors.cli import mongodb as cli
from data_platform_connectors.cli import support
from data_platform_connectors.cli.mongodb import main
from data_platform_connectors.providers import documented, registry

HOST = "example-cluster.ab12cd.mongodb.net"
USER = "example_user"
PASSWORD = "Secret#Pass/1"
PROJECT = "0123456789abcdef01234567"
CLIENT_SECRET = "mdb_sa_sk_TopSecretValue123"
TOKEN = "atlas-access-token-value"
PUBLIC_IP = "8.8.4.4"  # a global address; no network call is made
CATALOG = "a" * 64
PARQUET = "fedcba9876543210" * 4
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


# Fake Atlas Administration API -------------------------------------------------------------


@dataclass
class Atlas:
    instance_size: str = "M0"
    srv_host: str = HOST
    calls: list[tuple[str, str, dict[str, str], Any]] = field(default_factory=list)
    revoke_status: int = 204
    cluster_status: int = 200

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None, timeout: float
    ) -> tuple[int, bytes]:
        parsed = None if body is None or url.endswith("/oauth/token") else json.loads(body)
        self.calls.append((method, url, dict(headers), parsed))
        if url.endswith("/api/oauth/token"):
            assert headers["Authorization"].startswith("Basic ")
            return 200, json.dumps({"access_token": TOKEN, "expires_in": 3600}).encode()
        assert headers["Authorization"] == f"Bearer {TOKEN}"
        if "/clusters/" in url:
            if self.cluster_status != 200:
                return self.cluster_status, json.dumps(
                    {"errorCode": "CLUSTER_NOT_FOUND", "detail": f"no {HOST}"}
                ).encode()
            return 200, json.dumps(
                {
                    "name": "example-cluster",
                    "stateName": "IDLE",
                    "paused": False,
                    "mongoDBVersion": "8.0.4",
                    "connectionStrings": {"standardSrv": f"mongodb+srv://{self.srv_host}"},
                    "replicationSpecs": [
                        {
                            "regionConfigs": [
                                {
                                    "providerName": "TENANT",
                                    "backingProviderName": "AWS",
                                    "regionName": "EXAMPLE_REGION_1",
                                    "electableSpecs": {"instanceSize": self.instance_size},
                                }
                            ]
                        }
                    ],
                }
            ).encode()
        if method == "GET" and "/accessList" in url:
            return 200, json.dumps(
                {
                    "results": [
                        {"ipAddress": "198.51.100.1", "cidrBlock": "198.51.100.1/32"},
                        {"ipAddress": PUBLIC_IP, "deleteAfterDate": "2026-12-06T01:00:00Z"},
                    ]
                }
            ).encode()
        if method == "POST" and url.endswith("/accessList"):
            return 201, b"{}"
        if method == "DELETE":
            return self.revoke_status, b""
        raise AssertionError(url)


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


def _source() -> SourceTable:
    return SourceTable(
        dataset_id="example-dataset.observations",
        name="observations",
        columns=(
            ("geo", "VARCHAR"),
            ("year", "SMALLINT"),
            ("value", "DOUBLE"),
            ("observed", "DATE"),
        ),
        keys=("geo", "year"),
        catalog_sha256=CATALOG,
        parquet_sha256=PARQUET,
        rows=(
            ("AAA", 2020, 1.5, date(2020, 12, 31)),
            ("AAA", 2021, None, date(2021, 12, 31)),
            ("BBB", 2020, -0.25, None),
        ),
    )


def _run(
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    environ: dict[str, str],
    *,
    server: Server | None = None,
    atlas: Atlas | None = None,
    exit_code: int | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"environ": environ, "driver": (server or Server()).driver()}
    if atlas is not None:
        kwargs["transport"] = atlas
    if exit_code is None:
        main(argv, **kwargs)
    else:
        with pytest.raises(SystemExit) as exit_info:
            main(argv, **kwargs)
        assert exit_info.value.code == exit_code
    output = capsys.readouterr().out
    for secret in SECRETS:
        assert secret not in output
    return dict(json.loads(output))


PINS = [
    "--dataset",
    "example-dataset.observations",
    "--catalog",
    CATALOG,
    "--parquet",
    PARQUET,
]


@pytest.fixture
def pinned(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "pinned_source", lambda args, environ, root: (_source(), 2048))


def _registered(monkeypatch: pytest.MonkeyPatch, *providers: Any) -> None:
    """The registry holds ``providers`` only, as a deployment registers them; restored after."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({item.provider_id: item for item in providers})


@pytest.fixture(autouse=True)
def deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deployment's ``mongodb-atlas``: the documented profile, operational."""
    _registered(monkeypatch, replace(documented.MONGODB_ATLAS, status=ProviderStatus.OPERATIONAL))


# CLI ---------------------------------------------------------------------------------------


def test_check_prints_no_values(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = _run(capsys, ["check"], _env(tmp_path))
    assert report["status"] == "valid" and report["provider"] == "mongodb-atlas"
    assert report["atlas_api"] == {
        "project_id": "configured",
        "cluster": "example-cluster",
        "client": "***",
    }


def test_connect_reports_roles_without_identity(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _run(capsys, ["connect"], _env(tmp_path))
    assert report["status"] == "connected" and report["roles"] == ["readWriteAnyDatabase@admin"]
    assert report["server"]["version"] == "8.0.4"


def test_authentication_failure_exits_3_without_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = Server(fail=OperationFailure(f"bad auth : authentication failed {USER}", 8000))
    report = _run(capsys, ["connect"], _env(tmp_path), server=server, exit_code=3)
    assert report["code"] == 8000 and "authentication failed" in report["error"]


def test_missing_settings_exit_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    environ = _env(tmp_path, MONGODB_DATABASE="admin")
    report = _run(capsys, ["connect"], environ, exit_code=2)
    assert "MONGODB_DATABASE" in report["invalid"]


def test_publish_preview_needs_no_connection(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    server = Server()
    report = _run(capsys, ["publish", *PINS], _env(tmp_path), server=server)
    assert report["status"] == "preview" and server.uris == []
    assert report["plan"]["collection"] == "observations__fedcba987654"
    assert report["plan"]["example_id"] == '["AAA",2020]'


def test_hosted_writes_need_tier_evidence(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    server = Server()
    environ = _env(tmp_path, atlas_api=False)
    for argv in (["publish", *PINS, "--apply"], ["capabilities"]):
        report = _run(capsys, argv, environ, server=server, exit_code=4)
        assert "Atlas Administration API" in report["error"]
    assert server.uris == []


@pytest.mark.parametrize(
    ("atlas", "message"),
    [
        (Atlas(instance_size="M10"), "not M0"),
        (Atlas(srv_host="other.zz99yy.mongodb.net"), "does not match"),
    ],
)
def test_other_tiers_and_clusters_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None, atlas: Atlas, message: str
) -> None:
    server = Server()
    argv = ["publish", *PINS, "--apply"]
    report = _run(capsys, argv, _env(tmp_path), server=server, atlas=atlas, exit_code=4)
    assert message in report["error"] and server.uris == []


def test_publish_replay_and_reconcile(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    server, environ, receipt_path = Server(), _env(tmp_path), tmp_path / "receipt.json"
    argv = ["publish", *PINS, "--apply", "--receipt", str(receipt_path)]
    receipt = _run(capsys, argv, environ, server=server, atlas=Atlas())
    assert receipt["status"] == "published" and receipt["documents"] == 3
    assert receipt["tier"]["instance_size"] == "M0" and receipt["tier"]["host_matches"] is True
    assert receipt["gates"]["ledger"] == "passed"
    assert receipt["quota_gate"]["action"] == "ok"
    assert len(server.uris) == 2  # writer and a separate verifying client
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == "published"
    collection = server.databases["example_db"]["observations__fedcba987654"]
    assert collection['["AAA",2020]']["observed"] == datetime(2020, 12, 31, tzinfo=UTC)

    replay = _run(capsys, ["publish", *PINS, "--apply"], environ, server=server, atlas=Atlas())
    assert replay["status"] == "reused" and replay["written"] == 0

    reconciled = _run(capsys, ["reconcile", *PINS], environ, server=server)
    assert reconciled["status"] == "reconciled"
    assert reconciled["gates"] == {
        "validator": "passed",
        "count": "passed",
        "content-sha256": "passed",
    }

    collection['["AAA",2020]']["value"] = 9.0
    drifted = _run(capsys, ["reconcile", *PINS], environ, server=server, exit_code=4)
    assert "differs" in drifted["error"]

    inspected = _run(capsys, ["inspect"], environ, server=server)
    names = {item["collection"] for item in inspected["collections"]}
    assert names == {"observations__fedcba987654", "dpl_publications"}
    assert inspected["publications"][0]["documents"] == 3


def test_reconcile_without_publication_is_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    report = _run(capsys, ["reconcile", *PINS], _env(tmp_path), exit_code=4)
    assert "No accepted publication" in report["error"]


def test_quota_gate_stops_publication_near_the_storage_limit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    server = Server(data_size=480_000_000)
    server.databases["example_db"] = {}
    argv = ["publish", *PINS, "--apply"]
    report = _run(capsys, argv, _env(tmp_path), server=server, atlas=Atlas(), exit_code=4)
    assert "stop-non-essential" in report["error"]


def test_quota_report_keeps_unknowns_unknown(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = Server()
    server.databases["example_db"] = {"a": {"1": {}}}
    report = _run(capsys, ["quota"], _env(tmp_path), server=server)
    by_metric = {item["metric"]: item for item in report["assessments"]}
    assert by_metric["storage"]["basis"] == "estimated"
    assert by_metric["collections"]["basis"] == "measured" and by_metric["collections"]["used"] == 1
    for metric in ("connections", "operations-per-second", "data-transfer-in", "data-transfer-out"):
        assert by_metric[metric]["action"] == "unknown" and by_metric[metric]["used"] is None


# Atlas Administration API ------------------------------------------------------------------


def test_tier_reports_counts_only(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = _run(capsys, ["tier"], _env(tmp_path), atlas=Atlas())
    assert report["instance_size"] == "M0" and report["free_tier"] is True
    assert report["host_matches"] is True
    assert report["network_access"] == {
        "entries": 2,
        "open_to_world": 0,
        "permanent_entries": 1,
        "temporary_entries": 1,
    }
    assert "198.51.100.1" not in json.dumps(report)


def test_access_grant_is_temporary_and_single_address(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    atlas = Atlas()
    report = _run(
        capsys,
        ["access", "grant", "--ip", PUBLIC_IP, "--minutes", "30"],
        _env(tmp_path),
        atlas=atlas,
    )
    assert report["status"] == "granted" and report["address"] == "***"
    method, url, headers, body = atlas.calls[-1]
    assert method == "POST" and url.endswith(f"/groups/{PROJECT}/accessList")
    assert headers["Accept"] == "application/vnd.atlas.2025-03-12+json"
    (entry,) = body
    assert entry["ipAddress"] == PUBLIC_IP and entry["deleteAfterDate"].endswith("Z")
    assert "cidrBlock" not in entry

    atlas.revoke_status = 404
    gone = _run(capsys, ["access", "revoke", "--ip", PUBLIC_IP], _env(tmp_path), atlas=atlas)
    assert gone["status"] == "absent"


@pytest.mark.parametrize(
    "address", ["0.0.0.0", "10.0.0.1", "192.168.1.1", "1.2.3.0/24", "::1", "x"]
)
def test_unsafe_addresses_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], address: str
) -> None:
    atlas = Atlas()
    report = _run(
        capsys, ["access", "grant", "--ip", address], _env(tmp_path), atlas=atlas, exit_code=2
    )
    assert "--ip" in report["invalid"] and atlas.calls == []


def test_atlas_api_errors_exit_3_without_secrets(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _run(capsys, ["tier"], _env(tmp_path), atlas=Atlas(cluster_status=404), exit_code=3)
    assert report["http_status"] == 404 and "CLUSTER_NOT_FOUND" in report["error"]


# This package ------------------------------------------------------------------------------


def test_the_pins_are_resolved_by_the_installed_resolver_with_the_default_cache(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """``publish`` and ``reconcile`` take ``cli.support``'s pins, read when the parser is built."""
    resolved: list[tuple[str, str, str, str, Path]] = []

    def resolver(
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Mapping[str, str] | None,
        root: Path | None,
    ) -> tuple[SourceTable, int]:
        resolved.append((dataset_id, catalog_sha256, parquet_sha256, backend, cache_root))
        return _source(), 2048

    monkeypatch.setattr(support, "DEFAULT_CACHE", tmp_path / "example-cache")
    previous = support.install_source_resolver(resolver)
    try:
        report = _run(capsys, ["publish", *PINS], _env(tmp_path))
    finally:
        support.install_source_resolver(previous)
    assert report["status"] == "preview"
    assert resolved == [
        ("example-dataset.observations", CATALOG, PARQUET, "cache", tmp_path / "example-cache")
    ]


def test_quota_needs_the_provider_registered(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    pinned: None,
) -> None:
    """The quota report and gate assess through the registry, as the lab's did through its own.

    A local deployment's quota report assesses nothing, so it needs no provider.
    """
    _registered(monkeypatch)
    environ = _env(tmp_path)
    with pytest.raises(KeyError, match="Unknown provider 'mongodb-atlas' in measurements"):
        main(["quota"], environ=environ, driver=Server().driver())
    with pytest.raises(KeyError, match="Unknown provider 'mongodb-atlas' in measurements"):
        argv = ["publish", *PINS, "--apply"]
        main(argv, environ=environ, driver=Server().driver(), transport=Atlas())
    (tmp_path / ".env.mongodb").write_text(
        "MONGODB_URI=mongodb://localhost:27017/\nMONGODB_DATABASE=example_db\n", encoding="utf-8"
    )
    report = _run(capsys, ["quota"], environ)
    assert report == {"provider": "mongodb", "assessments": [], "note": "local deployment"}
