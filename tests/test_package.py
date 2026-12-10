"""Package surface: every module imports, the version matches, drivers stay optional."""

from __future__ import annotations

import ast
import importlib
import importlib.metadata
import pkgutil
import re
import subprocess
import sys
import textwrap
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from data_platform_core import errors as core_errors
from data_platform_core import observability as core_observability
from data_platform_core import tables as core_tables
from data_platform_core.broker import store as core_broker
from data_platform_core.config import dotenv as core_dotenv
from data_platform_core.config import errors as core_config_errors
from data_platform_core.config import extensions as core_extensions
from data_platform_core.config import providers as core_providers
from data_platform_core.config.secrets import Secret
from data_platform_core.documents import contracts as core_contracts
from data_platform_core.metadata import store as core_metadata
from data_platform_core.storage import store as core_store
from data_platform_core.tables import SourceTable
from dataexcept import DatabaseConnectionError, DependencyError

import data_platform_connectors
from data_platform_connectors import parquet, vector
from data_platform_connectors import vector as provider_neutral_vector
from data_platform_connectors.analytical import engine as analytical_engine
from data_platform_connectors.analytical.motherduck import capabilities as motherduck_capabilities
from data_platform_connectors.analytical.motherduck import publication as motherduck_publication
from data_platform_connectors.analytical.motherduck import quota as motherduck_quota
from data_platform_connectors.analytical.motherduck import settings as motherduck_settings
from data_platform_connectors.cli import config as cli_config
from data_platform_connectors.cli import google as cli_google
from data_platform_connectors.cli import google_runtime as cli_google_runtime
from data_platform_connectors.cli import mongodb as cli_mongodb
from data_platform_connectors.cli import motherduck as cli_motherduck
from data_platform_connectors.cli import support as cli_support
from data_platform_connectors.cli import tidb as cli_tidb
from data_platform_connectors.document import publication
from data_platform_connectors.document.mongodb import atlas as mongodb_atlas
from data_platform_connectors.document.mongodb import capabilities as mongodb_capabilities
from data_platform_connectors.document.mongodb import quota as mongodb_quota
from data_platform_connectors.document.mongodb import settings as mongodb_settings
from data_platform_connectors.document.mongodb import store as mongodb_store
from data_platform_connectors.google import auth as google_auth
from data_platform_connectors.google import bigquery as google_bigquery
from data_platform_connectors.google import capabilities as google_capabilities
from data_platform_connectors.google import errors as google_errors
from data_platform_connectors.google import firestore as google_firestore
from data_platform_connectors.google import project as google_project
from data_platform_connectors.google import publication as google_publication
from data_platform_connectors.google import pubsub as google_pubsub
from data_platform_connectors.google import quota as google_quota
from data_platform_connectors.google import settings as google_settings
from data_platform_connectors.google import storage as google_storage
from data_platform_connectors.google.errors import GcpError
from data_platform_connectors.object_storage import local, s3
from data_platform_connectors.object_storage.selection import S3Storage
from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry
from data_platform_connectors.relational.mysql import client as mysql_client
from data_platform_connectors.relational.mysql import publication as mysql_publication
from data_platform_connectors.relational.postgresql import run_metadata
from data_platform_connectors.relational.tidb import capabilities as tidb_capabilities
from data_platform_connectors.relational.tidb import identities as tidb_identities
from data_platform_connectors.relational.tidb import quota as tidb_quota
from data_platform_connectors.relational.tidb import settings as tidb
from data_platform_connectors.relational.tidb import vector as tidb_vector
from data_platform_connectors.streaming import kafka

MODULES = sorted(
    info.name
    for info in pkgutil.walk_packages(
        data_platform_connectors.__path__, f"{data_platform_connectors.__name__}."
    )
)
PACKAGE_ROOT = Path(data_platform_connectors.__file__ or "").parent
MISSING_BOTO3 = "boto3 is required for the S3 infrastructure adapter"
DRIVERS = (
    "boto3",
    "botocore",
    "s3transfer",
    "confluent_kafka",
    "psycopg",
    "psycopg_binary",
    "pymysql",
    "pymongo",
    "duckdb",
    "pyarrow",
    "google",
    "grpc",
)
"""Drivers and SDKs that connectors use, or are planned to use, only as optional extras."""
MISSING_CONFLUENT_KAFKA = "confluent-kafka is required for Kafka broker support"
MISSING_PSYCOPG = "psycopg is required for PostgreSQL metadata storage"
MISSING_PYMYSQL = "connect failed: PyMySQL is not installed (poetry install --extras tidb)."
"""The lab's message, unchanged: it names the lab's extra (here the extra is ``mysql``)."""
MISSING_PYARROW = "No module named 'pyarrow"
TIDB_READER = {
    "TIDB_HOST": "gateway01.example-region-1.prod.aws.tidbcloud.com",
    "TIDB_DATABASE": "example_db",
    "TIDB_READER_USER": "Ab12Cd34Ef56Gh7.dpl_reader",
    "TIDB_READER_PASSWORD": "ReaderSecret1",
}
MISSING_PYMONGO = "connect failed: PyMongo is not installed (poetry install --extras mongodb)."
"""The lab's message and error type, unchanged: a sanitised ``MongoStoreError``."""
LOCAL_MONGODB = {"MONGODB_URI": "mongodb://localhost:27017/", "MONGODB_DATABASE": "example_db"}
MISSING_DUCKDB = (
    "connect failed under the local policy: DuckDB is not installed "
    "(poetry install --extras motherduck, or analytics)."
)
"""The engine's error without DuckDB is the lab's ``AnalyticalError``, message unchanged."""
MISSING_GOOGLE = {
    "bigquery": "google-cloud-bigquery is not installed (poetry install --extras bigquery)",
    "firestore": "google-cloud-firestore is not installed (poetry install --extras firestore)",
    "gcs": "google-cloud-storage is not installed (poetry install --extras gcs)",
    "pubsub": "google-cloud-pubsub is not installed (poetry install --extras pubsub)",
    "google-auth": "google-auth is not installed (poetry install --extras gcp)",
}
"""The lab's messages: its tests look for ``--extras gcs`` and ``--extras pubsub``."""


def _run(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *MODULES],
        capture_output=True,
        text=True,
        check=False,
    )


def test_version_matches_the_distribution() -> None:
    assert data_platform_connectors.__version__ == importlib.metadata.version(
        "data-platform-connectors"
    )


def test_the_distribution_requires_core_and_dataexcept_and_offers_the_s3_extra() -> None:
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    core = [item for item in requirements if item.startswith("data-platform-core")]
    assert core and "data-platform-core.git@v0.2.1" in core[0]
    assert any(
        item.lower().startswith("dataexcept") and "extra" not in item for item in requirements
    )
    boto3 = [item for item in requirements if item.startswith("boto3")]
    assert boto3 and boto3[0].endswith('extra == "s3"')


def test_the_distribution_offers_the_kafka_and_postgresql_extras() -> None:
    """The lab's constraints: confluent-kafka pinned exactly, psycopg 3 with its binary build."""
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    kafka_extra = [item for item in requirements if item.startswith("confluent-kafka")]
    assert kafka_extra == ['confluent-kafka (==2.15.0) ; extra == "kafka"']
    postgresql = [item for item in requirements if item.startswith("psycopg")]
    assert postgresql == ['psycopg[binary] (>=3.2,<4.0) ; extra == "postgresql"']


def test_the_distribution_offers_the_parquet_and_mysql_extras() -> None:
    """The lab's constraints: pyarrow as pyiceberg's pyarrow extra requires it, PyMySQL 1.x."""
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    pyarrow = [item for item in requirements if item.startswith("pyarrow")]
    assert len(pyarrow) == 1 and pyarrow[0].startswith("pyarrow (>=17.0.0) ; ")
    assert 'extra == "parquet"' in pyarrow[0].split(" ; ", 1)[1].split(" or ")
    pymysql = [item for item in requirements if item.lower().startswith("pymysql")]
    assert pymysql == ['pymysql (>=1.1,<2.0) ; extra == "mysql"']


def test_the_distribution_offers_the_mongodb_extra() -> None:
    """The lab's constraint: PyMongo 4.x."""
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    pymongo = [item for item in requirements if item.lower().startswith("pymongo")]
    assert pymongo == ['pymongo (>=4.10,<5.0) ; extra == "mongodb"']


def test_the_distribution_offers_the_duckdb_and_motherduck_extras() -> None:
    """The lab's DuckDB constraint (MotherDuck rejects 2.0.0); pyarrow for MotherDuck as well."""
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    duckdb = [item for item in requirements if item.startswith("duckdb")]
    assert len(duckdb) == 1 and duckdb[0].startswith("duckdb (>=2.0.1,<3.0) ; ")
    markers = set(duckdb[0].split(" ; ", 1)[1].split(" or "))
    assert markers == {'extra == "duckdb"', 'extra == "motherduck"'}
    pyarrow = [item for item in requirements if item.startswith("pyarrow")]
    assert len(pyarrow) == 1 and pyarrow[0].startswith("pyarrow (>=17.0.0) ; ")
    markers = set(pyarrow[0].split(" ; ", 1)[1].split(" or "))
    assert markers == {
        'extra == "parquet"',
        'extra == "motherduck"',
        'extra == "bigquery"',
        'extra == "gcp"',
    }


@pytest.mark.parametrize("name", MODULES)
def test_every_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_importing_every_module_loads_no_driver() -> None:
    """Drivers are imported on first use, never at module import, even when installed."""
    result = _run(
        f"""
        import importlib, sys
        for name in sys.argv[1:]:
            importlib.import_module(name)
        loaded = {{name.split(".")[0] for name in sys.modules}}
        assert not loaded & set({DRIVERS!r}), sorted(loaded)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_any_driver() -> None:
    """With no extra installed at all, every module still imports."""
    result = _run(
        f"""
        import importlib, sys
        for driver in {DRIVERS!r}:
            sys.modules[driver] = None  # as if no extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_the_s3_extra() -> None:
    """Without boto3 every module imports, and the S3 client factory names the dependency."""
    result = _run(
        f"""
        import importlib, sys
        sys.modules["boto3"] = None  # as if the s3 extra were not installed
        sys.modules["botocore"] = None
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from dataexcept import DependencyError
        from data_platform_connectors.object_storage.s3 import S3BlobStore
        try:
            S3BlobStore.from_boto3(bucket="example-bucket")
        except DependencyError as error:
            assert {MISSING_BOTO3!r} in str(error), str(error)
        else:
            raise AssertionError("from_boto3 succeeded without boto3")
        """
    )
    assert result.returncode == 0, result.stderr


def test_missing_boto3_is_a_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(DependencyError, match=MISSING_BOTO3) as error:
        s3.S3BlobStore.from_boto3(bucket="example-bucket")
    assert isinstance(error.value.__cause__, ModuleNotFoundError)
    with pytest.raises(DependencyError, match=MISSING_BOTO3):
        S3Storage("example-bucket").open()


@pytest.mark.parametrize(
    ("extra", "driver", "build", "message"),
    [
        (
            "kafka",
            "confluent_kafka",
            'KafkaEventBroker("localhost:9092")',
            MISSING_CONFLUENT_KAFKA,
        ),
        (
            "postgresql",
            "psycopg",
            'PostgresRunStore.connect("postgresql://localhost/example")',
            MISSING_PSYCOPG,
        ),
    ],
)
def test_every_module_imports_without_the_kafka_or_postgresql_extra(
    extra: str, driver: str, build: str, message: str
) -> None:
    """Without the driver every module imports, and the adapter names the missing dependency."""
    result = _run(
        f"""
        import importlib, sys
        sys.modules[{driver!r}] = None  # as if the {extra} extra were not installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from dataexcept import DependencyError
        from data_platform_connectors.relational.postgresql.run_metadata import PostgresRunStore
        from data_platform_connectors.streaming.kafka import KafkaEventBroker
        try:
            {build}
        except DependencyError as error:
            assert {message!r} in str(error), str(error)
        else:
            raise AssertionError("built without the {extra} extra")
        """
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("extra", "driver", "build", "error", "message"),
    [
        (
            "mysql",
            "pymysql",
            "pymysql_connector(resolve_tidb(TidbRole.READER, environ=environ))()",
            "MySQLError",
            MISSING_PYMYSQL,
        ),
        (
            "parquet",
            "pyarrow",
            'read_parquet_rows(Path("missing.parquet"), [("a", "BIGINT")], 0)',
            "ModuleNotFoundError",
            MISSING_PYARROW,
        ),
    ],
)
def test_every_module_imports_without_the_mysql_or_parquet_extra(
    extra: str, driver: str, build: str, error: str, message: str
) -> None:
    """Without the driver every module imports; the adapter fails as the lab's does."""
    result = _run(
        f"""
        import importlib, sys
        from pathlib import Path
        sys.modules[{driver!r}] = None  # as if the {extra} extra were not installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from data_platform_connectors.parquet import read_parquet_rows
        from data_platform_connectors.relational.mysql.client import MySQLError, pymysql_connector
        from data_platform_connectors.relational.tidb.settings import TidbRole, resolve_tidb
        environ = {TIDB_READER!r}
        try:
            {build}
        except {error} as error:
            assert {message!r} in str(error), str(error)
        else:
            raise AssertionError("ran without the {extra} extra")
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_the_mongodb_extra() -> None:
    """Without PyMongo every module imports, and the store names it when it first connects.

    As in data-platform-lab, the error is the store's sanitised ``MongoStoreError``, not a
    ``DependencyError``.
    """
    result = _run(
        f"""
        import importlib, sys
        sys.modules["pymongo"] = None  # as if the mongodb extra were not installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from data_platform_connectors.document.mongodb.settings import resolve_mongodb
        from data_platform_connectors.document.mongodb.store import MongoDocumentStore
        from data_platform_connectors.document.mongodb.store import MongoStoreError
        store = MongoDocumentStore(resolve_mongodb(environ={LOCAL_MONGODB!r}))
        try:
            store.ping()
        except MongoStoreError as error:
            assert str(error) == {MISSING_PYMONGO!r}, str(error)
        else:
            raise AssertionError("connected without the mongodb extra")
        """
    )
    assert result.returncode == 0, result.stderr


def test_missing_pymysql_is_the_lab_s_mysql_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not a DependencyError: the lab raises a sanitised MySQLError, with no cause, and so do we."""
    monkeypatch.setitem(sys.modules, "pymysql", None)
    settings = tidb.resolve_tidb(tidb.TidbRole.READER, environ=TIDB_READER)
    with pytest.raises(mysql_client.MySQLError) as error:
        mysql_client.pymysql_connector(settings)()
    assert str(error.value) == MISSING_PYMYSQL
    assert error.value.__cause__ is None and error.value.__suppress_context__


def test_missing_pyarrow_is_the_lab_s_module_not_found_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Not a DependencyError: the lab lets the import error through, and so do we."""
    monkeypatch.setitem(sys.modules, "pyarrow.parquet", None)
    with pytest.raises(ModuleNotFoundError):
        parquet.read_parquet_rows(tmp_path / "missing.parquet", [("a", "BIGINT")], 0)


def test_missing_confluent_kafka_is_a_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    with pytest.raises(DependencyError, match=MISSING_CONFLUENT_KAFKA) as error:
        kafka.KafkaEventBroker("localhost:9092")
    assert isinstance(error.value.__cause__, ModuleNotFoundError)


def test_missing_psycopg_is_a_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(DependencyError, match=MISSING_PSYCOPG) as error:
        run_metadata.PostgresRunStore.connect("postgresql://localhost/example")
    assert isinstance(error.value.__cause__, ModuleNotFoundError)


def test_missing_pymongo_is_a_sanitised_store_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pymongo", None)
    settings = mongodb_settings.resolve_mongodb(environ=LOCAL_MONGODB)
    with pytest.raises(mongodb_store.MongoStoreError) as error:
        mongodb_store.MongoDocumentStore(settings).ping()
    assert str(error.value) == MISSING_PYMONGO
    assert error.value.__cause__ is None and error.value.__suppress_context__
    with pytest.raises(mongodb_store.MongoStoreError, match="PyMongo is not installed"):
        mongodb_store.load_driver()


def test_the_kafka_extra_provides_what_the_broker_uses() -> None:
    """confluent-kafka exposes the three factories the broker looks up; offline, no broker."""
    confluent_kafka = pytest.importorskip("confluent_kafka")
    for name in ("Producer", "Consumer", "TopicPartition"):
        assert callable(getattr(confluent_kafka, name, None)), name
    position = confluent_kafka.TopicPartition("events", 3, 42)
    assert (position.topic, position.partition, position.offset) == ("events", 3, 42)


def test_the_postgresql_extra_provides_psycopg_with_its_binary_build() -> None:
    """The real driver is used and its errors classified; the malformed DSN never connects."""
    psycopg = pytest.importorskip("psycopg")
    assert psycopg.pq.__impl__ == "binary"
    with pytest.raises(DatabaseConnectionError, match="PostgreSQL connection failed") as error:
        run_metadata.PostgresRunStore.connect("not-a-dsn")
    assert isinstance(error.value.__cause__, psycopg.ProgrammingError)


def test_the_mysql_extra_accepts_every_connect_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    """Real PyMySQL builds a connection from the connector's arguments, deferred: no network."""
    pymysql = pytest.importorskip("pymysql")
    built: list[Any] = []

    def connect(**kwargs: Any) -> Any:
        built.append(pymysql.connect(**kwargs, defer_connect=True))
        return built[-1]

    monkeypatch.setattr(
        mysql_client, "import_module", lambda name: SimpleNamespace(connect=connect)
    )
    settings = tidb.resolve_tidb(tidb.TidbRole.READER, environ=TIDB_READER)
    connection: Any = mysql_client.pymysql_connector(settings)()
    assert connection is built[0] and not connection.open
    assert (connection.host, connection.port, connection.db) == (settings.host, 4000, "example_db")
    assert connection.ssl and connection.ctx.check_hostname
    assert connection.autocommit_mode is False and connection.charset == "utf8mb4"
    assert connection._connect_attrs["program_name"] == "data-platform-lab"


def test_the_parquet_extra_reads_a_file_written_by_pyarrow(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    path = tmp_path / "rows.parquet"
    pq.write_table(pa.table({"a": [1, 2], "b": ["x", None]}), path)
    rows = parquet.read_parquet_rows(path, [("a", "BIGINT"), ("b", "VARCHAR")], 2)
    assert rows == ((1, "x"), (2, None))


def test_the_mongodb_extra_provides_what_the_store_uses() -> None:
    """PyMongo accepts the client arguments the store passes (offline: ``connect=False``), and
    the store's categories cover PyMongo's own error classes."""
    pymongo = pytest.importorskip("pymongo")
    errors = pytest.importorskip("pymongo.errors")
    settings = mongodb_settings.resolve_mongodb(environ=LOCAL_MONGODB)
    offline = SimpleNamespace(
        MongoClient=partial(pymongo.MongoClient, connect=False), ReplaceOne=pymongo.ReplaceOne
    )
    with mongodb_store.MongoDocumentStore(settings, driver=offline) as store:
        client = store.client
        assert isinstance(client, pymongo.MongoClient)
        assert client.options.pool_options.max_pool_size == 10
        assert client.options.pool_options.metadata["application"] == {"name": "data-platform-lab"}
        assert client.write_concern.document == {"w": "majority"}
        assert client.options.retry_writes and client.options.retry_reads
        assert store.database.name == "example_db"
    sanitise = mongodb_store.sanitise
    failure = errors.OperationFailure("bad auth : authentication failed", code=8000)
    assert sanitise("ping", failure).category.startswith("authentication failed")
    bulk = errors.BulkWriteError({"writeErrors": [{"index": 0, "code": 121, "errmsg": "x"}]})
    assert sanitise("bulk upsert", bulk).code == 121
    duplicate = sanitise("record acceptance", errors.DuplicateKeyError("E11000", code=11000))
    assert duplicate.category == "duplicate key"
    for unreachable in (errors.ServerSelectionTimeoutError, errors.NetworkTimeout):
        assert sanitise("ping", unreachable("x")).category.startswith("no server reachable")
    for rejected in (errors.ConfigurationError, errors.InvalidURI):
        category = sanitise("connect", rejected("x")).category
        assert category == "the connection settings were rejected by the driver"


@pytest.mark.parametrize(
    "path", sorted(PACKAGE_ROOT.rglob("__init__.py")), ids=lambda path: path.parent.name
)
def test_package_init_modules_import_nothing(path: Path) -> None:
    """Importing a category never loads a driver: ``__init__`` modules hold no imports."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert ast.get_docstring(tree)
    assert not [node for node in ast.walk(tree) if isinstance(node, ast.Import | ast.ImportFrom)]
    if path.parent != PACKAGE_ROOT:
        assert len(tree.body) == 1, "a subpackage __init__ holds its docstring only"


def test_the_storage_contract_is_core_s(tmp_path: Path) -> None:
    """The contract is re-exported, not copied: classes are identical across both packages."""
    assert local.StorageKeyError is core_store.StorageKeyError
    assert local.StoredObject is core_store.StoredObject
    assert local.BlobStore is core_store.BlobStore
    store = local.LocalBlobStore(tmp_path)
    assert isinstance(store, core_store.BlobStore)
    assert type(store.put_bytes("a.txt", b"a")) is core_store.StoredObject
    with pytest.raises(core_store.StorageKeyError):
        store.get_bytes("../a.txt")
    remote = s3.S3BlobStore(cast(Any, SimpleNamespace(put_object=dict)), "example-bucket")
    assert isinstance(remote, core_store.BlobStore)
    assert type(remote.put_bytes("a.txt", b"a")) is core_store.StoredObject
    with pytest.raises(core_store.StorageKeyError):
        remote.exists("../a.txt")


def test_the_broker_and_run_store_contracts_are_core_s() -> None:
    """The adapters implement core's protocols with core's own classes."""
    assert vars(kafka)["BrokerMessage"] is core_broker.BrokerMessage
    assert vars(run_metadata)["RunMetadata"] is core_observability.RunMetadata
    assert isinstance(object.__new__(kafka.KafkaEventBroker), core_broker.EventBroker)
    store = run_metadata.PostgresRunStore(cast(Any, SimpleNamespace()))
    assert isinstance(store, core_metadata.RunStore)


def test_the_provider_model_and_extension_point_are_core_s() -> None:
    """The registry and the profiles use core's provider model and extension point, not copies."""
    for name in ("Assessment", "Capability", "Evidence", "Measurement", "Provider"):
        assert vars(provider_registry)[name] is getattr(core_providers, name), name
    assert vars(provider_registry)["RegistryError"] is core_extensions.RegistryError
    assert type(provider_registry.REGISTRATIONS) is core_extensions.ExtensionPoint
    assert all(type(item) is core_providers.Provider for item in documented.PROFILES.values())
    for item in documented.PROFILES.values():
        assert all(type(quota) is core_providers.Quota for quota in item.quotas)


def test_motherduck_capabilities_and_quota_use_core_s_provider_model() -> None:
    """Probes, reports and figures use core's model and the registry's lookup, not copies."""
    assert vars(motherduck_capabilities)["Capability"] is core_providers.Capability
    assert vars(motherduck_capabilities)["provider"] is provider_registry.provider
    assert vars(motherduck_capabilities)["vector"] is vector
    for name in ("Basis", "Measurement"):
        assert vars(motherduck_quota)[name] is getattr(core_providers, name), name
    for module in (motherduck_capabilities, motherduck_quota):
        assert vars(module)["PROVIDER_ID"] == motherduck_settings.PROVIDER_ID == "motherduck"
    assert motherduck_capabilities.VECTOR_SEED == "dpl-probe"


def test_the_motherduck_cli_uses_core_the_registry_and_the_shared_support() -> None:
    """Nothing is copied: the gate and errors are core's, the assessment the registry's."""
    assert vars(cli_motherduck)["assess"] is provider_registry.assess
    for name in ("Action", "gate"):
        assert vars(cli_motherduck)[name] is getattr(core_providers, name), name
    assert vars(cli_motherduck)["Rejected"] is core_errors.Rejected
    assert vars(cli_motherduck)["PublicationError"] is core_tables.PublicationError
    assert vars(cli_motherduck)["support"] is cli_support
    for name in ("pinned_source", "emit", "add_pin_arguments", "is_large"):
        assert vars(cli_motherduck)[name] is getattr(cli_support, name), name
    assert "DEFAULT_CACHE" not in vars(cli_motherduck)  # read from ``support`` by each parser
    for name in ("AnalyticalEngine", "AnalyticalError", "Policy"):
        assert vars(cli_motherduck)[name] is getattr(analytical_engine, name), name
    assert vars(cli_motherduck)["capabilities"] is motherduck_capabilities
    assert vars(cli_motherduck)["quota"] is motherduck_quota
    assert vars(cli_motherduck)["TablePlan"] is motherduck_publication.TablePlan
    assert vars(cli_motherduck)["MotherDuckSettings"] is motherduck_settings.MotherDuckSettings
    assert vars(cli_motherduck)["PROVIDER_ID"] == motherduck_settings.PROVIDER_ID


def test_the_publication_contract_is_core_s() -> None:
    """The table contract is core's: the MySQL publication and the row reader re-export it."""
    for name in ("PublicationError", "SourceTable", "canonical_sha256"):
        assert getattr(mysql_publication, name) is getattr(core_tables, name)
    assert vars(parquet)["PublicationError"] is core_tables.PublicationError
    assert vars(parquet)["Row"] is core_tables.Row
    assert mysql_publication.read_parquet_rows is parquet.read_parquet_rows
    assert issubclass(mysql_client.MySQLError, RuntimeError)


def test_the_tidb_modules_use_core_the_registry_and_the_mysql_client() -> None:
    """Nothing is copied: the provider model and dotenv are core's, the lookup the registry's."""
    assert vars(tidb_capabilities)["provider"] is provider_registry.provider
    assert vars(tidb_capabilities)["Capability"] is core_providers.Capability
    assert vars(tidb_quota)["Measurement"] is core_providers.Measurement
    assert vars(tidb_quota)["Basis"] is core_providers.Basis
    assert vars(tidb_identities)["read_dotenv"] is core_dotenv.read_dotenv
    assert vars(tidb_identities)["set_dotenv_values"] is core_dotenv.set_dotenv_values
    for module in (tidb_capabilities, tidb_identities, tidb_quota):
        assert vars(module)["MySQLError"] is mysql_client.MySQLError
        assert vars(module)["MySQLClient"] is mysql_client.MySQLClient
    assert vars(tidb_capabilities)["vector"] is tidb_vector
    assert vars(tidb_quota)["PROVIDER_ID"] == tidb.PROVIDER_ID == "tidb-starter"
    for name in ("synthetic_vectors", "cosine_distance", "l2_distance", "nearest", "Vector"):
        assert getattr(tidb_vector, name) is getattr(provider_neutral_vector, name), name


def test_the_cli_modules_use_core_the_registry_and_the_shared_support() -> None:
    """Nothing is copied: the model and refusal are core's, lookups the registry's."""
    assert vars(cli_support)["Rejected"] is core_errors.Rejected
    assert vars(cli_support)["SourceTable"] is core_tables.SourceTable
    for name in ("PROVIDERS", "assess", "providers_for"):
        assert vars(cli_config)[name] is getattr(provider_registry, name), name
    for name in ("Basis", "Capability", "Measurement"):
        assert vars(cli_config)[name] is getattr(core_providers, name), name
    assert vars(cli_tidb)["assess"] is provider_registry.assess
    assert vars(cli_tidb)["Action"] is core_providers.Action
    assert vars(cli_tidb)["gate"] is core_providers.gate
    assert vars(cli_tidb)["Rejected"] is core_errors.Rejected
    assert vars(cli_tidb)["_source"] is cli_support.pinned_source
    assert vars(cli_tidb)["_emit"] is cli_support.emit
    assert vars(cli_tidb)["_pins"] is cli_support.add_pin_arguments
    assert vars(cli_tidb)["MySQLError"] is mysql_client.MySQLError
    assert vars(cli_tidb)["resolve_tidb"] is tidb.resolve_tidb
    assert vars(cli_tidb)["quota"] is tidb_quota
    assert vars(cli_tidb)["identities"] is tidb_identities
    assert vars(cli_tidb)["capabilities"] is tidb_capabilities


def test_the_google_cli_and_runtime_use_core_the_registry_and_the_google_modules() -> None:
    """Nothing is copied: the gate, refusal and errors are core's, the adapters the package's."""
    assert vars(cli_google)["assess"] is provider_registry.assess
    for name in ("Action", "Measurement", "gate"):
        assert vars(cli_google)[name] is getattr(core_providers, name), name
    for name in ("EXIT_REJECTED", "Rejected", "add_pin_arguments", "emit", "is_large"):
        assert vars(cli_google)[name] is getattr(cli_support, name), name
    assert vars(cli_google)["Rejected"] is core_errors.Rejected
    assert vars(cli_google)["pinned_source"] is cli_support.pinned_source
    for name in ("Hooks", "Session", "run"):
        assert vars(cli_google)[name] is getattr(cli_google_runtime, name), name
    assert vars(cli_google)["capabilities"] is google_capabilities
    assert vars(cli_google)["quota"] is google_quota
    assert vars(cli_google)["bq_publication"] is google_publication
    assert vars(cli_google)["publish_documents"] is publication.publish
    assert vars(cli_google)["read_project"] is google_project.read_project
    assert vars(cli_google)["resolve_project"] is google_settings.resolve_project
    assert vars(cli_google_runtime)["ConfigurationError"] is core_config_errors.ConfigurationError
    assert vars(cli_google_runtime)["PublicationError"] is core_tables.PublicationError
    assert vars(cli_google_runtime)["Rejected"] is core_errors.Rejected
    assert vars(cli_google_runtime)["GcpError"] is GcpError
    assert vars(cli_google_runtime)["load_credentials"] is google_auth.load_credentials
    assert vars(cli_google_runtime)["default_transport"] is google_auth.session_transport
    assert vars(cli_google_runtime)["enforce_billing"] is google_project.enforce_billing
    assert vars(cli_google_runtime)["bigquery"] is google_bigquery
    assert vars(cli_google_runtime)["firestore"] is google_firestore


def test_the_document_contract_and_table_are_core_s() -> None:
    """Publication uses core's contract, table and error, not copies; the store its ledger."""
    assert vars(publication)["DocumentContract"] is core_contracts.DocumentContract
    for name in ("PublicationError", "SourceTable", "canonical_sha256"):
        assert vars(publication)[name] is getattr(core_tables, name), name
    assert vars(mongodb_store)["LEDGER"] == publication.LEDGER == "dpl_publications"
    assert vars(mongodb_store)["MongoSettings"] is mongodb_settings.MongoSettings
    assert vars(mongodb_atlas)["AtlasApiSettings"] is mongodb_settings.AtlasApiSettings


def test_the_capability_and_quota_modules_use_the_registry_core_and_the_store() -> None:
    """Probes read the registry and measure with core's model through the store, not copies."""
    assert vars(mongodb_capabilities)["provider"] is provider_registry.provider
    assert vars(mongodb_capabilities)["Capability"] is core_providers.Capability
    assert vars(mongodb_capabilities)["vector"] is vector
    for name in ("MongoDocumentStore", "MongoStoreError", "guard"):
        assert vars(mongodb_capabilities)[name] is getattr(mongodb_store, name), name
    assert vars(mongodb_quota)["Measurement"] is core_providers.Measurement
    assert vars(mongodb_quota)["Basis"] is core_providers.Basis
    assert vars(mongodb_quota)["search_index_total"] is mongodb_capabilities.search_index_total
    for name in ("MongoDocumentStore", "MongoStoreError"):
        assert vars(mongodb_quota)[name] is getattr(mongodb_store, name), name
    assert vars(mongodb_quota)["PROVIDER_ID"] == mongodb_settings.PROVIDER_ID == "mongodb-atlas"


def test_the_mongodb_cli_uses_core_the_registry_and_the_document_modules() -> None:
    """Nothing is copied: the CLI drives this package's store, Atlas client and publication."""
    assert vars(cli_mongodb)["assess"] is provider_registry.assess
    assert vars(cli_mongodb)["Action"] is core_providers.Action
    assert vars(cli_mongodb)["gate"] is core_providers.gate
    assert vars(cli_mongodb)["Rejected"] is core_errors.Rejected
    assert vars(cli_mongodb)["PublicationError"] is core_tables.PublicationError
    for name in ("emit", "add_pin_arguments", "pinned_source", "is_large"):
        assert vars(cli_mongodb)[name] is getattr(cli_support, name), name
    for name in ("EXIT_CONFIGURATION", "EXIT_DATABASE", "EXIT_REJECTED"):
        assert vars(cli_mongodb)[name] is getattr(cli_support, name), name
    for name in ("MongoDocumentStore", "MongoStoreError"):
        assert vars(cli_mongodb)[name] is getattr(mongodb_store, name), name
    for name in (
        "AtlasApi",
        "AtlasApiError",
        "TierRejected",
        "require_free_tier",
        "runner_address",
        "urllib_transport",
    ):
        assert vars(cli_mongodb)[name] is getattr(mongodb_atlas, name), name
    for name in ("MongoSettings", "resolve_mongodb", "resolve_atlas_api"):
        assert vars(cli_mongodb)[name] is getattr(mongodb_settings, name), name
    for name in ("DocumentPlan", "publish", "verify"):
        assert vars(cli_mongodb)[name] is getattr(publication, name), name
    assert vars(cli_mongodb)["capabilities"] is mongodb_capabilities
    assert vars(cli_mongodb)["quota"] is mongodb_quota


def test_every_module_imports_without_the_duckdb_and_motherduck_extras() -> None:
    """Without DuckDB and pyarrow every module imports, and the engine names DuckDB."""
    result = _run(
        f"""
        import importlib, sys
        sys.modules["duckdb"] = None  # as if neither extra were installed
        sys.modules["pyarrow"] = None
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from data_platform_connectors.analytical.engine import AnalyticalEngine, AnalyticalError
        try:
            AnalyticalEngine.local().query("SELECT 1")
        except AnalyticalError as error:
            assert str(error) == {MISSING_DUCKDB!r}, str(error)
        else:
            raise AssertionError("queried without DuckDB")
        """
    )
    assert result.returncode == 0, result.stderr


def test_missing_duckdb_is_the_lab_s_analytical_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not a DependencyError: the lab's sanitised error, raised before any connection."""
    monkeypatch.setitem(sys.modules, "duckdb", None)
    for engine in (
        analytical_engine.AnalyticalEngine.local(),
        analytical_engine.AnalyticalEngine(
            analytical_engine.Policy.HYBRID, analytical_engine.local_connector()
        ),
    ):
        with pytest.raises(analytical_engine.AnalyticalError) as error:
            engine.query("SELECT 1")
        assert str(error.value) == MISSING_DUCKDB
        assert error.value.policy is analytical_engine.Policy.LOCAL
        assert error.value.__cause__ is None and error.value.__suppress_context__


def test_missing_pyarrow_fails_only_when_a_publication_builds_its_arrow_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Plans need no driver; the Arrow table imports pyarrow, as the lab does (no wrapper)."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    source = SourceTable(
        dataset_id="example.table",
        name="example_table",
        columns=(("id", "BIGINT"),),
        keys=("id",),
        catalog_sha256="c" * 64,
        parquet_sha256="d" * 64,
        rows=((1,),),
    )
    plan = motherduck_publication.TablePlan.build(source, "example_db", "main")
    assert plan.table == "example_table__dddddddddddd"
    with pytest.raises(ModuleNotFoundError, match="pyarrow"):
        plan.arrow_table()


def test_missing_pyarrow_fails_only_when_the_hybrid_join_is_probed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other probes need no pyarrow; the join imports it, as the lab does (no wrapper)."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)

    def never() -> Any:
        raise AssertionError("no connection may be opened")

    settings = motherduck_settings.MotherDuckSettings(
        Secret("example-token"), "example_db", "main", None, {}
    )
    probes = motherduck_capabilities.Probes(
        settings,
        analytical_engine.AnalyticalEngine(analytical_engine.Policy.REMOTE, never),
        analytical_engine.AnalyticalEngine(analytical_engine.Policy.HYBRID, never),
    )
    with pytest.raises(ModuleNotFoundError, match="pyarrow"):
        probes.hybrid_join()


def test_the_duckdb_extra_provides_a_version_motherduck_accepts() -> None:
    """DuckDB 2.x from 2.0.1; the local engine runs offline with its configuration locked."""
    duckdb = pytest.importorskip("duckdb")
    version = tuple(int(part) for part in duckdb.__version__.split(".")[:3])
    assert (2, 0, 1) <= version < (3,)
    with analytical_engine.AnalyticalEngine.local() as engine:
        assert engine.scalar("SELECT current_setting('lock_configuration')") is True
        assert engine.scalar("SELECT current_setting('allow_community_extensions')") is False


def test_the_motherduck_extra_provides_the_arrow_types_publication_uses() -> None:
    pyarrow = pytest.importorskip("pyarrow")
    for name in motherduck_publication._TYPES.values():
        assert callable(getattr(pyarrow, name, None)), name


def test_the_distribution_offers_the_google_extras() -> None:
    """The lab's constraints: google-auth in every Google extra, plus one client library each,
    and ``gcp`` with BigQuery and Firestore; the bigquery and gcp extras add pyarrow, which
    ``BigQueryAdapter.arrow`` and the BigQuery publication's Parquet need."""
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    google = sorted(item for item in requirements if item.startswith("google-"))
    assert [item.split(" ; ")[0] for item in google] == [
        "google-auth (>=2.40,<3.0)",
        "google-cloud-bigquery (>=3.30,<4.0)",
        "google-cloud-firestore (>=2.20,<3.0)",
        "google-cloud-pubsub (>=2.28,<3.0)",
        "google-cloud-storage (>=2.19,<4.0)",
    ]
    markers = [set(item.split(" ; ")[1].split(" or ")) for item in google]
    assert markers == [
        {f'extra == "{name}"' for name in ("bigquery", "firestore", "gcp", "gcs", "pubsub")},
        {'extra == "bigquery"', 'extra == "gcp"'},
        {'extra == "firestore"', 'extra == "gcp"'},
        {'extra == "pubsub"'},
        {'extra == "gcs"'},
    ]
    pyarrow = [item for item in requirements if item.startswith("pyarrow")]
    assert len(pyarrow) == 1 and pyarrow[0].startswith("pyarrow (>=17.0.0) ; ")
    assert {'extra == "bigquery"', 'extra == "gcp"'} <= set(
        pyarrow[0].split(" ; ", 1)[1].split(" or ")
    )


def test_every_module_imports_without_the_google_extras() -> None:
    """Without google-auth or any client library every module imports, and each factory that
    needs one names the extra."""
    result = _run(
        f"""
        import importlib, sys
        sys.modules["google"] = None  # as if no Google extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from data_platform_connectors.google import auth, bigquery, firestore, pubsub, storage
        from data_platform_connectors.google.errors import GcpError
        from data_platform_connectors.google.settings import (
            BigQuerySettings,
            FirestoreSettings,
            GcpProject,
        )

        project = GcpProject("example-project-1", "123456789012", "adc", False)
        settings = BigQuerySettings(project, "example_dataset", "US", "sandbox", 10485760)
        database = FirestoreSettings(project, "(default)", "nam5")
        adc = auth.AdcCredentials(None, auth.CredentialKind.USER, None)
        missing = {MISSING_GOOGLE!r}
        for build, extra in (
            (lambda: bigquery.default_client(settings, adc), "bigquery"),
            (lambda: bigquery.BigQueryAdapter(settings).query("SELECT 1"), "bigquery"),
            (lambda: firestore.default_client(database, adc), "firestore"),
            (lambda: firestore.FirestoreAdapter(database).count("c"), "firestore"),
            (lambda: storage.default_client(project, adc), "gcs"),
            (lambda: pubsub.default_clients(adc), "pubsub"),
            (lambda: auth.load_credentials(project), "google-auth"),
            (auth.default_request, "google-auth"),
            (lambda: auth.session_transport(adc), "google-auth"),
        ):
            try:
                build()
            except GcpError as error:
                assert missing[extra] in str(error), str(error)
            else:
                raise AssertionError(f"built without the {{extra}} extra")
        """
    )
    assert result.returncode == 0, result.stderr


def test_a_missing_google_library_names_its_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    """The error is fixed text, raised from None: the ImportError is not chained."""
    for library in (
        "google.auth",
        "google.auth.transport.requests",
        "google.cloud.bigquery",
        "google.cloud.firestore",
        "google.cloud.storage",
        "google.cloud.pubsub_v1",
    ):
        monkeypatch.setitem(sys.modules, library, None)
    project = google_settings.GcpProject("example-project-1", "123456789012", "adc", False)
    settings = google_settings.BigQuerySettings(
        project, "example_dataset", "US", "sandbox", 10_485_760
    )
    database = google_settings.FirestoreSettings(project, "(default)", "nam5")
    adc = google_auth.AdcCredentials(None, google_auth.CredentialKind.USER, None)
    for build, extra in (
        (partial(google_bigquery.default_client, settings, adc), "bigquery"),
        (partial(google_firestore.default_client, database, adc), "firestore"),
        (partial(google_storage.default_client, project, adc), "gcs"),
        (partial(google_pubsub.default_clients, adc), "pubsub"),
        (partial(google_auth.load_credentials, project), "google-auth"),
        (google_auth.default_request, "google-auth"),
        (partial(google_auth.session_transport, adc), "google-auth"),
    ):
        with pytest.raises(GcpError, match=re.escape(MISSING_GOOGLE[extra])) as error:
            build()
        assert error.value.__cause__ is None and error.value.__suppress_context__


def test_the_google_adapters_use_core_s_contracts() -> None:
    """Cloud Storage is core's BlobStore and Pub/Sub core's EventBroker, with core's classes."""
    assert vars(google_storage)["StoredObject"] is core_store.StoredObject
    assert vars(google_pubsub)["BrokerMessage"] is core_broker.BrokerMessage
    client = SimpleNamespace(bucket=lambda name: SimpleNamespace(blob=None))
    store = google_storage.GcsBlobStore(client, "example-bucket")
    assert isinstance(store, core_store.BlobStore)
    with pytest.raises(core_store.StorageKeyError):
        store.exists("../a.txt")
    broker = google_pubsub.PubSubEventBroker("example-project-1", None, None)
    assert isinstance(broker, core_broker.EventBroker)


def test_a_bigquery_publication_needs_pyarrow_only_for_its_parquet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plan builds and describes itself without pyarrow; its Parquet needs it and, as in the
    lab, the import error itself comes through."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    project = google_settings.GcpProject("example-project-1", "123456789012", "adc", False)
    settings = google_settings.BigQuerySettings(
        project, "example_dataset", "US", "sandbox", 10_485_760
    )
    source = SourceTable(
        dataset_id="example.table",
        name="example_table",
        columns=(("id", "BIGINT"), ("label", "VARCHAR")),
        keys=("id",),
        catalog_sha256="c" * 64,
        parquet_sha256="d" * 64,
        rows=((1, "a"), (2, None)),
    )
    plan = google_publication.TablePlan.build(source, settings)
    assert plan.describe()["table"] == "example_table__dddddddddddd"
    with pytest.raises(ModuleNotFoundError, match="pyarrow"):
        plan.parquet_bytes()


def test_the_google_publication_capability_and_quota_modules_use_core_and_the_adapters() -> None:
    """Core's table contract and provider model, the registry's ``provider``, document
    publication's ledger, and the adapters' own classes: no copies."""
    assert vars(google_publication)["PublicationError"] is core_tables.PublicationError
    assert vars(google_publication)["SourceTable"] is core_tables.SourceTable
    assert vars(google_publication)["canonical_sha256"] is core_tables.canonical_sha256
    assert issubclass(google_publication.ExpiredPublicationError, core_tables.PublicationError)
    for name in ("BigQueryAdapter", "JobInfo"):
        assert vars(google_publication)[name] is getattr(google_bigquery, name), name
    assert vars(google_publication)["FirestoreAdapter"] is google_firestore.FirestoreAdapter
    assert vars(google_capabilities)["provider"] is provider_registry.provider
    assert vars(google_capabilities)["Capability"] is core_providers.Capability
    for name in ("GcpError", "GcpPolicyError"):
        assert vars(google_capabilities)[name] is getattr(google_errors, name), name
        assert vars(google_quota)[name] is getattr(google_errors, name), name
    assert vars(google_quota)["Measurement"] is core_providers.Measurement
    assert vars(google_quota)["Basis"] is core_providers.Basis
    assert vars(google_quota)["FirestoreSettings"] is google_settings.FirestoreSettings
    assert vars(google_quota)["estimated_storage"] is google_firestore.estimated_storage
    assert vars(google_quota)["LEDGER"] == publication.LEDGER == "dpl_publications"
    assert vars(google_firestore)["Document"] is publication.Document
    assert vars(google_firestore)["FirestoreSettings"] is google_settings.FirestoreSettings
    assert issubclass(google_firestore.PartialWriteError, google_errors.GcpError)
    assert issubclass(google_firestore.DocumentRejectedError, google_errors.GcpPolicyError)
