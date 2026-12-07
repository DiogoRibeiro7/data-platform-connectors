"""Connectors import the standard library, core, DataExcept and their drivers, nothing else.

Every module under ``src/data_platform_connectors`` is parsed, not imported, so an import inside
a function, under ``TYPE_CHECKING``, behind ``try`` or through ``importlib`` is checked as well.
Each driver or SDK is allowed only in the modules of its optional extra, and every other
third-party package is refused, as is any package added later without changing this test. The
higher platform packages (lakehouse, access, pipelines), the lab and the private deployment
repository are therefore refused, and so are relative imports: the lab's compatibility shims
require every import here to be absolute.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

PACKAGE = "data_platform_connectors"
SOURCE_ROOT = Path(__file__).resolve().parents[1] / "src" / PACKAGE
ALLOWED = frozenset({PACKAGE, "data_platform_core", "dataexcept"})
"""Top-level packages every module may import, besides the standard library."""
OPTIONAL_IMPORTS = {
    "boto3": frozenset({f"{PACKAGE}.object_storage.s3"}),
    "botocore": frozenset({f"{PACKAGE}.object_storage.s3"}),
    "confluent_kafka": frozenset({f"{PACKAGE}.streaming.kafka"}),
    "psycopg": frozenset({f"{PACKAGE}.relational.postgresql.run_metadata"}),
    "pyarrow": frozenset(
        {
            f"{PACKAGE}.parquet",
            f"{PACKAGE}.analytical.motherduck.publication",
            f"{PACKAGE}.analytical.motherduck.capabilities",
            f"{PACKAGE}.google.publication",
        }
    ),
    "pymysql": frozenset({f"{PACKAGE}.relational.mysql.client"}),
    "pymongo": frozenset({f"{PACKAGE}.document.mongodb.store"}),
    "duckdb": frozenset({f"{PACKAGE}.analytical.engine"}),
    "google": frozenset(
        {
            f"{PACKAGE}.google.{name}"
            for name in ("auth", "bigquery", "firestore", "storage", "pubsub")
        }
    ),
}
"""Third-party top-level packages allowed only in the named modules (optional extras)."""
REFUSED = (
    "data_platform_lab",
    "data_platform_lakehouse",
    "data_platform_access",
    "data_platform_pipelines",
    "data_platform",
)
"""Packages that must never be imported: the lab, the higher layers, the deployment repo."""
NO_EXTRA = (
    f"{PACKAGE}.relational.tidb.settings",
    f"{PACKAGE}.relational.postgresql.neon",
    f"{PACKAGE}.document.mongodb.settings",
    f"{PACKAGE}.document.publication",
    f"{PACKAGE}.analytical.motherduck.settings",
    f"{PACKAGE}.google.settings",
    f"{PACKAGE}.google.errors",
    f"{PACKAGE}.relational.mysql.types",
    f"{PACKAGE}.vector",
    f"{PACKAGE}.providers.registry",
    f"{PACKAGE}.providers.documented",
    f"{PACKAGE}.cli.support",
)
"""Settings, helper and provider modules that need no extra: the standard library and core only."""
GOOGLE_IMPORTS = {
    f"{PACKAGE}.google.auth": frozenset({"google.auth", "google.auth.transport.requests"}),
    f"{PACKAGE}.google.bigquery": frozenset({"google.cloud.bigquery"}),
    f"{PACKAGE}.google.firestore": frozenset({"google.cloud.firestore"}),
    f"{PACKAGE}.google.storage": frozenset({"google.cloud.storage"}),
    f"{PACKAGE}.google.pubsub": frozenset({"google.cloud.pubsub_v1"}),
    f"{PACKAGE}.google.errors": frozenset(),
    f"{PACKAGE}.google.project": frozenset(),
    f"{PACKAGE}.google.publication": frozenset(),
    f"{PACKAGE}.google.capabilities": frozenset(),
    f"{PACKAGE}.google.quota": frozenset(),
}
"""The Google packages each Google module imports, by full name: its own extra's library only."""


def _module_name(path: Path) -> str:
    parts = path.relative_to(SOURCE_ROOT.parent).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _imported_names(tree: ast.AST) -> list[tuple[int, str]]:
    """Return ``(line, module name)`` for every import, including dynamic and relative ones."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend((node.lineno, alias.name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                found.append((node.lineno, "." * node.level + (node.module or "")))
            elif node.module is not None:
                found.append((node.lineno, node.module))
        elif isinstance(node, ast.Call) and node.args:
            function = node.func
            name = (
                function.attr
                if isinstance(function, ast.Attribute)
                else function.id
                if isinstance(function, ast.Name)
                else None
            )
            target = node.args[0]
            if name in {"import_module", "__import__"}:
                if isinstance(target, ast.Constant) and isinstance(target.value, str):
                    found.append((node.lineno, target.value))
                else:
                    found.append((node.lineno, "<dynamic import>"))
    return found


def violations(source: str, module: str) -> list[str]:
    """Describe every import in ``source`` (the text of ``module``) that connectors may not make."""
    problems: list[str] = []
    for line, name in _imported_names(ast.parse(source)):
        if name.startswith("."):
            problems.append(f"{module}:{line} uses a relative import ({name})")
            continue
        top = name.split(".", 1)[0]
        if top in ALLOWED or top in sys.stdlib_module_names:
            continue
        if module in OPTIONAL_IMPORTS.get(top, frozenset()):
            continue
        problems.append(f"{module}:{line} imports {name}")
    return problems


def _sources() -> list[Path]:
    return sorted(SOURCE_ROOT.rglob("*.py"))


def test_the_scan_sees_the_whole_package() -> None:
    modules = {_module_name(path) for path in _sources()}
    assert {
        PACKAGE,
        f"{PACKAGE}.object_storage",
        f"{PACKAGE}.object_storage.local",
        f"{PACKAGE}.object_storage.r2",
        f"{PACKAGE}.object_storage.roles",
        f"{PACKAGE}.object_storage.s3",
        f"{PACKAGE}.object_storage.selection",
        f"{PACKAGE}.relational",
        f"{PACKAGE}.relational.postgresql",
        f"{PACKAGE}.relational.postgresql.run_metadata",
        f"{PACKAGE}.relational.tidb",
        f"{PACKAGE}.document",
        f"{PACKAGE}.document.mongodb",
        f"{PACKAGE}.document.mongodb.store",
        f"{PACKAGE}.document.mongodb.atlas",
        f"{PACKAGE}.document.mongodb.capabilities",
        f"{PACKAGE}.document.mongodb.quota",
        f"{PACKAGE}.cli.mongodb",
        f"{PACKAGE}.analytical",
        f"{PACKAGE}.analytical.motherduck",
        f"{PACKAGE}.analytical.engine",
        f"{PACKAGE}.analytical.motherduck.account",
        f"{PACKAGE}.analytical.motherduck.publication",
        f"{PACKAGE}.analytical.motherduck.capabilities",
        f"{PACKAGE}.analytical.motherduck.quota",
        f"{PACKAGE}.cli.motherduck",
        f"{PACKAGE}.google",
        f"{PACKAGE}.google.auth",
        f"{PACKAGE}.google.bigquery",
        f"{PACKAGE}.google.project",
        f"{PACKAGE}.google.pubsub",
        f"{PACKAGE}.google.storage",
        f"{PACKAGE}.google.firestore",
        f"{PACKAGE}.google.publication",
        f"{PACKAGE}.google.capabilities",
        f"{PACKAGE}.google.quota",
        f"{PACKAGE}.streaming",
        f"{PACKAGE}.streaming.kafka",
        f"{PACKAGE}.providers",
        f"{PACKAGE}.parquet",
        f"{PACKAGE}.relational.mysql",
        f"{PACKAGE}.relational.mysql.client",
        f"{PACKAGE}.relational.mysql.publication",
        f"{PACKAGE}.relational.tidb.vector",
        f"{PACKAGE}.relational.tidb.identities",
        f"{PACKAGE}.relational.tidb.capabilities",
        f"{PACKAGE}.relational.tidb.quota",
        f"{PACKAGE}.cli",
        f"{PACKAGE}.cli.config",
        f"{PACKAGE}.cli.tidb",
        f"{PACKAGE}.cli.google",
        f"{PACKAGE}.cli.google_runtime",
        *NO_EXTRA,
    } <= modules


def test_the_scan_sees_the_dynamic_boto3_import() -> None:
    source = (SOURCE_ROOT / "object_storage" / "s3.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert {"boto3", "botocore.config", "dataexcept"} <= names


@pytest.mark.parametrize(
    ("path", "driver"),
    [
        (("streaming", "kafka.py"), "confluent_kafka"),
        (("relational", "postgresql", "run_metadata.py"), "psycopg"),
    ],
)
def test_the_scan_sees_the_dynamic_kafka_and_psycopg_imports(
    path: tuple[str, ...], driver: str
) -> None:
    source = SOURCE_ROOT.joinpath(*path).read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert {driver, "dataexcept", "data_platform_core"} <= {name.split(".")[0] for name in names}


@pytest.mark.parametrize(
    ("path", "driver", "imports"),
    [
        (("parquet.py",), "pyarrow.parquet", {"data_platform_core.tables"}),
        (
            ("relational", "mysql", "client.py"),
            "pymysql",
            {"data_platform_connectors.relational.tidb.settings"},
        ),
    ],
)
def test_the_scan_sees_the_dynamic_pyarrow_and_pymysql_imports(
    path: tuple[str, ...], driver: str, imports: set[str]
) -> None:
    source = SOURCE_ROOT.joinpath(*path).read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert {driver, *imports} <= names


def test_the_mysql_publication_imports_no_driver() -> None:
    """It reaches PyMySQL through the client and pyarrow through ``parquet``, never directly."""
    source = (SOURCE_ROOT / "relational" / "mysql" / "publication.py").read_text(encoding="utf-8")
    tops = {name.split(".", 1)[0] for _, name in _imported_names(ast.parse(source))}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)


def test_the_scan_sees_the_dynamic_pymongo_import() -> None:
    source = (SOURCE_ROOT / "document" / "mongodb" / "store.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert {
        "pymongo",
        f"{PACKAGE}.document.mongodb.settings",
        f"{PACKAGE}.document.publication",
    } <= names


def test_the_atlas_client_imports_no_driver() -> None:
    """It speaks HTTP through ``urllib``: no client library, so it needs no extra either."""
    source = (SOURCE_ROOT / "document" / "mongodb" / "atlas.py").read_text(encoding="utf-8")
    tops = {name.split(".", 1)[0] for _, name in _imported_names(ast.parse(source))}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)


@pytest.mark.parametrize("name", ["vector", "identities", "capabilities", "quota"])
def test_the_tidb_modules_import_no_driver(name: str) -> None:
    """They reach PyMySQL through the MySQL client they are given, never directly."""
    source = (SOURCE_ROOT / "relational" / "tidb" / f"{name}.py").read_text(encoding="utf-8")
    tops = {name.split(".", 1)[0] for _, name in _imported_names(ast.parse(source))}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)


@pytest.mark.parametrize("name", ["support", "config", "tidb"])
def test_the_cli_modules_import_no_driver(name: str) -> None:
    """They reach PyMySQL through the MySQL client, so importing them loads no driver."""
    source = (SOURCE_ROOT / "cli" / f"{name}.py").read_text(encoding="utf-8")
    tops = {name.split(".", 1)[0] for _, name in _imported_names(ast.parse(source))}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)


@pytest.mark.parametrize("name", ["google", "google_runtime"])
def test_the_google_cli_modules_import_no_client_library(name: str) -> None:
    """They reach Google Cloud and pyarrow through the ``google`` modules, never directly."""
    source = (SOURCE_ROOT / "cli" / f"{name}.py").read_text(encoding="utf-8")
    tops = {name.split(".", 1)[0] for _, name in _imported_names(ast.parse(source))}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)


@pytest.mark.parametrize("name", ["capabilities", "quota"])
def test_the_mongodb_capability_and_quota_modules_import_no_driver(name: str) -> None:
    """They reach PyMongo through the document store they are given, never directly."""
    source = (SOURCE_ROOT / "document" / "mongodb" / f"{name}.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    tops = {name.split(".", 1)[0] for name in names}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)
    assert f"{PACKAGE}.document.mongodb.store" in names


def test_the_mongodb_cli_imports_no_driver() -> None:
    """It reaches PyMongo through the document store and Atlas through ``urllib``."""
    source = (SOURCE_ROOT / "cli" / "mongodb.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    tops = {name.split(".", 1)[0] for name in names}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)
    assert f"{PACKAGE}.document.mongodb.store" in names


@pytest.mark.parametrize("name", ["capabilities", "quota"])
def test_the_google_capability_and_quota_modules_import_no_client_library(name: str) -> None:
    """They reach BigQuery and Firestore through the adapters they are given."""
    source = (SOURCE_ROOT / "google" / f"{name}.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    tops = {name.split(".", 1)[0] for name in names}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)
    assert {f"{PACKAGE}.google.bigquery", f"{PACKAGE}.google.firestore"} <= names


def test_the_bigquery_publication_imports_pyarrow_only() -> None:
    """It loads pyarrow to write Parquet, and reaches Google through the two adapters."""
    source = (SOURCE_ROOT / "google" / "publication.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    tops = {name.split(".", 1)[0] for name in names}
    allowed = {*sys.stdlib_module_names, "data_platform_core", PACKAGE, "pyarrow"}
    assert tops <= allowed, sorted(tops)
    assert {"pyarrow", "pyarrow.parquet", f"{PACKAGE}.google.bigquery"} <= names


def test_the_scan_sees_the_dynamic_firestore_import() -> None:
    source = (SOURCE_ROOT / "google" / "firestore.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert {"google.cloud.firestore", f"{PACKAGE}.document.publication"} <= names


@pytest.mark.parametrize("path", _sources(), ids=_module_name)
def test_module_imports_only_what_its_layer_allows(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    assert violations(source, _module_name(path)) == []


@pytest.mark.parametrize("module", NO_EXTRA)
def test_settings_vector_and_provider_modules_need_no_extra(module: str) -> None:
    """They import the standard library and core only, so no driver is ever needed for them."""
    path = SOURCE_ROOT.joinpath(*module.split(".")[1:]).with_suffix(".py")
    names = {name for _, name in _imported_names(ast.parse(path.read_text(encoding="utf-8")))}
    tops = {name.split(".", 1)[0] for name in names}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core"}, sorted(names)


@pytest.mark.parametrize("package", REFUSED)
def test_the_check_refuses_the_lab_and_higher_layers(package: str) -> None:
    for source in (
        f"import {package}\n",
        f"from {package}.config import settings\n",
        f"import importlib\nimportlib.import_module('{package}.storage')\n",
    ):
        assert violations(source, f"{PACKAGE}.object_storage.s3")


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import boto3\n", f"{PACKAGE}.object_storage.local"),
        ("from botocore.config import Config\n", f"{PACKAGE}.object_storage.roles"),
        ("import importlib\nimportlib.import_module('boto3')\n", f"{PACKAGE}.object_storage"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.object_storage.s3"),
        ("from google.cloud import storage\n", f"{PACKAGE}.object_storage.s3"),
        ("def f():\n    import psycopg\n", f"{PACKAGE}.object_storage.selection"),
        ("import pymysql\n", f"{PACKAGE}.relational.tidb.settings"),
        ("def f():\n    import psycopg\n", f"{PACKAGE}.relational.postgresql.neon"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.document.mongodb.settings"),
        ("import duckdb\n", f"{PACKAGE}.analytical.motherduck.settings"),
        ("from google.auth import default\n", f"{PACKAGE}.google.settings"),
        ("import numpy\n", f"{PACKAGE}.vector"),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import pyarrow\n", PACKAGE),
        ("__import__(name)\n", PACKAGE),
        ("from . import local\n", f"{PACKAGE}.object_storage"),
        ("from .local import normalize_key\n", f"{PACKAGE}.object_storage.s3"),
        ("import confluent_kafka\n", f"{PACKAGE}.object_storage.s3"),
        ("import psycopg\n", f"{PACKAGE}.streaming.kafka"),
        ("import boto3\n", f"{PACKAGE}.streaming.kafka"),
        ("from confluent_kafka import Producer\n", f"{PACKAGE}.streaming"),
        (
            "import importlib\nimportlib.import_module('confluent_kafka')\n",
            f"{PACKAGE}.relational.postgresql.run_metadata",
        ),
        ("from psycopg import sql\n", f"{PACKAGE}.relational.postgresql"),
        ("import psycopg\n", f"{PACKAGE}.relational"),
        ("import boto3\n", f"{PACKAGE}.providers.registry"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.providers.documented"),
        ("from .registry import PROVIDERS\n", f"{PACKAGE}.providers.documented"),
        ("import duckdb\n", f"{PACKAGE}.providers"),
        ("import pymysql\n", f"{PACKAGE}.relational.mysql.publication"),
        ("from pymysql import connect\n", f"{PACKAGE}.relational.mysql"),
        ("import pymysql\n", f"{PACKAGE}.relational.mysql.types"),
        ("import pymysql\n", f"{PACKAGE}.parquet"),
        ("import pyarrow\n", f"{PACKAGE}.relational.mysql.client"),
        (
            "import importlib\nimportlib.import_module('pyarrow.parquet')\n",
            f"{PACKAGE}.relational.mysql.publication",
        ),
        ("import pyarrow.parquet\n", f"{PACKAGE}.relational.mysql.types"),
        ("import pyarrow\n", f"{PACKAGE}.object_storage.s3"),
        ("import pymongo\n", f"{PACKAGE}.document.mongodb.atlas"),
        ("from pymongo import ReplaceOne\n", f"{PACKAGE}.document.publication"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.document.mongodb"),
        ("import importlib\nimportlib.import_module('pymongo')\n", f"{PACKAGE}.document"),
        ("import requests\n", f"{PACKAGE}.document.mongodb.atlas"),
        ("import bson\n", f"{PACKAGE}.document.mongodb.store"),
        ("import pymongo\n", f"{PACKAGE}.document.mongodb.capabilities"),
        ("from bson import ObjectId\n", f"{PACKAGE}.document.mongodb.capabilities"),
        ("from pymongo import MongoClient\n", f"{PACKAGE}.document.mongodb.quota"),
        (
            "import importlib\nimportlib.import_module('pymongo')\n",
            f"{PACKAGE}.document.mongodb.quota",
        ),
        ("import pymongo\n", f"{PACKAGE}.cli.mongodb"),
        ("from bson import ObjectId\n", f"{PACKAGE}.cli.mongodb"),
        ("import requests\n", f"{PACKAGE}.cli.mongodb"),
        ("import google.cloud.bigquery\n", f"{PACKAGE}.google.errors"),
        ("from google.auth import default\n", f"{PACKAGE}.google.project"),
        ("from google.cloud import pubsub_v1\n", f"{PACKAGE}.google"),
        ("import grpc\n", f"{PACKAGE}.google.pubsub"),
        ("import pyarrow\n", f"{PACKAGE}.google.bigquery"),
        ("import google.cloud.firestore\n", f"{PACKAGE}.google.capabilities"),
        ("from google.cloud import bigquery\n", f"{PACKAGE}.google.quota"),
        ("from google.cloud import firestore\n", f"{PACKAGE}.google.publication"),
        ("import pyarrow\n", f"{PACKAGE}.google.firestore"),
        ("import grpc\n", f"{PACKAGE}.google.firestore"),
        ("import pyarrow\n", f"{PACKAGE}.google.quota"),
        (
            "import importlib\nimportlib.import_module('pyarrow.parquet')\n",
            f"{PACKAGE}.google.capabilities",
        ),
        (
            "import importlib\nimportlib.import_module('google.cloud.storage')\n",
            f"{PACKAGE}.object_storage.s3",
        ),
        ("import pymysql\n", f"{PACKAGE}.relational.tidb.identities"),
        ("from pymysql import connect\n", f"{PACKAGE}.relational.tidb.capabilities"),
        (
            "import importlib\nimportlib.import_module('pymysql')\n",
            f"{PACKAGE}.relational.tidb.quota",
        ),
        ("import pyarrow\n", f"{PACKAGE}.relational.tidb.vector"),
        ("import pymysql\n", f"{PACKAGE}.cli.tidb"),
        ("import boto3\n", f"{PACKAGE}.cli.config"),
        ("import pyarrow\n", f"{PACKAGE}.cli.support"),
        ("import google.cloud.bigquery\n", f"{PACKAGE}.cli.google"),
        ("import pyarrow\n", f"{PACKAGE}.cli.google"),
        ("from google.auth import default\n", f"{PACKAGE}.cli.google_runtime"),
        (
            "import importlib\nimportlib.import_module('google.cloud.firestore')\n",
            f"{PACKAGE}.cli.google_runtime",
        ),
    ],
)
def test_the_check_refuses_drivers_outside_their_extra_and_relative_imports(
    source: str, module: str
) -> None:
    assert violations(source, module)


def test_the_check_allows_the_standard_library_core_dataexcept_and_the_declared_extra() -> None:
    source = (
        "from __future__ import annotations\n"
        "import json, os.path\n"
        "from collections.abc import Mapping\n"
        "from data_platform_core.config.errors import ConfigurationError\n"
        "from data_platform_connectors.object_storage.local import normalize_key\n"
        "from dataexcept import StorageError\n"
        "from importlib import import_module\n"
        "boto3 = import_module('boto3')\n"
        "config = import_module('botocore.config')\n"
    )
    assert violations(source, f"{PACKAGE}.object_storage.s3") == []


@pytest.mark.parametrize(
    ("driver", "module"),
    [
        ("confluent_kafka", f"{PACKAGE}.streaming.kafka"),
        ("psycopg", f"{PACKAGE}.relational.postgresql.run_metadata"),
        ("pyarrow.parquet", f"{PACKAGE}.parquet"),
        ("pymysql", f"{PACKAGE}.relational.mysql.client"),
        ("pymongo", f"{PACKAGE}.document.mongodb.store"),
        ("google.auth", f"{PACKAGE}.google.auth"),
        ("google.cloud.bigquery", f"{PACKAGE}.google.bigquery"),
        ("google.cloud.firestore", f"{PACKAGE}.google.firestore"),
        ("pyarrow.parquet", f"{PACKAGE}.google.publication"),
        ("google.cloud.storage", f"{PACKAGE}.google.storage"),
        ("google.cloud.pubsub_v1", f"{PACKAGE}.google.pubsub"),
    ],
)
def test_the_check_allows_each_driver_in_its_own_module(driver: str, module: str) -> None:
    source = (
        "from importlib import import_module\n"
        f"driver = import_module({driver!r})\n"
        f"from {driver} import anything\n"
        "from data_platform_core.broker.store import BrokerMessage\n"
        "from data_platform_core.observability import RunMetadata\n"
    )
    assert violations(source, module) == []


@pytest.mark.parametrize(
    ("path", "driver"),
    [
        (("analytical", "engine.py"), "duckdb"),
        (("analytical", "motherduck", "publication.py"), "pyarrow"),
        (("analytical", "motherduck", "capabilities.py"), "pyarrow"),
    ],
)
def test_the_scan_sees_the_dynamic_duckdb_and_pyarrow_imports(
    path: tuple[str, ...], driver: str
) -> None:
    source = SOURCE_ROOT.joinpath(*path).read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    assert driver in names


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import duckdb\n", f"{PACKAGE}.analytical.motherduck.account"),
        ("import duckdb\n", f"{PACKAGE}.analytical.motherduck.publication"),
        ("import duckdb\n", f"{PACKAGE}.analytical.motherduck.capabilities"),
        ("from duckdb import connect\n", f"{PACKAGE}.analytical.motherduck.quota"),
        ("import importlib\nimportlib.import_module('duckdb')\n", f"{PACKAGE}.analytical"),
        ("from duckdb import connect\n", f"{PACKAGE}.analytical.motherduck.settings"),
        ("import duckdb\n", f"{PACKAGE}.relational.postgresql.run_metadata"),
        ("import pyarrow\n", f"{PACKAGE}.analytical.engine"),
        ("import pyarrow\n", f"{PACKAGE}.analytical.motherduck.account"),
        ("import pyarrow\n", f"{PACKAGE}.analytical.motherduck.quota"),
        ("def f():\n    import pyarrow\n", f"{PACKAGE}.analytical.motherduck"),
        ("import duckdb\n", f"{PACKAGE}.cli.motherduck"),
        ("import importlib\nimportlib.import_module('duckdb')\n", f"{PACKAGE}.cli.motherduck"),
        ("import pyarrow\n", f"{PACKAGE}.cli.motherduck"),
        ("from pyarrow import parquet\n", f"{PACKAGE}.object_storage.s3"),
    ],
)
def test_the_check_refuses_duckdb_and_pyarrow_outside_their_modules(
    source: str, module: str
) -> None:
    assert violations(source, module)


def test_the_motherduck_cli_imports_no_driver() -> None:
    """It reaches DuckDB through the engine and pyarrow through the publication, never directly."""
    source = (SOURCE_ROOT / "cli" / "motherduck.py").read_text(encoding="utf-8")
    names = {name for _, name in _imported_names(ast.parse(source))}
    tops = {name.split(".", 1)[0] for name in names}
    assert tops <= {*sys.stdlib_module_names, "data_platform_core", PACKAGE}, sorted(tops)
    expected = {f"{PACKAGE}.analytical.engine", f"{PACKAGE}.analytical.motherduck.publication"}
    assert expected <= names


def test_the_check_allows_duckdb_and_pyarrow_in_their_own_modules() -> None:
    engine = "from importlib import import_module\nduckdb = import_module('duckdb')\n"
    publication = (
        "from importlib import import_module\n"
        "pa = import_module('pyarrow')\n"
        "from data_platform_core.tables import SourceTable\n"
        "from data_platform_connectors.analytical.engine import AnalyticalEngine\n"
    )
    assert violations(engine, f"{PACKAGE}.analytical.engine") == []
    assert violations(publication, f"{PACKAGE}.analytical.motherduck.publication") == []
    assert violations(publication, f"{PACKAGE}.analytical.motherduck.capabilities") == []


def _google_imports(source: str) -> set[str]:
    """The Google packages ``source`` imports, by full name."""
    names = {name for _, name in _imported_names(ast.parse(source))}
    return {name for name in names if name.split(".", 1)[0] == "google"}


@pytest.mark.parametrize("module", sorted(GOOGLE_IMPORTS))
def test_each_google_module_imports_only_its_own_client_library(module: str) -> None:
    """``google`` is one top-level package for every extra, so it is checked by full name."""
    path = SOURCE_ROOT.joinpath(*module.split(".")[1:]).with_suffix(".py")
    assert _google_imports(path.read_text(encoding="utf-8")) == GOOGLE_IMPORTS[module]


def test_only_the_google_modules_with_a_client_library_may_import_google() -> None:
    allowed = {module for module, names in GOOGLE_IMPORTS.items() if names}
    assert allowed == OPTIONAL_IMPORTS["google"]


def test_the_google_check_sees_another_service_s_library() -> None:
    source = "from importlib import import_module\nclient = import_module('google.cloud.storage')\n"
    assert _google_imports(source) == {"google.cloud.storage"}
    assert _google_imports(source) != GOOGLE_IMPORTS[f"{PACKAGE}.google.bigquery"]
