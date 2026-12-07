"""Byte-equality with data-platform-lab: document publication, the MongoDB store and the Atlas API.

A publication's collection name, document identifiers, content hash and ledger entry, the
operations the MongoDB store sends to PyMongo, and the requests the Atlas Administration API
client sends must not change when the lab starts importing these modules from here: collections
already written, ledger entries already accepted and access entries already granted depend on
them. The scenarios below drive ``document.publication``, ``document.mongodb.store`` and
``document.mongodb.atlas`` against recording stand-ins for a document sink, for the ``pymongo``
module and the server behind it, and for the HTTP transport and ``urlopen``. Each case is a log,
in order, of every call made on the stand-ins (arguments shown by ``repr``) and of what each step
returned or raised.

The same code was run against the lab's ``documents/publication.py``, ``mongodb/store.py`` and
``mongodb/atlas.py`` at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src`` with
DataExcept 1.2.0, the lab's ``tables`` and ``config/mongodb.py`` standing in for core's
``tables`` and ``document.mongodb.settings``) on Python 3.11, 3.12, 3.13 and 3.14, which agreed;
the logs it produced there are frozen in ``PUBLICATION_FROZEN``, ``STORE_FROZEN``,
``ATLAS_FROZEN`` and ``CONSTANTS_FROZEN``. Every identifier is a neutral example, and the one
password a MongoDB URI carries is recorded as ``<password>``.
"""

from __future__ import annotations

import base64
import copy
import dataclasses
import io
import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from email.message import Message
from functools import partial
from types import SimpleNamespace
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote_plus

import pytest
from data_platform_core import tables

from data_platform_connectors.document import publication
from data_platform_connectors.document.mongodb import atlas, settings, store

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"

CONNECTORS = SimpleNamespace(
    tables=tables, publication=publication, settings=settings, store=store, atlas=atlas
)
"""The modules under test. At ``SOURCE_COMMIT`` the lab's ``tables``, ``documents.publication``,
``config.mongodb``, ``mongodb.store`` and ``mongodb.atlas`` took their places."""


# Recording ---------------------------------------------------------------------------------


class _Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _shown(value: Any) -> str:
    """``repr``, except for objects without one of their own (no memory addresses)."""
    shown = repr(value)
    return f"<{type(value).__name__}>" if shown == object.__repr__(value) else shown


_ERROR_FIELDS = ("operation", "category", "code", "status", "error_code")


class _Log:
    """Records every call made on a stand-in, and every outcome, in order, as strings.

    ``failures`` maps a method name to the exception its next call raises.
    """

    def __init__(self) -> None:
        self.log: list[str] = []
        self.failures: dict[str, Exception] = {}

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [_shown(item) for item in args]
        shown += [f"{key}={_shown(item)}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")
        failure = self.failures.pop(name.rsplit(".", 1)[-1], None)
        if failure is not None:
            raise failure

    def step(self, function: Callable[[], Any]) -> Any:
        """Run ``function`` and log what it returned or raised; ``None`` if it raised."""
        try:
            result = function()
        except Exception as error:
            text = f"raised {type(error).__name__}: {error}"
            fields = {key: getattr(error, key) for key in _ERROR_FIELDS if hasattr(error, key)}
            if fields:
                text += f" {fields!r}"
            if error.__cause__ is not None:
                text += f" (from {type(error.__cause__).__name__})"
            elif error.__suppress_context__:
                text += " (context suppressed)"
            self.log.append(text)
            return None
        self.log.append(f"returned {_shown(result)}")
        return result

    def importer(self, provided: object | None) -> Callable[..., Any]:
        """A replacement for the module global ``import_module`` that returns ``provided``."""

        def import_module(*args: Any, **kwargs: Any) -> Any:
            self.record("import_module", *args, **kwargs)
            if provided is None:
                raise ModuleNotFoundError(f"No module named {args[0]!r}")
            return provided

        return import_module


@contextmanager
def _patched(module: Any, name: str, replacement: Any) -> Iterator[None]:
    original = getattr(module, name)
    setattr(module, name, replacement)
    try:
        yield
    finally:
        setattr(module, name, original)


def _error(name: str, message: str, **attributes: Any) -> Exception:
    """An exception of a class named like a PyMongo error, with ``attributes`` set on it."""
    error: Exception = type(name, (Exception,), {})(message)
    for key, value in attributes.items():
        setattr(error, key, value)
    return error


def _json(value: object) -> bytes:
    return json.dumps(value).encode("utf-8")


# Pinned tables -----------------------------------------------------------------------------

CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
OTHER_PARQUET = "fedcba9876543210" * 4


def _sources(m: Any) -> dict[str, Any]:
    table = m.tables.SourceTable
    return {
        "economy": table(
            dataset_id="example.country_year",
            name="country_year",
            columns=(
                ("country_iso3", "VARCHAR"),
                ("year", "SMALLINT"),
                ("gdp", "DOUBLE"),
                ("observed", "DATE"),
                ("recession", "BOOLEAN"),
            ),
            keys=("country_iso3", "year"),
            catalog_sha256=CATALOG,
            parquet_sha256=PARQUET,
            rows=(
                ("PRT", 2020, 1.5, date(2020, 12, 31), True),
                ("PRT", 2021, None, date(2021, 12, 31), False),
                ("ESP", 2020, -0.25, None, None),
            ),
        ),
        "events": table(
            dataset_id="example-registry.daily_events_v2",
            name="daily_events",
            columns=(
                ("day", "DATE"),
                ("code", "VARCHAR"),
                ("count", "INTEGER"),
                ("total", "BIGINT"),
                ("seen_at", "TIMESTAMP"),
                ("ratio", "DOUBLE"),
            ),
            keys=("day", "code"),
            catalog_sha256=CATALOG,
            parquet_sha256=OTHER_PARQUET,
            rows=(
                (
                    date(2024, 2, 29),
                    'quote " and \\ backslash',
                    1,
                    2**40,
                    datetime(2024, 2, 29, 23, 59, 59, 999999),
                    0.1,
                ),
                (date(2024, 3, 1), "Zürich/€", -(2**31), -(2**53), datetime(2024, 3, 1), 1e-300),
                (date(2024, 3, 1), "tab\tnewline\n", 2**31 - 1, 0, None, None),
            ),
        ),
        "empty": table(
            dataset_id="example.empty_table",
            name="empty_table",
            columns=(("id", "INTEGER"),),
            keys=("id",),
            catalog_sha256=CATALOG,
            parquet_sha256=PARQUET,
            rows=(),
        ),
    }


def _invalid_sources(m: Any) -> dict[str, Any]:
    economy = _sources(m)["economy"]
    return {
        "duplicate-keys": dataclasses.replace(economy, rows=(*economy.rows, economy.rows[0])),
        "null-key": dataclasses.replace(economy, rows=((None, 2020, 1.0, None, None),)),
        "not-a-smallint": dataclasses.replace(economy, rows=(("PRT", "2020", 1.0, None, None),)),
        "short-row": dataclasses.replace(economy, rows=(("PRT", 2020),)),
        "unmapped-type": dataclasses.replace(
            economy, columns=(*economy.columns[:4], ("recession", "INTERVAL"))
        ),
        "identical-identifiers": m.tables.SourceTable(
            "example.nan_keys",
            "nan_keys",
            (("x", "DOUBLE"),),
            ("x",),
            CATALOG,
            PARQUET,
            ((float("nan"),), (float("nan"),)),
        ),
    }


def _plan_report(plan: Any) -> dict[str, object]:
    return {
        "describe": plan.describe(),
        "ledger_id": plan.ledger_id,
        "documents": list(plan.documents),
        "json_schema": plan.contract.json_schema(),
    }


# Publication against a recording sink --------------------------------------------------------


@dataclasses.dataclass
class _SinkState:
    """What a document store holds; a writer and a reader share it, like two sessions."""

    collections: dict[str, dict[str, dict[str, object]]] = dataclasses.field(default_factory=dict)
    validators: dict[str, dict[str, object]] = dataclasses.field(default_factory=dict)
    ledger: dict[str, dict[str, object]] = dataclasses.field(default_factory=dict)
    extra_count: int = 0
    tamper: Callable[[list[dict[str, object]]], None] | None = None
    reader_ledger: Callable[[dict[str, object] | None], dict[str, object] | None] | None = None


class _Sink:
    """An in-memory document sink that records every call publication makes on it."""

    schema_enforcement: str

    def __init__(
        self, label: str, state: _SinkState, log: _Log, enforcement: str | None = None
    ) -> None:
        self.label, self.state, self.recorder = label, state, log
        if enforcement is not None:
            self.schema_enforcement = enforcement

    def _record(self, name: str, *args: Any) -> None:
        self.recorder.record(f"{self.label}.{name}", *args)

    def collection_exists(self, name: str) -> bool:
        self._record("collection_exists", name)
        return name in self.state.collections

    def ensure_collection(self, name: str, schema: Mapping[str, object]) -> None:
        self._record("ensure_collection", name, schema)
        self.state.collections.setdefault(name, {})
        self.state.validators.setdefault(name, dict(schema))

    def validator(self, name: str) -> Mapping[str, object] | None:
        self._record("validator", name)
        return self.state.validators.get(name)

    def upsert(self, name: str, documents: Sequence[dict[str, object]], batch_size: int) -> int:
        self._record("upsert", name, documents, batch_size)
        for document in documents:
            self.state.collections[name][str(document["_id"])] = dict(document)
        return len(documents)

    def count(self, name: str) -> int:
        self._record("count", name)
        return len(self.state.collections.get(name, {})) + self.state.extra_count

    def read_all(self, name: str, limit: int) -> list[dict[str, object]]:
        self._record("read_all", name, limit)
        documents = [dict(item) for item in self.state.collections.get(name, {}).values()]
        documents = documents[:limit]
        if self.state.tamper is not None:
            self.state.tamper(documents)
        return documents

    def ledger_get(self, identifier: str) -> dict[str, object] | None:
        self._record("ledger_get", identifier)
        found = self.state.ledger.get(identifier)
        entry = None if found is None else dict(found)
        if self.label == "reader" and self.state.reader_ledger is not None:
            return self.state.reader_ledger(entry)
        return entry

    def ledger_insert(self, entry: Mapping[str, object]) -> None:
        self._record("ledger_insert", entry)
        self.state.ledger[str(entry["_id"])] = dict(entry)


class _Clock:
    """Successive timestamps, so the log shows where each one was read."""

    def __init__(self) -> None:
        self.ticks = 0

    def __call__(self) -> str:
        self.ticks += 1
        return f"2026-12-07T00:00:{self.ticks:02d}+00:00"


def _sinks(enforcement: str | None = None) -> tuple[_Log, _SinkState, _Sink, _Sink]:
    log, state = _Log(), _SinkState()
    return log, state, _Sink("writer", state, log), _Sink("reader", state, log, enforcement)


def _refused(
    m: Any, prepare: Callable[[Any, _SinkState], None], enforcement: str | None = None
) -> list[str]:
    """Publish the economy table after ``prepare(plan, state)``; log the calls and the ledger."""
    plan = m.publication.DocumentPlan.build(_sources(m)["economy"])
    log, state, writer, reader = _sinks(enforcement)
    prepare(plan, state)
    log.step(lambda: m.publication.publish(plan, writer, reader, clock=_Clock()).describe())
    log.log.append(f"ledger {state.ledger!r}")
    return log.log


def _with_validator(validator: dict[str, object]) -> Callable[[Any, _SinkState], None]:
    def prepare(plan: Any, state: _SinkState) -> None:
        state.collections[plan.collection] = {}
        state.validators[plan.collection] = validator

    return prepare


def _foreign(plan: Any, state: _SinkState) -> None:
    state.collections[plan.collection] = {f"x{i}": {"_id": f"x{i}"} for i in range(4)}


def _ledger(**fields: object) -> Callable[[Any, _SinkState], None]:
    def prepare(plan: Any, state: _SinkState) -> None:
        recorded = {"content_sha256": plan.content_sha256, "collection": plan.collection}
        state.ledger[plan.ledger_id] = {"_id": plan.ledger_id, **recorded, **fields}

    return prepare


def _count_one_more(plan: Any, state: _SinkState) -> None:
    state.extra_count = 1


def _change_a_value(plan: Any, state: _SinkState) -> None:
    def tamper(documents: list[dict[str, object]]) -> None:
        documents[0]["gdp"] = 99.0

    state.tamper = tamper


def _add_a_field(plan: Any, state: _SinkState) -> None:
    def tamper(documents: list[dict[str, object]]) -> None:
        documents[0]["extra"] = 1

    state.tamper = tamper


def _hide_the_ledger(plan: Any, state: _SinkState) -> None:
    state.reader_ledger = lambda entry: None


def _alter_the_ledger(plan: Any, state: _SinkState) -> None:
    def altered(entry: dict[str, object] | None) -> dict[str, object] | None:
        return None if entry is None else {**entry, "content_sha256": "f" * 64}

    state.reader_ledger = altered


def publication_cases(m: Any) -> dict[str, list[str]]:
    """Plans, publications, replays and every refusal, logged call by call."""
    build = m.publication.DocumentPlan.build
    publish = m.publication.publish
    sources = _sources(m)
    cases: dict[str, list[str]] = {}

    log = _Log()
    for name, source in [*sources.items(), *_invalid_sources(m).items()]:
        log.log.append(f"source {name}")
        log.step(partial(lambda source: _plan_report(build(source)), source))
    cases["plans"] = log.log

    plan = build(sources["economy"])
    log, state, writer, reader = _sinks()
    clock = _Clock()
    annotations = {"estimated_bytes": 2048, "_id": "annotation", "collection": "annotation"}
    log.step(
        lambda: publish(
            plan, writer, reader, batch_size=2, clock=clock, annotations=annotations
        ).describe()
    )
    log.log.append(f"ledger {state.ledger!r}")
    log.step(lambda: publish(plan, writer, reader, clock=clock).describe())
    log.step(lambda: m.publication.verify(plan, reader))
    cases["publish-and-replay"] = log.log

    events = build(sources["events"])
    log, state, writer, reader = _sinks(enforcement="client")
    log.step(lambda: publish(events, writer, reader, clock=_Clock()).describe())
    log.log.append(f"ledger {state.ledger!r}")
    log.step(lambda: m.publication.verify(events, reader))
    cases["publish-client-enforced"] = log.log

    log, state, writer, reader = _sinks()
    state.collections[plan.collection] = {str(plan.documents[0]["_id"]): dict(plan.documents[0])}
    state.validators[plan.collection] = plan.contract.json_schema()
    log.step(lambda: publish(plan, writer, reader, batch_size=1, clock=_Clock()).describe())
    cases["partial-run-converges"] = log.log

    cases["foreign-documents"] = _refused(m, _foreign)
    cases["ledger-other-content"] = _refused(m, _ledger(content_sha256="0" * 64))
    cases["ledger-other-collection"] = _refused(m, _ledger(collection="other__000000000000"))
    cases["ledger-without-collection"] = _refused(m, _ledger(documents=3))
    cases["validator-differs"] = _refused(m, _with_validator({"bsonType": "object"}))
    cases["contract-differs"] = _refused(m, _with_validator({}), "client")
    cases["count-differs"] = _refused(m, _count_one_more)
    cases["content-differs"] = _refused(m, _change_a_value)
    cases["field-outside-contract"] = _refused(m, _add_a_field)
    cases["ledger-unseen"] = _refused(m, _hide_the_ledger)
    cases["ledger-seen-differs"] = _refused(m, _alter_the_ledger)
    return cases


# The MongoDB store against a recording stand-in for pymongo ---------------------------------

MONGO_HOST = "example-cluster.ab12cd.mongodb.net"
MONGO_CLUSTER = "example-cluster"
MONGO_USER = "example_user"
MONGO_PASSWORD = "example:pass/word#1"
MONGO_DATABASE = "example_db"
MONGO_ENVIRON = {
    "MONGODB_HOST": MONGO_HOST,
    "MONGODB_USERNAME": MONGO_USER,
    "MONGODB_PASSWORD": MONGO_PASSWORD,
    "MONGODB_DATABASE": MONGO_DATABASE,
    "MONGODB_CLUSTER": MONGO_CLUSTER,
}
LOCAL_ENVIRON = {"MONGODB_URI": "mongodb://localhost:27017/", "MONGODB_DATABASE": MONGO_DATABASE}
SCHEMA: dict[str, object] = {
    "bsonType": "object",
    "required": ["_id"],
    "additionalProperties": False,
    "properties": {"_id": {"bsonType": "string"}, "value": {"bsonType": ["int", "null"]}},
}
DOCUMENTS = [{"_id": f"k{index}", "value": index} for index in range(5)]


def _mongo_settings(m: Any, environ: Mapping[str, str] = MONGO_ENVIRON) -> Any:
    return m.settings.resolve_mongodb(environ=dict(environ))


class _Request:
    """What the stand-in's ``ReplaceOne`` was called with."""

    def __init__(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        self.args, self.kwargs = args, kwargs

    def __repr__(self) -> str:
        shown = [_shown(item) for item in self.args]
        shown += [f"{key}={_shown(item)}" for key, item in self.kwargs.items()]
        return f"ReplaceOne({', '.join(shown)})"


class _Pymongo(_Log):
    """A recording stand-in for the ``pymongo`` module and the one server behind it.

    Each client is named ``client<n>`` in the order it was made, and every call is logged with
    the path it was made through, such as ``client1['example_db']['things'].find``.
    """

    def __init__(self) -> None:
        super().__init__()
        self.databases: dict[str, dict[str, dict[object, dict[str, Any]]]] = {}
        self.validators: dict[tuple[str, str], Any] = {}
        self.acknowledged = True
        self.clients = 0

    def MongoClient(self, *args: Any, **kwargs: Any) -> _Client:
        uri = args[0].replace(quote_plus(MONGO_PASSWORD), "<password>")
        self.record("MongoClient", uri, *args[1:], **kwargs)
        self.clients += 1
        return _Client(self, f"client{self.clients}")

    def ReplaceOne(self, *args: Any, **kwargs: Any) -> _Request:
        return _Request(args, kwargs)


ADMIN_REPLIES: dict[str, dict[str, Any]] = {
    "ping": {"ok": 1.0},
    "buildInfo": {"version": "8.0.4", "gitVersion": "0" * 40, "ok": 1.0},
    "hello": {
        "isWritablePrimary": True,
        "setName": "example-shard-0",
        "maxWireVersion": 25,
        "logicalSessionTimeoutMinutes": 30,
        "ok": 1.0,
    },
    "connectionStatus": {
        "authInfo": {
            "authenticatedUsers": [{"user": MONGO_USER, "db": "admin"}],
            "authenticatedUserRoles": [
                {"role": "readWrite", "db": MONGO_DATABASE},
                {"role": "read", "db": "other_db"},
                {"role": "readWrite", "db": MONGO_DATABASE},
            ],
        },
        "ok": 1.0,
    },
}


class _Admin:
    def __init__(self, server: _Pymongo, path: str) -> None:
        self.server, self.path = server, path

    def command(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.server.record(f"{self.path}.command", *args, **kwargs)
        return copy.deepcopy(ADMIN_REPLIES[args[0]])


class _Client:
    def __init__(self, server: _Pymongo, path: str) -> None:
        self.server, self.path = server, path
        self.admin = _Admin(server, f"{path}.admin")

    def __getitem__(self, name: str) -> _Database:
        return _Database(self.server, name, f"{self.path}[{name!r}]")

    def list_database_names(self, *args: Any, **kwargs: Any) -> list[str]:
        self.server.record(f"{self.path}.list_database_names", *args, **kwargs)
        return [*self.server.databases, "admin", "config", "local"]

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.server.record(f"{self.path}.close", *args, **kwargs)


class _Database:
    def __init__(self, server: _Pymongo, name: str, path: str) -> None:
        self.server, self.name, self.path = server, name, path

    def _existing(self) -> dict[str, dict[object, dict[str, Any]]]:
        return self.server.databases.get(self.name, {})

    def __getitem__(self, name: str) -> _Collection:
        return _Collection(self.server, self.name, name, f"{self.path}[{name!r}]")

    def list_collection_names(self, *args: Any, **kwargs: Any) -> list[str]:
        self.server.record(f"{self.path}.list_collection_names", *args, **kwargs)
        return list(self._existing())

    def list_collections(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        self.server.record(f"{self.path}.list_collections", *args, **kwargs)
        name = kwargs["filter"]["name"]
        if name not in self._existing():
            return []
        schema = self.server.validators.get((self.name, name))
        options = {} if schema is None else {"validator": {"$jsonSchema": schema}}
        return [{"name": name, "type": "collection", "options": options}]

    def create_collection(self, *args: Any, **kwargs: Any) -> None:
        self.server.record(f"{self.path}.create_collection", *args, **kwargs)
        self.server.databases.setdefault(self.name, {})[args[0]] = {}
        validator = kwargs.get("validator")
        if validator is not None:
            self.server.validators[(self.name, args[0])] = validator["$jsonSchema"]

    def command(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.server.record(f"{self.path}.command", *args, **kwargs)
        collections = self._existing()
        if args[0] == "collStats":
            count = len(collections.get(args[1], {}))
            return {
                "count": count,
                "size": 100 * count,
                "storageSize": 4096,
                "totalIndexSize": 8192,
            }
        documents = sum(len(item) for item in collections.values())
        return {
            "collections": len(collections),
            "objects": documents,
            "dataSize": 100.0 * documents,
            "storageSize": 8192,
            "indexSize": 4096 * len(collections),
        }


class _Cursor:
    def __init__(self, server: _Pymongo, path: str, documents: list[dict[str, Any]]) -> None:
        self.server, self.path, self.documents = server, path, documents

    def limit(self, *args: Any, **kwargs: Any) -> _Cursor:
        self.server.record(f"{self.path}.limit", *args, **kwargs)
        return _Cursor(self.server, self.path, self.documents[: args[0]])

    def sort(self, *args: Any, **kwargs: Any) -> _Cursor:
        self.server.record(f"{self.path}.sort", *args, **kwargs)
        ordered = sorted(self.documents, key=lambda item: str(item[args[0]]))
        return _Cursor(self.server, self.path, ordered[:: args[1]])

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.documents)


class _Collection:
    def __init__(self, server: _Pymongo, database: str, name: str, path: str) -> None:
        self.server, self.database, self.name, self.path = server, database, name, path

    def _existing(self) -> dict[object, dict[str, Any]]:
        return self.server.databases.get(self.database, {}).get(self.name, {})

    def _created(self) -> dict[object, dict[str, Any]]:
        """The documents, creating the collection as MongoDB does on its first write."""
        return self.server.databases.setdefault(self.database, {}).setdefault(self.name, {})

    def bulk_write(self, *args: Any, **kwargs: Any) -> SimpleNamespace:
        self.server.record(f"{self.path}.bulk_write", *args, **kwargs)
        for request in args[0]:
            self._created()[request.args[0]["_id"]] = dict(request.args[1])
        return SimpleNamespace(acknowledged=self.server.acknowledged)

    def count_documents(self, *args: Any, **kwargs: Any) -> int:
        self.server.record(f"{self.path}.count_documents", *args, **kwargs)
        return len(self._existing())

    def find(self, *args: Any, **kwargs: Any) -> _Cursor:
        self.server.record(f"{self.path}.find", *args, **kwargs)
        documents = [dict(item) for item in self._existing().values()]
        return _Cursor(self.server, f"{self.path}.cursor", documents)

    def find_one(self, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
        self.server.record(f"{self.path}.find_one", *args, **kwargs)
        found = self._existing().get(args[0]["_id"])
        return None if found is None else dict(found)

    def insert_one(self, *args: Any, **kwargs: Any) -> SimpleNamespace:
        self.server.record(f"{self.path}.insert_one", *args, **kwargs)
        self._created()[args[0]["_id"]] = dict(args[0])
        return SimpleNamespace(inserted_id=args[0]["_id"], acknowledged=True)

    def index_information(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.server.record(f"{self.path}.index_information", *args, **kwargs)
        return {"value_1": {"v": 2, "key": [("value", 1)]}, "_id_": {"v": 2, "key": [("_id", 1)]}}


def _described(error: Any) -> tuple[object, ...]:
    return (type(error).__name__, str(error), error.operation, error.category, error.code)


SANITISED: list[tuple[str, str, dict[str, Any]]] = [
    ("OperationFailure", "bad auth : authentication failed", {"code": 8000}),
    ("OperationFailure", "Authentication failed.", {"code": 8000}),
    ("OperationFailure", "you are over your space quota, using 513 MB of 512 MB", {"code": 8000}),
    ("OperationFailure", "CMD not allowed in this atlas tier", {"code": 8000}),
    ("OperationFailure", "$vectorSearch is not supported on this cluster", {"code": 8000}),
    ("OperationFailure", f"something else about {MONGO_HOST}", {"code": 8000}),
    *[
        ("OperationFailure", f"failed for {MONGO_USER}", {"code": code})
        for code in (18, 13, 11000, 121, 48, 26, 50, 115, 20, 2, 9999)
    ],
    ("OperationFailure", "x", {"code": True}),
    ("OperationFailure", "x", {"code": "18"}),
    ("OperationFailure", "x", {"code": None}),
    ("BulkWriteError", MONGO_PASSWORD, {"details": {"writeErrors": [{"code": 121}]}}),
    ("BulkWriteError", "x", {"details": {"writeErrors": [{"code": 99999}, {"code": 121}]}}),
    ("BulkWriteError", "x", {"details": {"writeErrors": [{"code": False}]}}),
    ("BulkWriteError", "x", {"details": {"writeErrors": ["not a mapping"]}}),
    ("BulkWriteError", "x", {"details": {"writeErrors": []}}),
    ("BulkWriteError", "x", {"details": None}),
    ("BulkWriteError", "x", {"code": 65}),
    ("ServerSelectionTimeoutError", f"{MONGO_HOST}:27017 timed out", {}),
    ("NetworkTimeout", "x", {}),
    ("AutoReconnect", "x", {}),
    ("ConfigurationError", MONGO_PASSWORD, {}),
    ("InvalidURI", MONGO_PASSWORD, {}),
    ("CursorNotFound", "x", {}),
]
"""(class name, message, attributes) of each error given to ``sanitise``."""


def _store_failure(m: Any, method: str, error: Exception, act: Callable[[Any], Any]) -> list[str]:
    """Run ``act(store)`` while the stand-in's ``method`` raises ``error`` once."""
    driver = _Pymongo()
    driver.databases[MONGO_DATABASE] = {"things": {"k0": {"_id": "k0", "value": 0}}}
    opened = m.store.MongoDocumentStore(_mongo_settings(m), driver=driver)
    driver.failures[method] = error
    driver.step(lambda: act(opened))
    return driver.log


def _ping_then_close_twice(opened: Any) -> None:
    opened.ping()
    opened.close()
    opened.close()


STORE_FAILURES: dict[str, tuple[str, Exception, Callable[[Any], Any]]] = {
    "connect": (
        "MongoClient",
        _error("ConfigurationError", MONGO_PASSWORD),
        lambda opened: opened.ping(),
    ),
    "ping": (
        "command",
        _error("OperationFailure", f"bad auth : authentication failed {MONGO_USER}", code=8000),
        lambda opened: opened.ping(),
    ),
    "server-info": (
        "command",
        _error("OperationFailure", "you are over your space quota", code=8000),
        lambda opened: opened.server_info(),
    ),
    "roles": (
        "command",
        _error("ServerSelectionTimeoutError", MONGO_HOST),
        lambda opened: opened.roles(),
    ),
    "list-collections": (
        "list_collection_names",
        _error("OperationFailure", "not authorized", code=13),
        lambda opened: opened.collection_exists("things"),
    ),
    "read-validator": (
        "list_collections",
        _error("NetworkTimeout", MONGO_HOST),
        lambda opened: opened.validator("things"),
    ),
    "create-collection": (
        "create_collection",
        _error("OperationFailure", "already exists", code=48),
        lambda opened: opened.ensure_collection("new", SCHEMA),
    ),
    "bulk-upsert-validation": (
        "bulk_write",
        _error(
            "BulkWriteError",
            "batch op errors occurred",
            details={"writeErrors": [{"index": 0, "code": 121, "errmsg": MONGO_USER}]},
        ),
        lambda opened: opened.upsert("things", DOCUMENTS, 2),
    ),
    "bulk-upsert-unknown": (
        "bulk_write",
        _error("BulkWriteError", "x", details={}),
        lambda opened: opened.upsert("things", DOCUMENTS, 2),
    ),
    "count": (
        "count_documents",
        _error("AutoReconnect", MONGO_HOST),
        lambda opened: opened.count("things"),
    ),
    "read": (
        "find",
        _error("OperationFailure", "time limit", code=50),
        lambda opened: opened.read_all("things", 10),
    ),
    "read-ledger": (
        "find_one",
        _error("OperationFailure", "x", code=26),
        lambda opened: opened.ledger_get("example@1"),
    ),
    "record-acceptance": (
        "insert_one",
        _error("DuplicateKeyError", "E11000 duplicate key", code=11000),
        lambda opened: opened.ledger_insert({"_id": "example@1"}),
    ),
    "list-ledger": (
        "sort",
        _error("OperationFailure", "x", code=2),
        lambda opened: opened.ledger(),
    ),
    "collection-stats": (
        "index_information",
        _error("OperationFailure", "x", code=13),
        lambda opened: opened.inspect(),
    ),
    "list-databases": (
        "list_database_names",
        _error("OperationFailure", "x", code=13),
        lambda opened: opened.database_sizes(),
    ),
    "database-stats": (
        "command",
        _error("OperationFailure", "x", code=13),
        lambda opened: opened.database_sizes(),
    ),
    "close": ("close", _error("AutoReconnect", "x"), _ping_then_close_twice),
}
"""Store operations whose driver call fails: (failing method, error, operation)."""


def store_cases(m: Any) -> dict[str, list[str]]:
    """Every call the store makes on PyMongo, with what each operation returned or raised."""
    store_class = m.store.MongoDocumentStore
    cases: dict[str, list[str]] = {}

    driver = _Pymongo()
    with store_class(_mongo_settings(m), driver=driver) as opened:
        driver.step(lambda: opened.settings.describe())
        driver.step(opened.ping)
        driver.step(opened.server_info)
        driver.step(opened.roles)
        driver.log.append("leaving the context")
    driver.step(opened.close)
    driver.step(opened.ping)
    driver.step(opened.close)
    cases["server"] = driver.log

    driver = _Pymongo()
    local = store_class(_mongo_settings(m, LOCAL_ENVIRON), driver=driver)
    driver.step(local.ping)
    driver.step(local.collection_names)
    cases["local-deployment"] = driver.log

    driver = _Pymongo()
    with _patched(m.store, "import_module", driver.importer(driver)):
        lazy = store_class(_mongo_settings(m))
        driver.step(lazy.ping)
        driver.step(lazy.ping)
        driver.step(lambda: lazy.driver is driver)
    with _patched(m.store, "import_module", driver.importer(None)):
        driver.step(lambda: store_class(_mongo_settings(m)).ping())
        driver.step(m.store.load_driver)
    cases["driver-loading"] = driver.log

    driver = _Pymongo()
    opened = store_class(_mongo_settings(m), driver=driver)
    driver.step(opened.collection_names)
    driver.step(lambda: opened.collection_exists("things"))
    driver.step(lambda: opened.validator("things"))
    driver.step(lambda: opened.ensure_collection("things", SCHEMA))
    driver.step(lambda: opened.ensure_collection("things", dict(SCHEMA)))
    driver.step(lambda: opened.ensure_collection("things", {**SCHEMA, "required": ["_id", "x"]}))
    driver.step(lambda: opened.validator("things"))
    driver.step(lambda: opened.upsert("things", DOCUMENTS, 2))
    driver.step(lambda: opened.upsert("things", DOCUMENTS[:1], 1000))
    driver.step(lambda: opened.upsert("things", [], 1))
    driver.step(lambda: opened.upsert("things", DOCUMENTS, 0))
    driver.step(lambda: opened.upsert("things", DOCUMENTS, 1001))
    driver.step(lambda: opened.count("things"))
    driver.step(lambda: opened.read_all("things", 3))
    driver.step(lambda: opened.count("missing"))
    driver.step(lambda: opened.read_all("missing", 1))
    driver.step(lambda: opened.validator("missing"))
    driver.step(lambda: opened.ledger_get("example@1"))
    driver.step(lambda: opened.ledger_insert({"_id": "example@1", "documents": 5}))
    driver.step(lambda: opened.ledger_get("example@1"))
    driver.step(lambda: opened.ledger_insert({"_id": "example@0", "documents": 0}))
    driver.step(opened.ledger)
    driver.databases[MONGO_DATABASE]["plain"] = {}
    driver.step(lambda: opened.validator("plain"))
    driver.step(lambda: opened.ensure_collection("plain", SCHEMA))
    driver.acknowledged = False
    driver.step(lambda: opened.upsert("things", DOCUMENTS[:3], 2))
    cases["document-sink"] = driver.log

    driver = _Pymongo()
    driver.databases[MONGO_DATABASE] = {"things": {"k0": {"_id": "k0"}, "k1": {"_id": "k1"}}}
    driver.databases["other_db"] = {"a": {}, "b": {1: {"_id": 1}}}
    driver.validators[(MONGO_DATABASE, "things")] = SCHEMA
    opened = store_class(_mongo_settings(m), driver=driver)
    driver.step(opened.inspect)
    driver.step(opened.database_sizes)
    cases["inspection"] = driver.log

    driver = _Pymongo()
    writer = store_class(_mongo_settings(m), driver=driver)
    reader = store_class(_mongo_settings(m), driver=driver)
    plan = m.publication.DocumentPlan.build(_sources(m)["economy"])
    clock = _Clock()
    publish = m.publication.publish
    driver.step(lambda: publish(plan, writer, reader, batch_size=2, clock=clock).describe())
    driver.step(lambda: publish(plan, writer, reader, clock=clock).describe())
    driver.step(lambda: m.publication.verify(plan, reader))
    cases["publication"] = driver.log

    for name, (method, error, act) in STORE_FAILURES.items():
        cases[f"fails-{name}"] = _store_failure(m, method, error, act)

    log = _Log()
    for name, message, attributes in SANITISED:
        error = _error(name, message, **attributes)
        log.log.append(f"{name} {attributes!r}")
        log.step(partial(lambda error: _described(m.store.sanitise("example", error)), error))
    existing = m.store.MongoStoreError("read", "a category")
    log.step(lambda: m.store.sanitise("other", existing) is existing)
    log.step(lambda: str(m.store.MongoStoreError("read", "a category", 0)))

    def guarded(error: Exception) -> None:
        with m.store.guard("guarded operation"):
            raise error

    log.step(partial(guarded, _error("OperationFailure", MONGO_PASSWORD, code=18)))
    log.step(partial(guarded, existing))
    log.step(partial(guarded, ValueError(MONGO_PASSWORD)))
    cases["sanitise"] = log.log
    return cases


# The Atlas Administration API against a recording transport ----------------------------------

ATLAS_PROJECT = "0123456789abcdef01234567"
ATLAS_CLIENT_ID = "mdb_sa_id_example0001"
ATLAS_CLIENT_SECRET = "mdb_sa_sk_example0001"
ATLAS_TOKEN = "example-access-token"
ATLAS_ENVIRON = {
    "MONGODB_ATLAS_PROJECT_ID": ATLAS_PROJECT,
    "MONGODB_ATLAS_CLIENT_ID": ATLAS_CLIENT_ID,
    "MONGODB_ATLAS_CLIENT_SECRET": ATLAS_CLIENT_SECRET,
    "MONGODB_CLUSTER": MONGO_CLUSTER,
}
PUBLIC_IP = "8.8.4.4"  # global addresses; no network call is made
PUBLIC_IPV6 = "2001:4860:4860::8844"
NOW = datetime(2026, 12, 7, 12, 0, 0, 654321, tzinfo=UTC)
CLUSTER: dict[str, Any] = {
    "name": MONGO_CLUSTER,
    "clusterType": "REPLICASET",
    "stateName": "IDLE",
    "paused": False,
    "mongoDBVersion": "8.0.4",
    "connectionStrings": {"standardSrv": f"mongodb+srv://{MONGO_HOST.upper()}"},
    "replicationSpecs": [
        {
            "regionConfigs": [
                {
                    "providerName": "TENANT",
                    "backingProviderName": "AWS",
                    "regionName": "EXAMPLE_REGION_1",
                    "electableSpecs": {"instanceSize": "M0"},
                }
            ]
        }
    ],
}
ACCESS_LIST = {
    "results": [
        {"ipAddress": "198.51.100.1", "cidrBlock": "198.51.100.1/32", "comment": "office"},
        {"cidrBlock": "0.0.0.0/0"},
        {"ipAddress": "::", "deleteAfterDate": "2026-12-07T13:00:00Z"},
        {"cidrBlock": "::/0"},
        {"ipAddress": PUBLIC_IP, "deleteAfterDate": "2026-12-07T13:00:00Z"},
    ],
    "totalCount": 5,
}
ATLAS_RESPONSES: dict[str, tuple[int, bytes]] = {
    "token": (200, _json({"access_token": ATLAS_TOKEN, "expires_in": 3600})),
    "cluster": (200, _json(CLUSTER)),
    "access-list": (200, _json(ACCESS_LIST)),
    "grant": (201, _json({"results": [], "totalCount": 0})),
    "revoke": (204, b""),
}


def _atlas_kind(method: str, url: str) -> str:
    if url.endswith("/api/oauth/token"):
        return "token"
    if "/clusters/" in url:
        return "cluster"
    if method == "GET":
        return "access-list"
    return "grant" if method == "POST" else "revoke"


def _headers(headers: Mapping[str, str]) -> dict[str, str]:
    """The headers as sent, with a Basic credential shown decoded."""
    shown = dict(headers)
    authorization = shown.get("Authorization", "")
    if authorization.startswith("Basic "):
        pair = base64.b64decode(authorization.removeprefix("Basic "), validate=True).decode()
        shown["Authorization"] = f"Basic base64({pair!r})"
    return shown


class _Atlas(_Log):
    """A recording stand-in for the transport, answering like the Administration API."""

    def __init__(self, **responses: tuple[int, bytes]) -> None:
        super().__init__()
        self.responses = {**ATLAS_RESPONSES, **responses}

    def __call__(self, *args: Any, **kwargs: Any) -> tuple[int, bytes]:
        method, url, headers = args[:3]
        self.record("transport", method, url, _headers(headers), *args[3:], **kwargs)
        return self.responses[_atlas_kind(method, url)]


def _tier(tier: Any) -> dict[str, object]:
    return {**tier.describe(), "srv_host": tier.srv_host, "is_free": tier.is_free}


def _atlas_api(m: Any, transport: Any = None, **options: Any) -> Any:
    api_settings = m.settings.resolve_atlas_api(environ=dict(ATLAS_ENVIRON))
    if transport is not None:
        options["transport"] = transport
    return m.atlas.AtlasApi(api_settings, **options)


ATLAS_FAILURES: dict[str, tuple[Callable[[Any], Any], dict[str, tuple[int, bytes]]]] = {
    "token-rejected": (
        lambda api: _tier(api.cluster()),
        {"token": (401, _json({"errorCode": "INVALID_CREDENTIALS", "detail": ATLAS_TOKEN}))},
    ),
    "token-unreachable": (lambda api: _tier(api.cluster()), {"token": (0, b"")}),
    "token-created": (
        lambda api: _tier(api.cluster()),
        {"token": (201, _json({"access_token": ATLAS_TOKEN}))},
    ),
    "token-not-json": (lambda api: _tier(api.cluster()), {"token": (200, b"<html>")}),
    "token-not-an-object": (lambda api: _tier(api.cluster()), {"token": (200, b"[]")}),
    "token-missing": (
        lambda api: _tier(api.cluster()),
        {"token": (200, _json({"expires_in": 3600}))},
    ),
    "token-empty": (
        lambda api: _tier(api.cluster()),
        {"token": (200, _json({"access_token": ""}))},
    ),
    "token-not-text": (
        lambda api: _tier(api.cluster()),
        {"token": (200, _json({"access_token": 7}))},
    ),
    "cluster-not-found": (
        lambda api: _tier(api.cluster()),
        {"cluster": (404, _json({"errorCode": "CLUSTER_NOT_FOUND", "detail": MONGO_HOST}))},
    ),
    "cluster-unreachable": (lambda api: _tier(api.cluster()), {"cluster": (0, b"")}),
    "cluster-code-lowercase": (
        lambda api: _tier(api.cluster()),
        {"cluster": (500, _json({"errorCode": "server_error"}))},
    ),
    "cluster-code-too-long": (
        lambda api: _tier(api.cluster()),
        {"cluster": (503, _json({"errorCode": "A" * 65}))},
    ),
    "cluster-code-not-text": (
        lambda api: _tier(api.cluster()),
        {"cluster": (502, _json({"errorCode": 5}))},
    ),
    "cluster-error-not-json": (lambda api: _tier(api.cluster()), {"cluster": (500, b"oops")}),
    "cluster-error-a-list": (lambda api: _tier(api.cluster()), {"cluster": (400, b"[]")}),
    "cluster-not-json": (lambda api: _tier(api.cluster()), {"cluster": (200, b"<html>")}),
    "cluster-not-an-object": (lambda api: _tier(api.cluster()), {"cluster": (200, b"[1]")}),
    "cluster-empty": (lambda api: _tier(api.cluster()), {"cluster": (200, b"")}),
    "cluster-no-content": (lambda api: _tier(api.cluster()), {"cluster": (204, b"")}),
    "access-list-forbidden": (
        lambda api: api.access_summary(),
        {"access-list": (403, _json({"errorCode": "USER_UNAUTHORIZED"}))},
    ),
    "access-list-not-an-object": (
        lambda api: api.access_summary(),
        {"access-list": (200, b"[]")},
    ),
    "access-list-empty": (lambda api: api.access_summary(), {"access-list": (200, b"{}")}),
    "grant-conflict": (
        lambda api: api.grant(PUBLIC_IP, 30, now=NOW),
        {"grant": (409, _json({"errorCode": "DUPLICATE_CLUSTER_NAME"}))},
    ),
    "revoke-failed": (lambda api: api.revoke(PUBLIC_IP), {"revoke": (500, b"")}),
    "revoke-not-json": (lambda api: api.revoke(PUBLIC_IP), {"revoke": (200, b"done")}),
}
"""Requests that fail: (operation, responses that replace the defaults)."""

CLUSTER_PAYLOADS: list[dict[str, Any]] = [
    CLUSTER,
    {},
    {
        "name": MONGO_CLUSTER,
        "paused": "no",
        "connectionStrings": {"standardSrv": f"mongodb://{MONGO_HOST}"},
    },
    {
        "name": MONGO_CLUSTER,
        "paused": True,
        "connectionStrings": {
            "standardSrv": "mongodb+srv://Example-Cluster.AB12CD.mongodb.net/db?tls=true"
        },
        "replicationSpecs": [
            {"regionConfigs": []},
            {"regionConfigs": [{"instanceSize": "M0", "providerName": "TENANT"}]},
        ],
    },
    {
        "name": 5,
        "connectionStrings": {"standardSrv": 7},
        "replicationSpecs": [
            {
                "regionConfigs": [
                    {"electableSpecs": {}, "instanceSize": "M2", "regionName": "EXAMPLE_REGION_1"},
                    {"electableSpecs": {"instanceSize": "M10"}},
                ]
            }
        ],
    },
    {
        "connectionStrings": {"standardSrv": f"mongodb+srv://{MONGO_HOST}?retryWrites=true"},
        "replicationSpecs": None,
        "stateName": "PAUSED",
        "mongoDBVersion": "7.0.12",
    },
    {"connectionStrings": None, "replicationSpecs": [{}]},
]
"""Cluster descriptions given to ``parse_cluster``."""

ADDRESSES = [
    " 8.8.8.8 ",
    PUBLIC_IP,
    PUBLIC_IPV6,
    "2001:4860:4860:0:0:0:0:8844",
    "203.0.113.7",
    "10.0.0.1",
    "127.0.0.1",
    "169.254.1.1",
    "100.64.0.1",
    "0.0.0.0",
    "::",
    "::1",
    "fe80::1",
    "1.2.3.0/24",
    "8.8.8.8/32",
    "",
    "x",
    "999.1.1.1",
]
"""Inputs given to ``runner_address``."""


class _Response:
    def __init__(self, status: int, body: bytes) -> None:
        self.status, self.body = status, body

    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self) -> bytes:
        return self.body


URLLIB_OUTCOMES: dict[str, Callable[[], _Response | Exception]] = {
    "ok": lambda: _Response(200, b'{"access_token": "example-access-token"}'),
    "no-content": lambda: _Response(204, b""),
    "http-error": lambda: HTTPError(
        "https://atlas.example.test/api/oauth/token",
        409,
        "Conflict",
        Message(),
        io.BytesIO(b'{"errorCode": "DUPLICATE_CLUSTER_NAME"}'),
    ),
    "url-error": lambda: URLError("unreachable"),
    "timeout": lambda: TimeoutError("timed out"),
    "os-error": lambda: ConnectionResetError("reset"),
}
"""What the replaced ``urlopen`` returns or raises."""


def _urlopen_log(
    m: Any, outcomes: list[Callable[[], _Response | Exception]], act: Callable[[], Any]
) -> list[str]:
    """Run ``act`` with ``urlopen`` replaced by a recorder that answers with ``outcomes``."""
    log = _Log()
    queue = list(outcomes)

    def urlopen(*args: Any, **kwargs: Any) -> _Response:
        request = args[0]
        shown = _Shown(
            f"Request({request.get_method()!r}, {request.full_url!r}, "
            f"headers={_headers(dict(request.header_items()))!r}, data={request.data!r})"
        )
        log.record("urlopen", shown, *args[1:], **kwargs)
        outcome = queue.pop(0)()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    with _patched(m.atlas, "urlopen", urlopen):
        log.step(act)
    return log.log


def atlas_cases(m: Any) -> dict[str, list[str]]:
    """Every request the Administration API client sends, and what it made of each answer."""
    cases: dict[str, list[str]] = {}

    transport = _Atlas()
    api = _atlas_api(m, transport)
    transport.step(lambda: _tier(api.cluster()))
    transport.step(api.access_summary)
    transport.step(lambda: api.grant(PUBLIC_IP, 30, now=NOW))
    transport.step(lambda: api.grant(f" {PUBLIC_IPV6} ", 360, now=NOW))
    transport.step(
        lambda: api.grant(PUBLIC_IP, 5, now=NOW.astimezone(timezone(timedelta(hours=1))))
    )
    transport.step(lambda: api.grant(PUBLIC_IP, 5, now=NOW.replace(tzinfo=None)))
    transport.step(lambda: api.revoke(PUBLIC_IP))
    transport.step(lambda: api.revoke(PUBLIC_IPV6))
    transport.responses["revoke"] = (404, _json({"errorCode": "ATLAS_NETWORK_PERMISSION_ENTRY"}))
    transport.step(lambda: api.revoke(PUBLIC_IP))
    cases["session"] = transport.log

    transport = _Atlas()
    renamed = dataclasses.replace(
        m.settings.resolve_atlas_api(environ=dict(ATLAS_ENVIRON)), cluster="Example Cluster/1"
    )
    api = m.atlas.AtlasApi(
        renamed, transport=transport, timeout=5.5, base_url="https://atlas.example.test"
    )
    transport.step(lambda: _tier(api.cluster()))
    transport.step(api.access_summary)
    cases["options"] = transport.log

    transport = _Atlas()
    api = _atlas_api(m, transport)
    for minutes in (4, 361):
        transport.log.append(f"grant for {minutes} minutes")
        transport.step(partial(api.grant, PUBLIC_IP, minutes, now=NOW))
    for address in ("10.0.0.1", "0.0.0.0", "1.2.3.0/24", "not an address", "::1"):
        transport.log.append(f"grant {address!r}")
        transport.step(partial(api.grant, address, 30, now=NOW))
    for address in ("192.168.1.1", "100.64.0.1", ""):
        transport.log.append(f"revoke {address!r}")
        transport.step(partial(api.revoke, address))
    cases["refused-inputs"] = transport.log

    for name, (act, responses) in ATLAS_FAILURES.items():
        transport = _Atlas(**responses)
        transport.step(partial(act, _atlas_api(m, transport)))
        cases[f"fails-{name}"] = transport.log

    log = _Log()
    for payload in CLUSTER_PAYLOADS:
        log.step(partial(lambda payload: _tier(m.atlas.parse_cluster(payload)), payload))
    cases["parse-cluster"] = log.log

    log = _Log()
    mongo = _mongo_settings(m)
    base = m.atlas.parse_cluster(CLUSTER)
    for changes in (
        {},
        {"srv_host": None},
        {"srv_host": "other.zz99yy.mongodb.net"},
        {"srv_host": MONGO_HOST.upper()},
        {"instance_size": "M10"},
        {"instance_size": None},
        {"paused": True},
        {"paused": None},
        {"instance_size": "M10", "paused": True},
    ):
        log.log.append(f"tier with {changes!r}")
        log.step(partial(m.atlas.require_free_tier, dataclasses.replace(base, **changes), mongo))
    cases["require-free-tier"] = log.log

    log = _Log()
    for address in ADDRESSES:
        log.log.append(f"address {address!r}")
        log.step(partial(m.atlas.runner_address, address))
    for arguments in (
        ("token", None),
        ("token", 401),
        ("read cluster", 404, "CLUSTER_NOT_FOUND"),
        ("revoke", 0, ""),
        ("grant", 500, None),
    ):
        log.step(partial(lambda arguments: str(m.atlas.AtlasApiError(*arguments)), arguments))
    cases["inputs-and-errors"] = log.log

    for name, outcome in URLLIB_OUTCOMES.items():
        cases[f"urllib-{name}"] = _urlopen_log(
            m,
            [outcome],
            partial(
                m.atlas.urllib_transport,
                "POST",
                "https://atlas.example.test/api/oauth/token",
                {"Authorization": "Bearer example", "Accept": "application/json"},
                b"grant_type=client_credentials",
                7.5,
            ),
        )
    token, cluster = (
        partial(_Response, *ATLAS_RESPONSES["token"]),
        partial(_Response, *ATLAS_RESPONSES["cluster"]),
    )
    cases["urllib-default-transport"] = _urlopen_log(
        m, [token, cluster], lambda: _tier(_atlas_api(m).cluster())
    )
    return cases


def constants(m: Any) -> dict[str, object]:
    return {
        "LEDGER": m.publication.LEDGER,
        "MAX_BATCH": m.store.MAX_BATCH,
        "schema_enforcement": m.store.MongoDocumentStore.schema_enforcement,
        "BASE_URL": m.atlas.BASE_URL,
        "TOKEN_PATH": m.atlas.TOKEN_PATH,
        "CLUSTER_MEDIA": m.atlas.CLUSTER_MEDIA,
        "ACCESS_MEDIA": m.atlas.ACCESS_MEDIA,
        "FREE_INSTANCE": m.atlas.FREE_INSTANCE,
        "MAX_MINUTES": m.atlas.MAX_MINUTES,
        "COMMENT": m.atlas.COMMENT,
    }


# Frozen from the lab: the functions above at SOURCE_COMMIT ----------------------------------

PUBLICATION_FROZEN: dict[str, list[str]] = {
    "plans": [
        "source economy",
        (
            "returned {'describe': {'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'documents': 3, "
            "'collection': 'country_year__0123456789ab', 'key': ['country_iso3', 'year'], "
            "'contract_version': 1, 'example_id': '[\"PRT\",2020]'}, 'ledger_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "', 'documents': [{'_id': '[\"PRT\",2020]', 'country_iso3': 'PRT', 'year': "
            "2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, 12, 31, 0, 0, "
            "tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': '[\"PRT\",2021]', "
            "'country_iso3': 'PRT', 'year': 2021, 'gdp': None, 'observed': datetime.datetime(2021, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': False}, {'_id': "
            "'[\"ESP\",2020]', 'country_iso3': 'ESP', 'year': 2020, 'gdp': -0.25, "
            "'observed': None, 'recession': None}], 'json_schema': {'bsonType': 'object', 'title': "
            "'example.country_year contract v1', 'required': ['_id', 'country_iso3', 'year', "
            "'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': {'_id': "
            "{'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': {'bsonType': "
            "'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': {'bsonType': ['date', "
            "'null']}, 'recession': {'bsonType': ['bool', 'null']}}}}"
        ),
        "source events",
        (
            "returned {'describe': {'dataset_id': 'example-registry.daily_events_v2', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': 'fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210', "
            "'content_sha256': 'a780bb68c4aaa7b1d5872b6ba0ad5c53f1db1304d3d4ee504629276c97e9950a', "
            "'documents': 3, 'collection': 'daily_events__fedcba987654', 'key': ['day', 'code'], "
            "'contract_version': 1, 'example_id': '[\"2024-02-29\",\"quote \\\\\" and \\\\\\\\ "
            "backslash\"]'}, 'ledger_id': 'example-registry.daily_events_v2@fedcba9876543210fedc"
            "ba9876543210fedcba9876543210fedcba9876543210', 'documents': [{'_id': "
            '\'["2024-02-29","quote \\\\" and \\\\\\\\ backslash"]\', \'day\': '
            "datetime.datetime(2024, 2, 29, 0, 0, tzinfo=datetime.timezone.utc), 'code': 'quote "
            "\" and \\\\ backslash', 'count': 1, 'total': 1099511627776, 'seen_at': "
            "datetime.datetime(2024, 2, 29, 23, 59, 59, 999999), 'ratio': 0.1}, {'_id': "
            "'[\"2024-03-01\",\"Zürich/€\"]', 'day': datetime.datetime(2024, 3, 1, 0, 0, "
            "tzinfo=datetime.timezone.utc), 'code': 'Zürich/€', 'count': -2147483648, 'total': "
            "-9007199254740992, 'seen_at': datetime.datetime(2024, 3, 1, 0, 0), 'ratio': 1e-300}, "
            "{'_id': '[\"2024-03-01\",\"tab\\\\tnewline\\\\n\"]', 'day': datetime.datetime(2024, "
            "3, 1, 0, 0, tzinfo=datetime.timezone.utc), 'code': 'tab\\tnewline\\n', 'count': "
            "2147483647, 'total': 0, 'seen_at': None, 'ratio': None}], 'json_schema': {'bsonType': "
            "'object', 'title': 'example-registry.daily_events_v2 contract v1', 'required': "
            "['_id', 'day', 'code', 'count', 'total', 'seen_at', 'ratio'], 'additionalProperties': "
            "False, 'properties': {'_id': {'bsonType': 'string'}, 'day': {'bsonType': 'date'}, "
            "'code': {'bsonType': 'string'}, 'count': {'bsonType': ['int', 'long', 'null']}, "
            "'total': {'bsonType': ['int', 'long', 'null']}, 'seen_at': {'bsonType': ['date', "
            "'null']}, 'ratio': {'bsonType': ['double', 'null']}}}}"
        ),
        "source empty",
        (
            "returned {'describe': {'dataset_id': 'example.empty_table', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'724a9d21dd00a62bddf6a4ad680fc6868f60538426140d59b56097c552971ca2', 'documents': 0, "
            "'collection': 'empty_table__0123456789ab', 'key': ['id'], 'contract_version': 1, "
            "'example_id': None}, 'ledger_id': 'example.empty_table@0123456789abcdef0123456789abcde"
            "f0123456789abcdef0123456789abcdef', 'documents': [], 'json_schema': {'bsonType': "
            "'object', 'title': 'example.empty_table contract v1', 'required': ['_id', 'id'], "
            "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, 'id': "
            "{'bsonType': ['int', 'long']}}}}"
        ),
        "source duplicate-keys",
        "raised PublicationError: The source has duplicate keys.",
        "source null-key",
        "raised PublicationError: A key column holds NULL.",
        "source not-a-smallint",
        "raised PublicationError: Field year does not hold a SMALLINT value.",
        "source short-row",
        "raised PublicationError: A row does not match the contract's fields.",
        "source unmapped-type",
        "raised PublicationError: No document mapping for column recession (INTERVAL).",
        "source identical-identifiers",
        "raised PublicationError: Document identifiers are not unique.",
    ],
    "publish-and-replay": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 2)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        (
            "writer.ledger_insert({'estimated_bytes': 2048, '_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "', 'collection': 'country_year__0123456789ab', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'documents': 3, 'contract_version': 1, 'accepted_at': '2026-12-07T00:00:02+00:00'})"
        ),
        (
            "reader.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "returned {'status': 'published', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'documents': 3, 'collection': 'country_year__0123456789ab', 'key': ['country_iso3', "
            "'year'], 'contract_version': 1, 'written': 3, 'gates': {'validator': 'passed', "
            "'count': 'passed', 'content-sha256': 'passed', 'ledger': 'passed'}, 'started_at': "
            "'2026-12-07T00:00:01+00:00', 'finished_at': '2026-12-07T00:00:03+00:00'}"
        ),
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'estimated_bytes': 2048, '_id': 'example.country_year@0123456789abcdef0123"
            "456789abcdef0123456789abcdef0123456789abcdef', 'collection': "
            "'country_year__0123456789ab', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'documents': 3, "
            "'contract_version': 1, 'accepted_at': '2026-12-07T00:00:02+00:00'}}"
        ),
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        (
            "returned {'status': 'reused', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'documents': 3, "
            "'collection': 'country_year__0123456789ab', 'key': ['country_iso3', 'year'], "
            "'contract_version': 1, 'written': 0, 'gates': {'validator': 'passed', 'count': "
            "'passed', 'content-sha256': 'passed'}, 'started_at': '2026-12-07T00:00:04+00:00', "
            "'finished_at': '2026-12-07T00:00:05+00:00'}"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        "returned {'validator': 'passed', 'count': 'passed', 'content-sha256': 'passed'}",
    ],
    "publish-client-enforced": [
        (
            "writer.ledger_get('example-registry.daily_events_v2@fedcba9876543210fedcba9876543210fe"
            "dcba9876543210fedcba9876543210')"
        ),
        (
            "writer.ensure_collection('daily_events__fedcba987654', {'bsonType': 'object', "
            "'title': 'example-registry.daily_events_v2 contract v1', 'required': ['_id', 'day', "
            "'code', 'count', 'total', 'seen_at', 'ratio'], 'additionalProperties': False, "
            "'properties': {'_id': {'bsonType': 'string'}, 'day': {'bsonType': 'date'}, 'code': "
            "{'bsonType': 'string'}, 'count': {'bsonType': ['int', 'long', 'null']}, 'total': "
            "{'bsonType': ['int', 'long', 'null']}, 'seen_at': {'bsonType': ['date', 'null']}, "
            "'ratio': {'bsonType': ['double', 'null']}}})"
        ),
        "writer.count('daily_events__fedcba987654')",
        (
            "writer.upsert('daily_events__fedcba987654', ({'_id': '[\"2024-02-29\",\"quote \\\\\" "
            "and \\\\\\\\ backslash\"]', 'day': datetime.datetime(2024, 2, 29, 0, 0, "
            "tzinfo=datetime.timezone.utc), 'code': 'quote \" and \\\\ backslash', 'count': "
            "1, 'total': 1099511627776, 'seen_at': datetime.datetime(2024, 2, 29, 23, 59, 59, "
            "999999), 'ratio': 0.1}, {'_id': '[\"2024-03-01\",\"Zürich/€\"]', 'day': "
            "datetime.datetime(2024, 3, 1, 0, 0, tzinfo=datetime.timezone.utc), 'code': "
            "'Zürich/€', 'count': -2147483648, 'total': -9007199254740992, 'seen_at': "
            "datetime.datetime(2024, 3, 1, 0, 0), 'ratio': 1e-300}, {'_id': "
            "'[\"2024-03-01\",\"tab\\\\tnewline\\\\n\"]', 'day': datetime.datetime(2024, 3, 1, 0, "
            "0, tzinfo=datetime.timezone.utc), 'code': 'tab\\tnewline\\n', 'count': 2147483647, "
            "'total': 0, 'seen_at': None, 'ratio': None}), 500)"
        ),
        "reader.validator('daily_events__fedcba987654')",
        "reader.count('daily_events__fedcba987654')",
        "reader.read_all('daily_events__fedcba987654', 4)",
        (
            "writer.ledger_insert({'_id': 'example-registry.daily_events_v2@fedcba9876543210fedcba9"
            "876543210fedcba9876543210fedcba9876543210', 'dataset_id': "
            "'example-registry.daily_events_v2', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210', 'content_sha256': "
            "'a780bb68c4aaa7b1d5872b6ba0ad5c53f1db1304d3d4ee504629276c97e9950a', 'collection': "
            "'daily_events__fedcba987654', 'documents': 3, 'contract_version': 1, 'accepted_at': "
            "'2026-12-07T00:00:02+00:00'})"
        ),
        (
            "reader.ledger_get('example-registry.daily_events_v2@fedcba9876543210fedcba9876543210fe"
            "dcba9876543210fedcba9876543210')"
        ),
        (
            "returned {'status': 'published', 'dataset_id': 'example-registry.daily_events_v2', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': 'fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210', "
            "'content_sha256': 'a780bb68c4aaa7b1d5872b6ba0ad5c53f1db1304d3d4ee504629276c97e9950a', "
            "'documents': 3, 'collection': 'daily_events__fedcba987654', 'key': ['day', 'code'], "
            "'contract_version': 1, 'written': 3, 'gates': {'contract': 'passed', 'count': "
            "'passed', 'content-sha256': 'passed', 'ledger': 'passed'}, 'started_at': "
            "'2026-12-07T00:00:01+00:00', 'finished_at': '2026-12-07T00:00:03+00:00'}"
        ),
        (
            "ledger {'example-registry.daily_events_v2@fedcba9876543210fedcba9876543210fedcba987654"
            "3210fedcba9876543210': {'_id': 'example-registry.daily_events_v2@fedcba9876543210fedcb"
            "a9876543210fedcba9876543210fedcba9876543210', 'dataset_id': "
            "'example-registry.daily_events_v2', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210', 'content_sha256': "
            "'a780bb68c4aaa7b1d5872b6ba0ad5c53f1db1304d3d4ee504629276c97e9950a', 'collection': "
            "'daily_events__fedcba987654', 'documents': 3, 'contract_version': 1, 'accepted_at': "
            "'2026-12-07T00:00:02+00:00'}}"
        ),
        "reader.validator('daily_events__fedcba987654')",
        "reader.count('daily_events__fedcba987654')",
        "reader.read_all('daily_events__fedcba987654', 4)",
        "returned {'contract': 'passed', 'count': 'passed', 'content-sha256': 'passed'}",
    ],
    "partial-run-converges": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 1)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        (
            "writer.ledger_insert({'_id': 'example.country_year@0123456789abcdef0123456789abcdef012"
            "3456789abcdef0123456789abcdef', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'collection': 'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, "
            "'accepted_at': '2026-12-07T00:00:02+00:00'})"
        ),
        (
            "reader.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "returned {'status': 'published', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'documents': 3, 'collection': 'country_year__0123456789ab', 'key': ['country_iso3', "
            "'year'], 'contract_version': 1, 'written': 3, 'gates': {'validator': 'passed', "
            "'count': 'passed', 'content-sha256': 'passed', 'ledger': 'passed'}, 'started_at': "
            "'2026-12-07T00:00:01+00:00', 'finished_at': '2026-12-07T00:00:03+00:00'}"
        ),
    ],
    "foreign-documents": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "raised PublicationError: country_year__0123456789ab holds documents outside the "
            "source; it is not cleaned automatically."
        ),
        "ledger {}",
    ],
    "ledger-other-content": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "raised PublicationError: The ledger records different content for this Parquet pin.",
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'_id': 'example.country_year@0123456789abcdef0123456789abcdef0123456789abc"
            "def0123456789abcdef', 'content_sha256': '000000000000000000000000000000000000000000000"
            "0000000000000000000', 'collection': 'country_year__0123456789ab'}}"
        ),
    ],
    "ledger-other-collection": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "raised PublicationError: The ledger records different content for this Parquet pin.",
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'_id': 'example.country_year@0123456789abcdef0123456789abcdef0123456789abc"
            "def0123456789abcdef', 'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c2642381"
            "2d8ed046bf322d2b0d4', 'collection': 'other__000000000000'}}"
        ),
    ],
    "ledger-without-collection": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "reader.validator('country_year__0123456789ab')",
        (
            "raised PublicationError: The validator of country_year__0123456789ab differs from the "
            "contract."
        ),
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'_id': 'example.country_year@0123456789abcdef0123456789abcdef0123456789abc"
            "def0123456789abcdef', 'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c2642381"
            "2d8ed046bf322d2b0d4', 'collection': 'country_year__0123456789ab', 'documents': 3}}"
        ),
    ],
    "validator-differs": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        (
            "raised PublicationError: The validator of country_year__0123456789ab differs from the "
            "contract."
        ),
        "ledger {}",
    ],
    "contract-differs": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        (
            "raised PublicationError: The recorded contract of country_year__0123456789ab differs "
            "from the contract."
        ),
        "ledger {}",
    ],
    "count-differs": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "raised PublicationError: country_year__0123456789ab holds 4 documents, not the source's.",
        "ledger {}",
    ],
    "content-differs": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        "raised PublicationError: Content of country_year__0123456789ab differs from the source.",
        "ledger {}",
    ],
    "field-outside-contract": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        "raised PublicationError: A document holds fields outside its contract.",
        "ledger {}",
    ],
    "ledger-unseen": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        (
            "writer.ledger_insert({'_id': 'example.country_year@0123456789abcdef0123456789abcdef012"
            "3456789abcdef0123456789abcdef', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'collection': 'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, "
            "'accepted_at': '2026-12-07T00:00:02+00:00'})"
        ),
        (
            "reader.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "raised PublicationError: The verifying session cannot see the recorded acceptance.",
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'_id': 'example.country_year@0123456789abcdef0123456789abcdef0123456789abc"
            "def0123456789abcdef', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'collection': "
            "'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, 'accepted_at': "
            "'2026-12-07T00:00:02+00:00'}}"
        ),
    ],
    "ledger-seen-differs": [
        (
            "writer.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        (
            "writer.ensure_collection('country_year__0123456789ab', {'bsonType': 'object', "
            "'title': 'example.country_year contract v1', 'required': ['_id', 'country_iso3', "
            "'year', 'gdp', 'observed', 'recession'], 'additionalProperties': False, 'properties': "
            "{'_id': {'bsonType': 'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': "
            "{'bsonType': 'int'}, 'gdp': {'bsonType': ['double', 'null']}, 'observed': "
            "{'bsonType': ['date', 'null']}, 'recession': {'bsonType': ['bool', 'null']}}})"
        ),
        "writer.count('country_year__0123456789ab')",
        (
            "writer.upsert('country_year__0123456789ab', ({'_id': '[\"PRT\",2020]', "
            "'country_iso3': 'PRT', 'year': 2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, "
            "12, 31, 0, 0, tzinfo=datetime.timezone.utc), 'recession': True}, {'_id': "
            "'[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': 2021, 'gdp': None, "
            "'observed': datetime.datetime(2021, 12, 31, 0, 0, tzinfo=datetime.timezone.utc), "
            "'recession': False}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', "
            "'year': 2020, 'gdp': -0.25, 'observed': None, 'recession': None}), 500)"
        ),
        "reader.validator('country_year__0123456789ab')",
        "reader.count('country_year__0123456789ab')",
        "reader.read_all('country_year__0123456789ab', 4)",
        (
            "writer.ledger_insert({'_id': 'example.country_year@0123456789abcdef0123456789abcdef012"
            "3456789abcdef0123456789abcdef', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'collection': 'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, "
            "'accepted_at': '2026-12-07T00:00:02+00:00'})"
        ),
        (
            "reader.ledger_get('example.country_year@0123456789abcdef0123456789abcdef0123456789abcd"
            "ef0123456789abcdef')"
        ),
        "raised PublicationError: The verifying session cannot see the recorded acceptance.",
        (
            "ledger {'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef01234567"
            "89abcdef': {'_id': 'example.country_year@0123456789abcdef0123456789abcdef0123456789abc"
            "def0123456789abcdef', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'collection': "
            "'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, 'accepted_at': "
            "'2026-12-07T00:00:02+00:00'}}"
        ),
    ],
}

STORE_FROZEN: dict[str, list[str]] = {
    "server": [
        (
            "returned {'provider': 'mongodb-atlas', 'deployment': 'atlas', 'cluster': "
            "'example-cluster', 'host': 'atlas-srv', 'database': 'example_db', 'user': '***', "
            "'tls': True, 'uri_source': 'MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD', "
            "'sources': {'MONGODB_HOST': 'process environment', 'MONGODB_USERNAME': 'process "
            "environment', 'MONGODB_DATABASE': 'process environment', 'MONGODB_CLUSTER': 'process "
            "environment'}, 'legacy_settings': []}"
        ),
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('ping')",
        "returned None",
        "client1.admin.command('buildInfo')",
        "client1.admin.command('hello')",
        (
            "returned {'version': '8.0.4', 'replica_set': True, 'max_wire_version': 25, "
            "'logical_session_timeout_minutes': 30}"
        ),
        "client1.admin.command('connectionStatus')",
        "returned ['read@other_db', 'readWrite@example_db']",
        "leaving the context",
        "client1.close()",
        "returned None",
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client2.admin.command('ping')",
        "returned None",
        "client2.close()",
        "returned None",
    ],
    "local-deployment": [
        (
            "MongoClient('mongodb://localhost:27017/', connectTimeoutMS=10000, "
            "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, maxPoolSize=10, "
            "appname='data-platform-lab', retryWrites=True, retryReads=True, w='majority')"
        ),
        "client1.admin.command('ping')",
        "returned None",
        "client1['example_db'].list_collection_names()",
        "returned []",
    ],
    "driver-loading": [
        "import_module('pymongo')",
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('ping')",
        "returned None",
        "client1.admin.command('ping')",
        "returned None",
        "returned True",
        "import_module('pymongo')",
        (
            "raised MongoStoreError: connect failed: PyMongo is not installed (poetry install "
            "--extras mongodb). {'operation': 'connect', 'category': 'PyMongo is not installed "
            "(poetry install --extras mongodb)', 'code': None} (context suppressed)"
        ),
        "import_module('pymongo')",
        (
            "raised MongoStoreError: connect failed: PyMongo is not installed (poetry install "
            "--extras mongodb). {'operation': 'connect', 'category': 'PyMongo is not installed "
            "(poetry install --extras mongodb)', 'code': None} (context suppressed)"
        ),
    ],
    "document-sink": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collection_names()",
        "returned []",
        "client1['example_db'].list_collection_names()",
        "returned False",
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        "returned None",
        "client1['example_db'].list_collection_names()",
        (
            "client1['example_db'].create_collection('things', validator={'$jsonSchema': "
            "{'bsonType': 'object', 'required': ['_id'], 'additionalProperties': False, "
            "'properties': {'_id': {'bsonType': 'string'}, 'value': {'bsonType': ['int', "
            "'null']}}}}, validationLevel='strict', validationAction='error')"
        ),
        "returned None",
        "client1['example_db'].list_collection_names()",
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        "returned None",
        "client1['example_db'].list_collection_names()",
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        (
            "raised MongoStoreError: ensure collection failed: an existing validator differs. "
            "{'operation': 'ensure collection', 'category': 'an existing validator differs', "
            "'code': None}"
        ),
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        (
            "returned {'bsonType': 'object', 'required': ['_id'], 'additionalProperties': False, "
            "'properties': {'_id': {'bsonType': 'string'}, 'value': {'bsonType': ['int', 'null']}}}"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k0'}, {'_id': 'k0', "
            "'value': 0}, upsert=True), ReplaceOne({'_id': 'k1'}, {'_id': 'k1', 'value': 1}, "
            "upsert=True)], ordered=False)"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k2'}, {'_id': 'k2', "
            "'value': 2}, upsert=True), ReplaceOne({'_id': 'k3'}, {'_id': 'k3', 'value': 3}, "
            "upsert=True)], ordered=False)"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k4'}, {'_id': 'k4', "
            "'value': 4}, upsert=True)], ordered=False)"
        ),
        "returned 5",
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k0'}, {'_id': 'k0', "
            "'value': 0}, upsert=True)], ordered=False)"
        ),
        "returned 1",
        "returned 0",
        "raised ValueError: batch_size must be from 1 to 1000.",
        "raised ValueError: batch_size must be from 1 to 1000.",
        "client1['example_db']['things'].count_documents({})",
        "returned 5",
        "client1['example_db']['things'].find({})",
        "client1['example_db']['things'].cursor.limit(3)",
        (
            "returned [{'_id': 'k0', 'value': 0}, {'_id': 'k1', 'value': 1}, {'_id': 'k2', "
            "'value': 2}]"
        ),
        "client1['example_db']['missing'].count_documents({})",
        "returned 0",
        "client1['example_db']['missing'].find({})",
        "client1['example_db']['missing'].cursor.limit(1)",
        "returned []",
        "client1['example_db'].list_collections(filter={'name': 'missing'})",
        "returned None",
        "client1['example_db']['dpl_publications'].find_one({'_id': 'example@1'})",
        "returned None",
        (
            "client1['example_db']['dpl_publications'].insert_one({'_id': 'example@1', "
            "'documents': 5})"
        ),
        "returned None",
        "client1['example_db']['dpl_publications'].find_one({'_id': 'example@1'})",
        "returned {'_id': 'example@1', 'documents': 5}",
        (
            "client1['example_db']['dpl_publications'].insert_one({'_id': 'example@0', "
            "'documents': 0})"
        ),
        "returned None",
        "client1['example_db']['dpl_publications'].find({})",
        "client1['example_db']['dpl_publications'].cursor.sort('_id', 1)",
        "returned [{'_id': 'example@0', 'documents': 0}, {'_id': 'example@1', 'documents': 5}]",
        "client1['example_db'].list_collections(filter={'name': 'plain'})",
        "returned None",
        "client1['example_db'].list_collection_names()",
        "client1['example_db'].list_collections(filter={'name': 'plain'})",
        (
            "raised MongoStoreError: ensure collection failed: an existing validator differs. "
            "{'operation': 'ensure collection', 'category': 'an existing validator differs', "
            "'code': None}"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k0'}, {'_id': 'k0', "
            "'value': 0}, upsert=True), ReplaceOne({'_id': 'k1'}, {'_id': 'k1', 'value': 1}, "
            "upsert=True)], ordered=False)"
        ),
        (
            "raised MongoStoreError: bulk upsert failed: the server did not acknowledge the batch. "
            "{'operation': 'bulk upsert', 'category': 'the server did not acknowledge the batch', "
            "'code': None}"
        ),
    ],
    "inspection": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collection_names()",
        "client1['example_db'].command('collStats', 'things')",
        "client1['example_db']['things'].index_information()",
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        (
            "returned [{'collection': 'things', 'documents': 2, 'size_bytes': 200, "
            "'storage_bytes': 4096, 'index_bytes': 8192, 'indexes': ['_id_', 'value_1'], "
            "'validated': True}]"
        ),
        "client1.list_database_names()",
        "client1['example_db'].command('dbStats')",
        "client1['other_db'].command('dbStats')",
        (
            "returned {'example_db': {'data_bytes': 200, 'storage_bytes': 8192, 'index_bytes': "
            "4096, 'collections': 1}, 'other_db': {'data_bytes': 100, 'storage_bytes': 8192, "
            "'index_bytes': 8192, 'collections': 2}}"
        ),
    ],
    "publication": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        (
            "client1['example_db']['dpl_publications'].find_one({'_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "'})"
        ),
        "client1['example_db'].list_collection_names()",
        (
            "client1['example_db'].create_collection('country_year__0123456789ab', "
            "validator={'$jsonSchema': {'bsonType': 'object', 'title': 'example.country_year "
            "contract v1', 'required': ['_id', 'country_iso3', 'year', 'gdp', 'observed', "
            "'recession'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
            "'string'}, 'country_iso3': {'bsonType': 'string'}, 'year': {'bsonType': 'int'}, "
            "'gdp': {'bsonType': ['double', 'null']}, 'observed': {'bsonType': ['date', 'null']}, "
            "'recession': {'bsonType': ['bool', 'null']}}}}, validationLevel='strict', "
            "validationAction='error')"
        ),
        "client1['example_db']['country_year__0123456789ab'].count_documents({})",
        (
            "client1['example_db']['country_year__0123456789ab'].bulk_write([ReplaceOne({'_id': "
            "'[\"PRT\",2020]'}, {'_id': '[\"PRT\",2020]', 'country_iso3': 'PRT', 'year': "
            "2020, 'gdp': 1.5, 'observed': datetime.datetime(2020, 12, 31, 0, 0, "
            "tzinfo=datetime.timezone.utc), 'recession': True}, upsert=True), ReplaceOne({'_id': "
            "'[\"PRT\",2021]'}, {'_id': '[\"PRT\",2021]', 'country_iso3': 'PRT', 'year': "
            "2021, 'gdp': None, 'observed': datetime.datetime(2021, 12, 31, 0, 0, "
            "tzinfo=datetime.timezone.utc), 'recession': False}, upsert=True)], ordered=False)"
        ),
        (
            "client1['example_db']['country_year__0123456789ab'].bulk_write([ReplaceOne({'_id': "
            "'[\"ESP\",2020]'}, {'_id': '[\"ESP\",2020]', 'country_iso3': 'ESP', 'year': "
            "2020, 'gdp': -0.25, 'observed': None, 'recession': None}, upsert=True)], "
            "ordered=False)"
        ),
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client2['example_db'].list_collections(filter={'name': 'country_year__0123456789ab'})",
        "client2['example_db']['country_year__0123456789ab'].count_documents({})",
        "client2['example_db']['country_year__0123456789ab'].find({})",
        "client2['example_db']['country_year__0123456789ab'].cursor.limit(4)",
        (
            "client1['example_db']['dpl_publications'].insert_one({'_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'collection': "
            "'country_year__0123456789ab', 'documents': 3, 'contract_version': 1, 'accepted_at': "
            "'2026-12-07T00:00:02+00:00'})"
        ),
        (
            "client2['example_db']['dpl_publications'].find_one({'_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "'})"
        ),
        (
            "returned {'status': 'published', 'dataset_id': 'example.country_year', "
            "'catalog_sha256': 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
            "'parquet_sha256': '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
            "'content_sha256': 'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', "
            "'documents': 3, 'collection': 'country_year__0123456789ab', 'key': ['country_iso3', "
            "'year'], 'contract_version': 1, 'written': 3, 'gates': {'validator': 'passed', "
            "'count': 'passed', 'content-sha256': 'passed', 'ledger': 'passed'}, 'started_at': "
            "'2026-12-07T00:00:01+00:00', 'finished_at': '2026-12-07T00:00:03+00:00'}"
        ),
        (
            "client1['example_db']['dpl_publications'].find_one({'_id': "
            "'example.country_year@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            "'})"
        ),
        "client2['example_db'].list_collections(filter={'name': 'country_year__0123456789ab'})",
        "client2['example_db']['country_year__0123456789ab'].count_documents({})",
        "client2['example_db']['country_year__0123456789ab'].find({})",
        "client2['example_db']['country_year__0123456789ab'].cursor.limit(4)",
        (
            "returned {'status': 'reused', 'dataset_id': 'example.country_year', 'catalog_sha256': "
            "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', 'parquet_sha256': "
            "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', 'content_sha256': "
            "'b4f6f56c0872f9f3a850a25356061181151e0c26423812d8ed046bf322d2b0d4', 'documents': 3, "
            "'collection': 'country_year__0123456789ab', 'key': ['country_iso3', 'year'], "
            "'contract_version': 1, 'written': 0, 'gates': {'validator': 'passed', 'count': "
            "'passed', 'content-sha256': 'passed'}, 'started_at': '2026-12-07T00:00:04+00:00', "
            "'finished_at': '2026-12-07T00:00:05+00:00'}"
        ),
        "client2['example_db'].list_collections(filter={'name': 'country_year__0123456789ab'})",
        "client2['example_db']['country_year__0123456789ab'].count_documents({})",
        "client2['example_db']['country_year__0123456789ab'].find({})",
        "client2['example_db']['country_year__0123456789ab'].cursor.limit(4)",
        "returned {'validator': 'passed', 'count': 'passed', 'content-sha256': 'passed'}",
    ],
    "fails-connect": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        (
            "raised MongoStoreError: connect failed: the connection settings were rejected by the "
            "driver. {'operation': 'connect', 'category': 'the connection settings were rejected "
            "by the driver', 'code': None} (context suppressed)"
        ),
    ],
    "fails-ping": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('ping')",
        (
            "raised MongoStoreError: ping failed: authentication failed (check the user name and "
            "password) (MongoDB code 8000). {'operation': 'ping', 'category': 'authentication "
            "failed (check the user name and password)', 'code': 8000} (context suppressed)"
        ),
    ],
    "fails-server-info": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('buildInfo')",
        (
            "raised MongoStoreError: server info failed: the free-tier storage quota is exceeded "
            "(MongoDB code 8000). {'operation': 'server info', 'category': 'the free-tier storage "
            "quota is exceeded', 'code': 8000} (context suppressed)"
        ),
    ],
    "fails-roles": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('connectionStatus')",
        (
            "raised MongoStoreError: connection status failed: no server reachable (check the "
            "network access list and host). {'operation': 'connection status', 'category': 'no "
            "server reachable (check the network access list and host)', 'code': None} (context "
            "suppressed)"
        ),
    ],
    "fails-list-collections": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collection_names()",
        (
            "raised MongoStoreError: list collections failed: not authorised for this operation "
            "(MongoDB code 13). {'operation': 'list collections', 'category': 'not authorised for "
            "this operation', 'code': 13} (context suppressed)"
        ),
    ],
    "fails-read-validator": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collections(filter={'name': 'things'})",
        (
            "raised MongoStoreError: read validator failed: no server reachable (check the network "
            "access list and host). {'operation': 'read validator', 'category': 'no server "
            "reachable (check the network access list and host)', 'code': None} (context "
            "suppressed)"
        ),
    ],
    "fails-create-collection": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collection_names()",
        (
            "client1['example_db'].create_collection('new', validator={'$jsonSchema': {'bsonType': "
            "'object', 'required': ['_id'], 'additionalProperties': False, 'properties': {'_id': "
            "{'bsonType': 'string'}, 'value': {'bsonType': ['int', 'null']}}}}, "
            "validationLevel='strict', validationAction='error')"
        ),
        (
            "raised MongoStoreError: create collection failed: the collection already exists "
            "(MongoDB code 48). {'operation': 'create collection', 'category': 'the collection "
            "already exists', 'code': 48} (context suppressed)"
        ),
    ],
    "fails-bulk-upsert-validation": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k0'}, {'_id': 'k0', "
            "'value': 0}, upsert=True), ReplaceOne({'_id': 'k1'}, {'_id': 'k1', 'value': 1}, "
            "upsert=True)], ordered=False)"
        ),
        (
            "raised MongoStoreError: bulk upsert failed: a document failed collection validation "
            "(MongoDB code 121). {'operation': 'bulk upsert', 'category': 'a document failed "
            "collection validation', 'code': 121} (context suppressed)"
        ),
    ],
    "fails-bulk-upsert-unknown": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        (
            "client1['example_db']['things'].bulk_write([ReplaceOne({'_id': 'k0'}, {'_id': 'k0', "
            "'value': 0}, upsert=True), ReplaceOne({'_id': 'k1'}, {'_id': 'k1', 'value': 1}, "
            "upsert=True)], ordered=False)"
        ),
        (
            "raised MongoStoreError: bulk upsert failed: a bulk write was rejected. {'operation': "
            "'bulk upsert', 'category': 'a bulk write was rejected', 'code': None} (context "
            "suppressed)"
        ),
    ],
    "fails-count": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db']['things'].count_documents({})",
        (
            "raised MongoStoreError: count failed: no server reachable (check the network access "
            "list and host). {'operation': 'count', 'category': 'no server reachable (check the "
            "network access list and host)', 'code': None} (context suppressed)"
        ),
    ],
    "fails-read": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db']['things'].find({})",
        (
            "raised MongoStoreError: read failed: the operation exceeded its time limit (MongoDB "
            "code 50). {'operation': 'read', 'category': 'the operation exceeded its time limit', "
            "'code': 50} (context suppressed)"
        ),
    ],
    "fails-read-ledger": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db']['dpl_publications'].find_one({'_id': 'example@1'})",
        (
            "raised MongoStoreError: read ledger failed: namespace not found (MongoDB code 26). "
            "{'operation': 'read ledger', 'category': 'namespace not found', 'code': 26} (context "
            "suppressed)"
        ),
    ],
    "fails-record-acceptance": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db']['dpl_publications'].insert_one({'_id': 'example@1'})",
        (
            "raised MongoStoreError: record acceptance failed: duplicate key (MongoDB code 11000). "
            "{'operation': 'record acceptance', 'category': 'duplicate key', 'code': 11000} "
            "(context suppressed)"
        ),
    ],
    "fails-list-ledger": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db']['dpl_publications'].find({})",
        "client1['example_db']['dpl_publications'].cursor.sort('_id', 1)",
        (
            "raised MongoStoreError: read ledger failed: the server rejected the request (MongoDB "
            "code 2). {'operation': 'read ledger', 'category': 'the server rejected the request', "
            "'code': 2} (context suppressed)"
        ),
    ],
    "fails-collection-stats": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1['example_db'].list_collection_names()",
        "client1['example_db'].command('collStats', 'things')",
        "client1['example_db']['things'].index_information()",
        (
            "raised MongoStoreError: collection stats failed: not authorised for this operation "
            "(MongoDB code 13). {'operation': 'collection stats', 'category': 'not authorised for "
            "this operation', 'code': 13} (context suppressed)"
        ),
    ],
    "fails-list-databases": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.list_database_names()",
        (
            "raised MongoStoreError: list databases failed: not authorised for this operation "
            "(MongoDB code 13). {'operation': 'list databases', 'category': 'not authorised for "
            "this operation', 'code': 13} (context suppressed)"
        ),
    ],
    "fails-database-stats": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.list_database_names()",
        "client1['example_db'].command('dbStats')",
        (
            "raised MongoStoreError: database stats failed: not authorised for this operation "
            "(MongoDB code 13). {'operation': 'database stats', 'category': 'not authorised for "
            "this operation', 'code': 13} (context suppressed)"
        ),
    ],
    "fails-close": [
        (
            "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongodb.net/"
            "', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
            "maxPoolSize=10, appname='example-cluster', retryWrites=True, retryReads=True, "
            "w='majority')"
        ),
        "client1.admin.command('ping')",
        "client1.close()",
        "returned None",
    ],
    "sanitise": [
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: authentication failed (check the user "
            "name and password) (MongoDB code 8000).', 'example', 'authentication failed (check "
            "the user name and password)', 8000)"
        ),
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: authentication failed (check the user "
            "name and password) (MongoDB code 8000).', 'example', 'authentication failed (check "
            "the user name and password)', 8000)"
        ),
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: the free-tier storage quota is exceeded "
            "(MongoDB code 8000).', 'example', 'the free-tier storage quota is exceeded', 8000)"
        ),
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: the command is not available on this "
            "tier (MongoDB code 8000).', 'example', 'the command is not available on this tier', "
            "8000)"
        ),
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: the command is not available on this "
            "tier (MongoDB code 8000).', 'example', 'the command is not available on this tier', "
            "8000)"
        ),
        "OperationFailure {'code': 8000}",
        (
            "returned ('MongoStoreError', 'example failed: Atlas rejected the request (MongoDB "
            "code 8000).', 'example', 'Atlas rejected the request', 8000)"
        ),
        "OperationFailure {'code': 18}",
        (
            "returned ('MongoStoreError', 'example failed: authentication failed (MongoDB code "
            "18).', 'example', 'authentication failed', 18)"
        ),
        "OperationFailure {'code': 13}",
        (
            "returned ('MongoStoreError', 'example failed: not authorised for this operation "
            "(MongoDB code 13).', 'example', 'not authorised for this operation', 13)"
        ),
        "OperationFailure {'code': 11000}",
        (
            "returned ('MongoStoreError', 'example failed: duplicate key (MongoDB code 11000).', "
            "'example', 'duplicate key', 11000)"
        ),
        "OperationFailure {'code': 121}",
        (
            "returned ('MongoStoreError', 'example failed: a document failed collection validation "
            "(MongoDB code 121).', 'example', 'a document failed collection validation', 121)"
        ),
        "OperationFailure {'code': 48}",
        (
            "returned ('MongoStoreError', 'example failed: the collection already exists (MongoDB "
            "code 48).', 'example', 'the collection already exists', 48)"
        ),
        "OperationFailure {'code': 26}",
        (
            "returned ('MongoStoreError', 'example failed: namespace not found (MongoDB code "
            "26).', 'example', 'namespace not found', 26)"
        ),
        "OperationFailure {'code': 50}",
        (
            "returned ('MongoStoreError', 'example failed: the operation exceeded its time limit "
            "(MongoDB code 50).', 'example', 'the operation exceeded its time limit', 50)"
        ),
        "OperationFailure {'code': 115}",
        (
            "returned ('MongoStoreError', 'example failed: the command is not supported here "
            "(MongoDB code 115).', 'example', 'the command is not supported here', 115)"
        ),
        "OperationFailure {'code': 20}",
        (
            "returned ('MongoStoreError', 'example failed: the operation is not allowed (MongoDB "
            "code 20).', 'example', 'the operation is not allowed', 20)"
        ),
        "OperationFailure {'code': 2}",
        (
            "returned ('MongoStoreError', 'example failed: the server rejected the request "
            "(MongoDB code 2).', 'example', 'the server rejected the request', 2)"
        ),
        "OperationFailure {'code': 9999}",
        (
            "returned ('MongoStoreError', 'example failed: the server rejected the request "
            "(MongoDB code 9999).', 'example', 'the server rejected the request', 9999)"
        ),
        "OperationFailure {'code': True}",
        (
            "returned ('MongoStoreError', 'example failed: unexpected OperationFailure.', "
            "'example', 'unexpected OperationFailure', None)"
        ),
        "OperationFailure {'code': '18'}",
        (
            "returned ('MongoStoreError', 'example failed: unexpected OperationFailure.', "
            "'example', 'unexpected OperationFailure', None)"
        ),
        "OperationFailure {'code': None}",
        (
            "returned ('MongoStoreError', 'example failed: unexpected OperationFailure.', "
            "'example', 'unexpected OperationFailure', None)"
        ),
        "BulkWriteError {'details': {'writeErrors': [{'code': 121}]}}",
        (
            "returned ('MongoStoreError', 'example failed: a document failed collection validation "
            "(MongoDB code 121).', 'example', 'a document failed collection validation', 121)"
        ),
        "BulkWriteError {'details': {'writeErrors': [{'code': 99999}, {'code': 121}]}}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected (MongoDB code "
            "99999).', 'example', 'a bulk write was rejected', 99999)"
        ),
        "BulkWriteError {'details': {'writeErrors': [{'code': False}]}}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected.', 'example', "
            "'a bulk write was rejected', None)"
        ),
        "BulkWriteError {'details': {'writeErrors': ['not a mapping']}}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected.', 'example', "
            "'a bulk write was rejected', None)"
        ),
        "BulkWriteError {'details': {'writeErrors': []}}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected.', 'example', "
            "'a bulk write was rejected', None)"
        ),
        "BulkWriteError {'details': None}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected.', 'example', "
            "'a bulk write was rejected', None)"
        ),
        "BulkWriteError {'code': 65}",
        (
            "returned ('MongoStoreError', 'example failed: a bulk write was rejected.', 'example', "
            "'a bulk write was rejected', None)"
        ),
        "ServerSelectionTimeoutError {}",
        (
            "returned ('MongoStoreError', 'example failed: no server reachable (check the network "
            "access list and host).', 'example', 'no server reachable (check the network access "
            "list and host)', None)"
        ),
        "NetworkTimeout {}",
        (
            "returned ('MongoStoreError', 'example failed: no server reachable (check the network "
            "access list and host).', 'example', 'no server reachable (check the network access "
            "list and host)', None)"
        ),
        "AutoReconnect {}",
        (
            "returned ('MongoStoreError', 'example failed: no server reachable (check the network "
            "access list and host).', 'example', 'no server reachable (check the network access "
            "list and host)', None)"
        ),
        "ConfigurationError {}",
        (
            "returned ('MongoStoreError', 'example failed: the connection settings were rejected "
            "by the driver.', 'example', 'the connection settings were rejected by the driver', "
            "None)"
        ),
        "InvalidURI {}",
        (
            "returned ('MongoStoreError', 'example failed: the connection settings were rejected "
            "by the driver.', 'example', 'the connection settings were rejected by the driver', "
            "None)"
        ),
        "CursorNotFound {}",
        (
            "returned ('MongoStoreError', 'example failed: unexpected CursorNotFound.', 'example', "
            "'unexpected CursorNotFound', None)"
        ),
        "returned True",
        "returned 'read failed: a category (MongoDB code 0).'",
        (
            "raised MongoStoreError: guarded operation failed: authentication failed (MongoDB code "
            "18). {'operation': 'guarded operation', 'category': 'authentication failed', 'code': "
            "18} (context suppressed)"
        ),
        (
            "raised MongoStoreError: read failed: a category. {'operation': 'read', 'category': 'a "
            "category', 'code': None}"
        ),
        (
            "raised MongoStoreError: guarded operation failed: unexpected ValueError. "
            "{'operation': 'guarded operation', 'category': 'unexpected ValueError', 'code': None} "
            "(context suppressed)"
        ),
    ],
}

ATLAS_FROZEN: dict[str, list[str]] = {
    "session": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "False, 'mongodb_version': '8.0.4', 'free_tier': True, 'srv_host': "
            "'example-cluster.ab12cd.mongodb.net', 'is_free': True}"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/accessList?itemsPerPage=500', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "returned {'entries': 5, 'open_to_world': 3, 'permanent_entries': 3, "
            "'temporary_entries': 2}"
        ),
        (
            "transport('POST', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
            '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", "comment": '
            '"data-platform-lab CI runner (temporary)", "deleteAfterDate": '
            '"2026-12-07T12:30:00Z"}]\', 20.0)'
        ),
        "returned '2026-12-07T12:30:00Z'",
        (
            "transport('POST', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
            '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "2001:4860:4860::8844", '
            '"comment": "data-platform-lab CI runner (temporary)", "deleteAfterDate": '
            '"2026-12-07T18:00:00Z"}]\', 20.0)'
        ),
        "returned '2026-12-07T18:00:00Z'",
        (
            "transport('POST', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
            '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", "comment": '
            '"data-platform-lab CI runner (temporary)", "deleteAfterDate": '
            '"2026-12-07T13:05:00+01:00"}]\', 20.0)'
        ),
        "returned '2026-12-07T13:05:00+01:00'",
        (
            "transport('POST', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
            '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", "comment": '
            '"data-platform-lab CI runner (temporary)", "deleteAfterDate": '
            '"2026-12-07T12:05:00"}]\', 20.0)'
        ),
        "returned '2026-12-07T12:05:00'",
        (
            "transport('DELETE', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012"
            "34567/accessList/8.8.4.4', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        "returned True",
        (
            "transport('DELETE', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012"
            "34567/accessList/2001%3A4860%3A4860%3A%3A8844', {'Authorization': 'Bearer "
            "example-access-token', 'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        "returned True",
        (
            "transport('DELETE', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012"
            "34567/accessList/8.8.4.4', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        "returned False",
    ],
    "options": [
        (
            "transport('POST', 'https://atlas.example.test/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 5.5)"
        ),
        (
            "transport('GET', 'https://atlas.example.test/api/atlas/v2/groups/0123456789abcdef01234"
            "567/clusters/Example%20Cluster%2F1', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 5.5)"
        ),
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "False, 'mongodb_version': '8.0.4', 'free_tier': True, 'srv_host': "
            "'example-cluster.ab12cd.mongodb.net', 'is_free': True}"
        ),
        (
            "transport('GET', 'https://atlas.example.test/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList?itemsPerPage=500', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 5.5)"
        ),
        (
            "returned {'entries': 5, 'open_to_world': 3, 'permanent_entries': 3, "
            "'temporary_entries': 2}"
        ),
    ],
    "refused-inputs": [
        "grant for 4 minutes",
        "raised ValueError: minutes must be from 5 to 360.",
        "grant for 361 minutes",
        "raised ValueError: minutes must be from 5 to 360.",
        "grant '10.0.0.1'",
        "raised ValueError: The runner address must be a public address.",
        "grant '0.0.0.0'",
        "raised ValueError: The runner address must be a public address.",
        "grant '1.2.3.0/24'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "grant 'not an address'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "grant '::1'",
        "raised ValueError: The runner address must be a public address.",
        "revoke '192.168.1.1'",
        "raised ValueError: The runner address must be a public address.",
        "revoke '100.64.0.1'",
        "raised ValueError: The runner address must be a public address.",
        "revoke ''",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
    ],
    "fails-token-rejected": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 401, INVALID_CREDENTIALS). "
            "{'operation': 'token', 'status': 401, 'error_code': 'INVALID_CREDENTIALS'}"
        ),
    ],
    "fails-token-unreachable": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (no response). {'operation': 'token', "
            "'status': None, 'error_code': None}"
        ),
    ],
    "fails-token-created": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 201). {'operation': 'token', "
            "'status': 201, 'error_code': None}"
        ),
    ],
    "fails-token-not-json": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'token', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'} (context "
            "suppressed)"
        ),
    ],
    "fails-token-not-an-object": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'token', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'} (context "
            "suppressed)"
        ),
    ],
    "fails-token-missing": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'token', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'} (context "
            "suppressed)"
        ),
    ],
    "fails-token-empty": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'token', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'}"
        ),
    ],
    "fails-token-not-text": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API token failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'token', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'}"
        ),
    ],
    "fails-cluster-not-found": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 404, CLUSTER_NOT_FOUND). "
            "{'operation': 'read cluster', 'status': 404, 'error_code': 'CLUSTER_NOT_FOUND'}"
        ),
    ],
    "fails-cluster-unreachable": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (no response). {'operation': "
            "'read cluster', 'status': None, 'error_code': None}"
        ),
    ],
    "fails-cluster-code-lowercase": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 500). {'operation': 'read "
            "cluster', 'status': 500, 'error_code': None}"
        ),
    ],
    "fails-cluster-code-too-long": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 503). {'operation': 'read "
            "cluster', 'status': 503, 'error_code': None}"
        ),
    ],
    "fails-cluster-code-not-text": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 502). {'operation': 'read "
            "cluster', 'status': 502, 'error_code': None}"
        ),
    ],
    "fails-cluster-error-not-json": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 500). {'operation': 'read "
            "cluster', 'status': 500, 'error_code': None}"
        ),
    ],
    "fails-cluster-error-a-list": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 400). {'operation': 'read "
            "cluster', 'status': 400, 'error_code': None}"
        ),
    ],
    "fails-cluster-not-json": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'read cluster', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'} "
            "(context suppressed)"
        ),
    ],
    "fails-cluster-not-an-object": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read cluster failed (HTTP 200, UNREADABLE_RESPONSE). "
            "{'operation': 'read cluster', 'status': 200, 'error_code': 'UNREADABLE_RESPONSE'}"
        ),
    ],
    "fails-cluster-empty": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "returned {'cluster': '', 'instance_size': None, 'provider': None, 'backing_provider': "
            "None, 'region': None, 'state': None, 'paused': None, 'mongodb_version': None, "
            "'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
    ],
    "fails-cluster-no-content": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/clusters/example-cluster', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
        ),
        (
            "returned {'cluster': '', 'instance_size': None, 'provider': None, 'backing_provider': "
            "None, 'region': None, 'state': None, 'paused': None, 'mongodb_version': None, "
            "'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
    ],
    "fails-access-list-forbidden": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/accessList?itemsPerPage=500', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API read access list failed (HTTP 403, "
            "USER_UNAUTHORIZED). {'operation': 'read access list', 'status': 403, 'error_code': "
            "'USER_UNAUTHORIZED'}"
        ),
    ],
    "fails-access-list-not-an-object": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/accessList?itemsPerPage=500', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "returned {'entries': 0, 'open_to_world': 0, 'permanent_entries': 0, "
            "'temporary_entries': 0}"
        ),
    ],
    "fails-access-list-empty": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012345"
            "67/accessList?itemsPerPage=500', {'Authorization': 'Bearer example-access-token', "
            "'Accept': 'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "returned {'entries': 0, 'open_to_world': 0, 'permanent_entries': 0, "
            "'temporary_entries': 0}"
        ),
    ],
    "fails-grant-conflict": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('POST', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef01234"
            "567/accessList', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
            '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", "comment": '
            '"data-platform-lab CI runner (temporary)", "deleteAfterDate": '
            '"2026-12-07T12:30:00Z"}]\', 20.0)'
        ),
        (
            "raised AtlasApiError: Atlas API add access entry failed (HTTP 409, "
            "DUPLICATE_CLUSTER_NAME). {'operation': 'add access entry', 'status': 409, "
            "'error_code': 'DUPLICATE_CLUSTER_NAME'}"
        ),
    ],
    "fails-revoke-failed": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('DELETE', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012"
            "34567/accessList/8.8.4.4', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API remove access entry failed (HTTP 500). {'operation': "
            "'remove access entry', 'status': 500, 'error_code': None}"
        ),
    ],
    "fails-revoke-not-json": [
        (
            "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', {'Authorization': "
            "\"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example0001')\", 'Accept': "
            "'application/json', 'Content-Type': 'application/x-www-form-urlencoded'}, "
            "b'grant_type=client_credentials', 20.0)"
        ),
        (
            "transport('DELETE', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef012"
            "34567/accessList/8.8.4.4', {'Authorization': 'Bearer example-access-token', 'Accept': "
            "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
        ),
        (
            "raised AtlasApiError: Atlas API remove access entry failed (HTTP 200, "
            "UNREADABLE_RESPONSE). {'operation': 'remove access entry', 'status': 200, "
            "'error_code': 'UNREADABLE_RESPONSE'} (context suppressed)"
        ),
    ],
    "parse-cluster": [
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "False, 'mongodb_version': '8.0.4', 'free_tier': True, 'srv_host': "
            "'example-cluster.ab12cd.mongodb.net', 'is_free': True}"
        ),
        (
            "returned {'cluster': '', 'instance_size': None, 'provider': None, 'backing_provider': "
            "None, 'region': None, 'state': None, 'paused': None, 'mongodb_version': None, "
            "'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
        (
            "returned {'cluster': 'example-cluster', 'instance_size': None, 'provider': None, "
            "'backing_provider': None, 'region': None, 'state': None, 'paused': None, "
            "'mongodb_version': None, 'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': None, 'region': None, 'state': None, 'paused': True, "
            "'mongodb_version': None, 'free_tier': True, 'srv_host': "
            "'example-cluster.ab12cd.mongodb.net', 'is_free': True}"
        ),
        (
            "returned {'cluster': '5', 'instance_size': 'M2', 'provider': None, "
            "'backing_provider': None, 'region': 'EXAMPLE_REGION_1', 'state': None, 'paused': "
            "None, 'mongodb_version': None, 'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
        (
            "returned {'cluster': '', 'instance_size': None, 'provider': None, 'backing_provider': "
            "None, 'region': None, 'state': 'PAUSED', 'paused': None, 'mongodb_version': '7.0.12', "
            "'free_tier': False, 'srv_host': 'example-cluster.ab12cd.mongodb.net', 'is_free': "
            "False}"
        ),
        (
            "returned {'cluster': '', 'instance_size': None, 'provider': None, 'backing_provider': "
            "None, 'region': None, 'state': None, 'paused': None, 'mongodb_version': None, "
            "'free_tier': False, 'srv_host': None, 'is_free': False}"
        ),
    ],
    "require-free-tier": [
        "tier with {}",
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "False, 'mongodb_version': '8.0.4', 'free_tier': True, 'host_matches': True, "
            "'evidence': 'atlas-admin-api'}"
        ),
        "tier with {'srv_host': None}",
        "raised TierRejected: The Atlas cluster does not match the configured host.",
        "tier with {'srv_host': 'other.zz99yy.mongodb.net'}",
        "raised TierRejected: The Atlas cluster does not match the configured host.",
        "tier with {'srv_host': 'EXAMPLE-CLUSTER.AB12CD.MONGODB.NET'}",
        "raised TierRejected: The Atlas cluster does not match the configured host.",
        "tier with {'instance_size': 'M10'}",
        "raised TierRejected: The cluster tier is M10, not M0; hosted writes are refused.",
        "tier with {'instance_size': None}",
        "raised TierRejected: The cluster tier is unknown, not M0; hosted writes are refused.",
        "tier with {'paused': True}",
        "raised TierRejected: The cluster is paused.",
        "tier with {'paused': None}",
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "None, 'mongodb_version': '8.0.4', 'free_tier': True, 'host_matches': True, "
            "'evidence': 'atlas-admin-api'}"
        ),
        "tier with {'instance_size': 'M10', 'paused': True}",
        "raised TierRejected: The cluster tier is M10, not M0; hosted writes are refused.",
    ],
    "inputs-and-errors": [
        "address ' 8.8.8.8 '",
        "returned '8.8.8.8'",
        "address '8.8.4.4'",
        "returned '8.8.4.4'",
        "address '2001:4860:4860::8844'",
        "returned '2001:4860:4860::8844'",
        "address '2001:4860:4860:0:0:0:0:8844'",
        "returned '2001:4860:4860::8844'",
        "address '203.0.113.7'",
        "raised ValueError: The runner address must be a public address.",
        "address '10.0.0.1'",
        "raised ValueError: The runner address must be a public address.",
        "address '127.0.0.1'",
        "raised ValueError: The runner address must be a public address.",
        "address '169.254.1.1'",
        "raised ValueError: The runner address must be a public address.",
        "address '100.64.0.1'",
        "raised ValueError: The runner address must be a public address.",
        "address '0.0.0.0'",
        "raised ValueError: The runner address must be a public address.",
        "address '::'",
        "raised ValueError: The runner address must be a public address.",
        "address '::1'",
        "raised ValueError: The runner address must be a public address.",
        "address 'fe80::1'",
        "raised ValueError: The runner address must be a public address.",
        "address '1.2.3.0/24'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "address '8.8.8.8/32'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "address ''",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "address 'x'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "address '999.1.1.1'",
        "raised ValueError: The runner address must be a single IP address. (context suppressed)",
        "returned 'Atlas API token failed (no response).'",
        "returned 'Atlas API token failed (HTTP 401).'",
        "returned 'Atlas API read cluster failed (HTTP 404, CLUSTER_NOT_FOUND).'",
        "returned 'Atlas API revoke failed (HTTP 0).'",
        "returned 'Atlas API grant failed (HTTP 500).'",
    ],
    "urllib-ok": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        'returned (200, b\'{"access_token": "example-access-token"}\')',
    ],
    "urllib-no-content": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        "returned (204, b'')",
    ],
    "urllib-http-error": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        'returned (409, b\'{"errorCode": "DUPLICATE_CLUSTER_NAME"}\')',
    ],
    "urllib-url-error": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        "returned (0, b'')",
    ],
    "urllib-timeout": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        "returned (0, b'')",
    ],
    "urllib-os-error": [
        (
            "urlopen(Request('POST', 'https://atlas.example.test/api/oauth/token', "
            "headers={'Authorization': 'Bearer example', 'Accept': 'application/json'}, "
            "data=b'grant_type=client_credentials'), timeout=7.5)"
        ),
        "returned (0, b'')",
    ],
    "urllib-default-transport": [
        (
            "urlopen(Request('POST', 'https://cloud.mongodb.com/api/oauth/token', "
            "headers={'Authorization': \"Basic base64('mdb_sa_id_example0001:mdb_sa_sk_example000"
            "1')\", 'Accept': 'application/json', 'Content-type': "
            "'application/x-www-form-urlencoded'}, data=b'grant_type=client_credentials'), "
            "timeout=20.0)"
        ),
        (
            "urlopen(Request('GET', 'https://cloud.mongodb.com/api/atlas/v2/groups/0123456789abcdef"
            "01234567/clusters/example-cluster', headers={'Authorization': 'Bearer "
            "example-access-token', 'Accept': 'application/vnd.atlas.2024-08-05+json'}, "
            "data=None), timeout=20.0)"
        ),
        (
            "returned {'cluster': 'example-cluster', 'instance_size': 'M0', 'provider': 'TENANT', "
            "'backing_provider': 'AWS', 'region': 'EXAMPLE_REGION_1', 'state': 'IDLE', 'paused': "
            "False, 'mongodb_version': '8.0.4', 'free_tier': True, 'srv_host': "
            "'example-cluster.ab12cd.mongodb.net', 'is_free': True}"
        ),
    ],
}

CONSTANTS_FROZEN: dict[str, object] = {
    "LEDGER": "dpl_publications",
    "MAX_BATCH": 1000,
    "schema_enforcement": "server",
    "BASE_URL": "https://cloud.mongodb.com",
    "TOKEN_PATH": "/api/oauth/token",
    "CLUSTER_MEDIA": "application/vnd.atlas.2024-08-05+json",
    "ACCESS_MEDIA": "application/vnd.atlas.2025-03-12+json",
    "FREE_INSTANCE": "M0",
    "MAX_MINUTES": 360,
    "COMMENT": "data-platform-lab CI runner (temporary)",
}


# Tests ------------------------------------------------------------------------------------

FROZEN: dict[str, dict[str, list[str]]] = {
    "publication": PUBLICATION_FROZEN,
    "store": STORE_FROZEN,
    "atlas": ATLAS_FROZEN,
}
SCENARIOS: dict[str, Callable[[Any], dict[str, list[str]]]] = {
    "publication": publication_cases,
    "store": store_cases,
    "atlas": atlas_cases,
}


@pytest.fixture(scope="module")
def logs() -> dict[str, dict[str, list[str]]]:
    return {area: scenario(CONNECTORS) for area, scenario in SCENARIOS.items()}


@pytest.mark.parametrize(
    ("area", "case"), [(area, case) for area, frozen in FROZEN.items() for case in frozen]
)
def test_logs_are_frozen(logs: dict[str, dict[str, list[str]]], area: str, case: str) -> None:
    assert logs[area][case] == FROZEN[area][case]


def test_every_case_is_frozen(logs: dict[str, dict[str, list[str]]]) -> None:
    assert {area: list(cases) for area, cases in logs.items()} == {
        area: list(cases) for area, cases in FROZEN.items()
    }


def test_constants_are_frozen() -> None:
    assert constants(CONNECTORS) == CONSTANTS_FROZEN
