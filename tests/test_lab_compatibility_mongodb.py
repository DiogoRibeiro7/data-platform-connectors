"""Byte-equality with data-platform-lab for the MongoDB capability probes and quota figures.

Every command the capability probes send to PyMongo (the probe collections and their options,
the documents, filters and pipelines, the Atlas Search and Vector Search index definitions and
requests, and the cleanup), the probe results, the capability reports and the quota
measurements must not change when the lab starts importing these modules from here: the
lab's cluster has run these probes, and its reports and quota figures are compared with earlier
ones. The scenarios below drive ``document.mongodb.capabilities`` and ``document.mongodb.quota``
through a real ``MongoDocumentStore`` whose driver is a recording stand-in for ``pymongo`` and
the server behind it, with a fake clock. Each case is a log, in order, of every call made on the
stand-ins (arguments shown by ``repr``; a long one by its length, SHA-256 and first characters)
and of what each step returned or raised, or the report it described.

The same code was run against the lab's ``mongodb/capabilities.py`` and ``mongodb/quota.py``
(with its ``mongodb/store.py``, ``config/mongodb.py``, ``config/providers.py`` and ``vector.py``)
at ``SOURCE_COMMIT``, a ``git archive`` export of ``python/src`` with DataExcept 1.2.0, on
Python 3.11, 3.12, 3.13 and 3.14, which agreed; its results are frozen in ``LAB_FROZEN``.

The lab seeds its synthetic probe vectors with ``LAB_SEED``. Here the seed is the module global
``capabilities.VECTOR_SEED``, ``"dpl-probe"`` by default and read on every call; the lab's cases
run with it set to ``LAB_SEED``, as the lab sets it, and give the lab's bytes.
``DEFAULT_SEED_FROZEN`` holds the vector cases with the default seed: they were computed by this
package when the seed became a setting, not by the lab. Every other identifier is a neutral
example, and the password in the MongoDB URI is recorded as ``<password>``.
"""

from __future__ import annotations

import copy
import hashlib
import math
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from operator import itemgetter
from pathlib import Path
from types import FunctionType, SimpleNamespace
from typing import Any

import pytest
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.document.mongodb import capabilities as connectors_capabilities
from data_platform_connectors.document.mongodb import quota as connectors_quota
from data_platform_connectors.document.mongodb import settings as mongodb_settings
from data_platform_connectors.document.mongodb import store as mongodb_store
from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
LAB_SEED = "dpl-mongodb"
"""The seed the lab's ``_vectors`` passes at ``SOURCE_COMMIT``; the lab sets ``VECTOR_SEED``."""


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# mongodb/capabilities.py and mongodb/quota.py (with its mongodb/store.py, config/mongodb.py,
# config/providers.py and vector.py) at SOURCE_COMMIT. Each scenario takes ``modules``, the
# modules it drives in the roles the lab's play (``capabilities``, ``quota``, ``store`` for
# ``MongoDocumentStore``, ``settings`` for ``resolve_mongodb`` and ``PROVIDER_ID``, ``registry``
# for ``assess``, and ``model``, the provider model), and ``register``, which makes a mapping of
# providers the registry that ``provider`` and ``assess`` read. Every input is a neutral example.

LONG = 1500
"""An argument or result whose ``repr`` is longer is logged as its length, SHA-256 and start."""
HOST = "example-cluster.ab12cd.mongodb.net"
CLUSTER = "example-cluster"
USER = "example_user"
PASSWORD = "example-password-1"
DATABASE = "example_db"
OTHER_DATABASE = "example_other"
ENVIRON = {
    "MONGODB_HOST": HOST,
    "MONGODB_USERNAME": USER,
    "MONGODB_PASSWORD": PASSWORD,
    "MONGODB_DATABASE": DATABASE,
    "MONGODB_CLUSTER": CLUSTER,
}
NOW = datetime(2026, 12, 7, 12, 0, 0, 654321, tzinfo=UTC)
Answers = list[tuple[str, list[Any]]]
Prepare = Callable[["_Server"], None] | None


def _shown(value: Any) -> str:
    """``repr`` without memory addresses, the password hidden and a long one shortened."""
    if isinstance(value, FunctionType):
        text = f"<function {value.__qualname__}>"
    else:
        text = repr(value)
        if text == object.__repr__(value):
            text = f"<{type(value).__name__}>"
    text = text.replace(PASSWORD, "<password>")
    if len(text) <= LONG:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"<{len(text)} characters, sha256 {digest}, from {text[:60]!r}>"


def _raised(error: BaseException) -> str:
    return f"raised {type(error).__name__}: {error}"


class _Log:
    """Every call made on a stand-in and every outcome, in order, as strings."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def record(self, path: str, /, *args: Any, **kwargs: Any) -> str:
        shown = [_shown(item) for item in args]
        shown += [f"{key}={_shown(item)}" for key, item in kwargs.items()]
        line = f"{path}({', '.join(shown)})"
        self.log.append(line)
        return line

    def step(self, function: Callable[[], Any], show: Callable[[Any], str] = _shown) -> Any:
        """Run ``function`` and log what it returned (as ``show`` shows it) or raised; ``None``
        if it raised."""
        try:
            result = function()
        except Exception as error:
            self.log.append(_raised(error))
            return None
        self.log.append(f"returned {show(result)}")
        return result


def _described(function: Callable[[], Any]) -> Any:
    """What ``function()`` returned, or the error it raised as one line."""
    try:
        return function()
    except Exception as error:
        return _raised(error)


@contextmanager
def _patched(module: Any, name: str, replacement: Any) -> Iterator[None]:
    original = getattr(module, name)
    setattr(module, name, replacement)
    try:
        yield
    finally:
        setattr(module, name, original)


class _Time:
    """A stand-in for :mod:`time`: ``sleep`` is logged and moves the clock on at once."""

    def __init__(self, log: _Log) -> None:
        self.log = log
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.0015
        return self.now

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.log.record("time.sleep", seconds)
        self.now += seconds


class _Now:
    """A stand-in for ``datetime.datetime`` in the quota module: ``now`` is ``NOW``, logged."""

    def __init__(self, log: _Log) -> None:
        self.log = log

    def now(self, *args: Any, **kwargs: Any) -> datetime:
        self.log.record("datetime.now", *args, **kwargs)
        return NOW


class _Vectors:
    """The ``vector`` module the capabilities module uses, with its calls logged."""

    def __init__(self, log: _Log, module: Any) -> None:
        self.log, self.module = log, module

    def synthetic_vectors(self, *args: Any, **kwargs: Any) -> Any:
        self.log.record("vector.synthetic_vectors", *args, **kwargs)
        return self.module.synthetic_vectors(*args, **kwargs)

    def nearest(self, *args: Any, **kwargs: Any) -> Any:
        self.log.record("vector.nearest", *args, **kwargs)
        return self.module.nearest(*args, **kwargs)


class OperationFailure(Exception):
    """What PyMongo raises for a server error: a message and the numeric ``code``."""

    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


class AutoReconnect(Exception):
    """What PyMongo raises when the connection drops: no code."""


class _Edit:
    """An answer that changes what the server would have returned."""

    def __init__(self, change: Callable[[Any], Any]) -> None:
        self.change = change


_BSON_TYPES: dict[str, Callable[[Any], bool]] = {
    "string": lambda value: isinstance(value, str),
    "int": lambda value: type(value) is int and -(2**31) <= value < 2**31,
}


def _valid(schema: Mapping[str, Any], document: Mapping[str, Any]) -> bool:
    """Whether ``document`` satisfies a ``$jsonSchema`` of the kind the probes create."""
    if any(name not in document for name in schema.get("required", [])):
        return False
    properties = schema.get("properties", {})
    if schema.get("additionalProperties") is False and set(document) - set(properties):
        return False
    return all(
        _BSON_TYPES[spec["bsonType"]](document[name])
        for name, spec in properties.items()
        if name in document
    )


def _evaluate(expression: Any, document: Mapping[str, Any], variables: Mapping[str, Any]) -> Any:
    """An aggregation expression of the kinds the probes send, evaluated as MongoDB does."""
    if isinstance(expression, str) and expression.startswith("$$"):
        return variables[expression[2:]]
    if isinstance(expression, str) and expression.startswith("$"):
        return document[expression[1:]]
    if isinstance(expression, list):
        return [_evaluate(item, document, variables) for item in expression]
    if not isinstance(expression, dict):
        return expression
    ((name, argument),) = expression.items()
    if name == "$reduce":
        value = _evaluate(argument["initialValue"], document, variables)
        for this in _evaluate(argument["input"], document, variables):
            value = _evaluate(argument["in"], document, {**variables, "value": value, "this": this})
        return value
    values = _evaluate(argument, document, variables)
    if name == "$range":
        return list(range(values[0], values[1]))
    if name == "$arrayElemAt":
        return values[0][values[1]]
    if name == "$sqrt":
        return math.sqrt(values)
    if name == "$divide":
        return values[0] / values[1]
    result = values[0]
    for value in values[1:]:
        result = result + value if name == "$add" else result * value
    assert name in {"$add", "$multiply"}, name
    return result


def _matches(value: Any, condition: Any) -> bool:
    if isinstance(condition, dict):
        return all(name == "$gte" and value >= bound for name, bound in condition.items())
    return bool(value == condition)


def _cosine(left: list[float], right: list[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    return dot / (math.sqrt(sum(a * a for a in left)) * math.sqrt(sum(b * b for b in right)))


def _aggregate(
    documents: list[dict[str, Any]],
    pipeline: list[Mapping[str, Any]],
    search: Callable[[str, Mapping[str, Any]], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Run the stages the probes send, in order, over copies of the collection's documents."""
    for stage in pipeline:
        ((name, spec),) = stage.items()
        if name in {"$search", "$vectorSearch"}:
            documents = search(name, spec)
        elif name == "$match":
            documents = [
                item
                for item in documents
                if all(_matches(item.get(field), condition) for field, condition in spec.items())
            ]
        elif name == "$group":
            groups: dict[Any, dict[str, Any]] = {}
            for item in documents:
                key = _evaluate(spec["_id"], item, {})
                group = groups.setdefault(key, {**dict.fromkeys(spec, 0), "_id": key})
                for field, accumulator in spec.items():
                    if field != "_id":
                        group[field] += _evaluate(accumulator["$sum"], item, {})
            documents = list(groups.values())
        elif name == "$sort":
            for field, direction in reversed(list(spec.items())):
                documents = sorted(documents, key=itemgetter(field), reverse=direction == -1)
        elif name == "$limit":
            documents = documents[:spec]
        else:
            assert name == "$project", name
            documents = [
                {
                    "_id": item["_id"],
                    **{
                        field: item[field] if value == 1 else _evaluate(value, item, {})
                        for field, value in spec.items()
                        if field != "_id"
                    },
                }
                for item in documents
            ]
    return documents


class _Server:
    """A recording stand-in for the ``pymongo`` module and the one server behind it.

    Clients are named ``client<n>``, and every call is logged with the path it was made
    through, such as ``client1['example_db']['dpl_probe_texts'].find``. A call is answered by
    the first of ``answers`` whose text occurs in its logged form: its next item, the last one
    repeating. An exception is raised, an :class:`_Edit` changes the server's own answer, and
    anything else is returned. Without a match the server answers as MongoDB would from what it
    holds: documents (``$jsonSchema`` validation, unique ``_id``), collection options, views,
    transactions, change events, text indexes, Atlas Search indexes (each built through the
    states of ``builds``, one per poll by name), statistics and the aggregation stages the
    probes use.
    """

    def __init__(self, log: _Log, clock: _Time, answers: Answers | None = None) -> None:
        self.log, self.clock = log, clock
        self.answers = [(text, list(items)) for text, items in answers or []]
        self.databases: dict[str, dict[str, dict[Any, dict[str, Any]]]] = {
            DATABASE: {"example_things": {"k0": {"_id": "k0", "value": 0}}}
        }
        self.options: dict[tuple[str, str], dict[str, Any]] = {}
        self.views: set[tuple[str, str]] = set()
        self.text_indexes: set[tuple[str, str]] = set()
        self.search: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.builds = ["PENDING", "READY"]
        self.roles: list[dict[str, str]] = [{"role": "readWrite", "db": DATABASE}]
        self.stats: dict[str, dict[str, Any]] = {}
        self.streams: list[_Stream] = []
        self.counts = {"client": 0, "session": 0, "stream": 0, "index": 0, "event": 0}

    def next(self, kind: str) -> int:
        self.counts[kind] += 1
        return self.counts[kind]

    def call(self, path: str, default: Callable[[], Any], /, *args: Any, **kwargs: Any) -> Any:
        line = self.log.record(path, *args, **kwargs)
        for text, items in self.answers:
            if text in line:
                item = items.pop(0) if len(items) > 1 else items[0]
                if isinstance(item, BaseException):
                    raise item
                if isinstance(item, _Edit):
                    return item.change(default())
                return copy.deepcopy(item)
        return default()

    def index(
        self, name: str, kind: str, definition: Mapping[str, Any], builds: list[str]
    ) -> dict[str, Any]:
        """A search index as the server keeps it; ``builds`` are the states it reports."""
        return {
            "id": f"{self.next('index'):024x}",
            "name": name,
            "type": kind,
            "definition": copy.deepcopy(dict(definition)),
            "builds": list(builds),
        }

    def MongoClient(self, *args: Any, **kwargs: Any) -> Any:
        return self.call(
            "MongoClient", lambda: _Client(self, f"client{self.next('client')}"), *args, **kwargs
        )


class _Admin:
    def __init__(self, server: _Server, path: str) -> None:
        self.server, self.path = server, path

    def command(self, *args: Any, **kwargs: Any) -> Any:
        replies: dict[str, dict[str, Any]] = {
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
                    "authenticatedUsers": [{"user": USER, "db": "admin"}],
                    "authenticatedUserRoles": copy.deepcopy(self.server.roles),
                },
                "ok": 1.0,
            },
        }
        return self.server.call(f"{self.path}.command", lambda: replies[args[0]], *args, **kwargs)


class _Client:
    def __init__(self, server: _Server, path: str) -> None:
        self.server, self.path = server, path
        self.admin = _Admin(server, f"{path}.admin")

    def __repr__(self) -> str:
        return self.path

    def __getitem__(self, name: str) -> _Database:
        return _Database(self.server, name, f"{self.path}[{name!r}]")

    def list_database_names(self, *args: Any, **kwargs: Any) -> Any:
        def names() -> list[str]:
            held = [name for name, collections in self.server.databases.items() if collections]
            return [*held, "admin", "config", "local"]

        return self.server.call(f"{self.path}.list_database_names", names, *args, **kwargs)

    def start_session(self, *args: Any, **kwargs: Any) -> Any:
        def start() -> _Session:
            return _Session(self.server, f"{self.path}.session{self.server.next('session')}")

        return self.server.call(f"{self.path}.start_session", start, *args, **kwargs)

    def close(self, *args: Any, **kwargs: Any) -> Any:
        return self.server.call(f"{self.path}.close", lambda: None, *args, **kwargs)


class _Database:
    def __init__(self, server: _Server, name: str, path: str) -> None:
        self.server, self.name, self.path = server, name, path

    def __repr__(self) -> str:
        return self.path

    def __getitem__(self, name: str) -> _Collection:
        return _Collection(self.server, self.name, name, f"{self.path}[{name!r}]")

    def _collections(self) -> dict[str, dict[Any, dict[str, Any]]]:
        return self.server.databases.get(self.name, {})

    def list_collection_names(self, *args: Any, **kwargs: Any) -> Any:
        def names() -> list[str]:
            kind = (kwargs.get("filter") or {}).get("type")
            return [
                name
                for name in self._collections()
                if kind != "collection" or (self.name, name) not in self.server.views
            ]

        return self.server.call(f"{self.path}.list_collection_names", names, *args, **kwargs)

    def list_collections(self, *args: Any, **kwargs: Any) -> Any:
        def found() -> list[dict[str, Any]]:
            name = kwargs["filter"]["name"]
            if name not in self._collections():
                return []
            options = copy.deepcopy(self.server.options.get((self.name, name), {}))
            return [{"name": name, "type": "collection", "options": options}]

        return self.server.call(f"{self.path}.list_collections", found, *args, **kwargs)

    def drop_collection(self, *args: Any, **kwargs: Any) -> Any:
        def drop() -> dict[str, Any]:
            key = (self.name, args[0])
            self.server.databases.get(self.name, {}).pop(args[0], None)
            for held in (self.server.options, self.server.search):
                held.pop(key, None)
            self.server.text_indexes.discard(key)
            return {"ok": 1.0}

        return self.server.call(f"{self.path}.drop_collection", drop, *args, **kwargs)

    def create_collection(self, *args: Any, **kwargs: Any) -> Any:
        def create() -> _Collection:
            if args[0] in self._collections():
                raise OperationFailure(f"Collection {self.name}.{args[0]} already exists.", 48)
            self.server.databases.setdefault(self.name, {})[args[0]] = {}
            self.server.options[(self.name, args[0])] = copy.deepcopy(kwargs)
            return self[args[0]]

        return self.server.call(f"{self.path}.create_collection", create, *args, **kwargs)

    def command(self, *args: Any, **kwargs: Any) -> Any:
        def stats() -> dict[str, Any]:
            collections = self._collections()
            documents = sum(len(item) for item in collections.values())
            computed = {
                "db": self.name,
                "collections": len(collections),
                "objects": documents,
                "dataSize": 100.0 * documents,
                "storageSize": 8192.0 * len(collections),
                "indexSize": 4096.0 * len(collections),
                "ok": 1.0,
            }
            return {**computed, **self.server.stats.get(self.name, {})}

        assert args[0] == "dbStats", args
        return self.server.call(f"{self.path}.command", stats, *args, **kwargs)


class _Session:
    def __init__(self, server: _Server, path: str) -> None:
        self.server, self.path = server, path
        self.active = False
        self.pending: list[tuple[_Collection, dict[str, Any]]] = []

    def __repr__(self) -> str:
        return self.path

    def __enter__(self) -> _Session:
        self.server.call(f"{self.path}.__enter__", lambda: None)
        return self

    def __exit__(self, kind: type[BaseException] | None, *_: object) -> None:
        self.server.call(f"{self.path}.__exit__", lambda: None, kind and kind.__name__)

    def _begin(self) -> None:
        self.active, self.pending = True, []

    def _end(self, commit: bool) -> None:
        pending, self.active, self.pending = self.pending, False, []
        for collection, document in pending if commit else []:
            collection.apply(document)

    def start_transaction(self, *args: Any, **kwargs: Any) -> Any:
        return self.server.call(f"{self.path}.start_transaction", self._begin, *args, **kwargs)

    def abort_transaction(self, *args: Any, **kwargs: Any) -> Any:
        return self.server.call(
            f"{self.path}.abort_transaction", lambda: self._end(False), *args, **kwargs
        )

    def with_transaction(self, *args: Any, **kwargs: Any) -> Any:
        def run() -> Any:
            self._begin()
            try:
                result = args[0](self)
            except BaseException:
                self._end(False)
                raise
            self._end(True)
            return result

        return self.server.call(f"{self.path}.with_transaction", run, *args, **kwargs)


class _Stream:
    def __init__(self, server: _Server, path: str, namespace: tuple[str, str], wait: int) -> None:
        self.server, self.path, self.namespace, self.wait = server, path, namespace, wait
        self.events: list[dict[str, Any]] = []

    def __repr__(self) -> str:
        return self.path

    def __enter__(self) -> _Stream:
        self.server.call(f"{self.path}.__enter__", lambda: None)
        return self

    def __exit__(self, kind: type[BaseException] | None, *_: object) -> None:
        self.server.streams.remove(self)
        self.server.call(f"{self.path}.__exit__", lambda: None, kind and kind.__name__)

    def try_next(self, *args: Any, **kwargs: Any) -> Any:
        def event() -> dict[str, Any] | None:
            if self.events:
                return self.events.pop(0)
            self.server.clock.now += self.wait / 1000  # the server waits for an event
            return None

        return self.server.call(f"{self.path}.try_next", event, *args, **kwargs)


class _Collection:
    def __init__(self, server: _Server, database: str, name: str, path: str) -> None:
        self.server, self.database, self.name, self.path = server, database, name, path
        self.key = (database, name)

    def __repr__(self) -> str:
        return self.path

    def _documents(self, create: bool = False) -> dict[Any, dict[str, Any]]:
        if create:
            return self.server.databases.setdefault(self.database, {}).setdefault(self.name, {})
        return self.server.databases.get(self.database, {}).get(self.name, {})

    def _copies(self) -> list[dict[str, Any]]:
        return [copy.deepcopy(item) for item in self._documents().values()]

    def apply(self, document: Mapping[str, Any]) -> None:
        """Insert ``document`` as the server does: validated, unique, then announced."""
        validator = self.server.options.get(self.key, {}).get("validator")
        if validator is not None and not _valid(validator["$jsonSchema"], document):
            raise OperationFailure("Document failed validation", 121)
        if document["_id"] in self._documents():
            raise OperationFailure("E11000 duplicate key error collection", 11000)
        self._documents(create=True)[document["_id"]] = copy.deepcopy(dict(document))
        for stream in self.server.streams:
            if stream.namespace == self.key:
                token = f"82{self.server.next('event'):08d}"
                stream.events.append(
                    {
                        "_id": {"_data": token},
                        "operationType": "insert",
                        "ns": {"db": self.database, "coll": self.name},
                        "documentKey": {"_id": document["_id"]},
                        "fullDocument": copy.deepcopy(dict(document)),
                    }
                )

    def insert_one(self, *args: Any, **kwargs: Any) -> Any:
        def insert() -> SimpleNamespace:
            session = kwargs.get("session")
            if session is not None and session.active:
                session.pending.append((self, args[0]))
            else:
                self.apply(args[0])
            return SimpleNamespace(inserted_id=args[0]["_id"], acknowledged=True)

        return self.server.call(f"{self.path}.insert_one", insert, *args, **kwargs)

    def insert_many(self, *args: Any, **kwargs: Any) -> Any:
        def insert() -> SimpleNamespace:
            for document in args[0]:
                self.apply(document)
            return SimpleNamespace(inserted_ids=[item["_id"] for item in args[0]])

        return self.server.call(f"{self.path}.insert_many", insert, *args, **kwargs)

    def find_one(self, *args: Any, **kwargs: Any) -> Any:
        def found() -> dict[str, Any] | None:
            item = self._documents().get(args[0]["_id"])
            if item is None:
                return None
            fields = args[1] if len(args) > 1 else None
            return {
                key: copy.deepcopy(value)
                for key, value in item.items()
                if fields is None or key == "_id" or fields.get(key)
            }

        return self.server.call(f"{self.path}.find_one", found, *args, **kwargs)

    def update_one(self, *args: Any, **kwargs: Any) -> Any:
        def update() -> SimpleNamespace:
            item = self._documents().get(args[0]["_id"])
            changes = args[1]["$set"]
            changed = item is not None and any(item.get(k) != v for k, v in changes.items())
            if item is not None:
                item.update(copy.deepcopy(changes))
            return SimpleNamespace(matched_count=int(item is not None), modified_count=int(changed))

        return self.server.call(f"{self.path}.update_one", update, *args, **kwargs)

    def delete_one(self, *args: Any, **kwargs: Any) -> Any:
        def delete() -> SimpleNamespace:
            removed = self._documents().pop(args[0]["_id"], None)
            return SimpleNamespace(deleted_count=int(removed is not None))

        return self.server.call(f"{self.path}.delete_one", delete, *args, **kwargs)

    def count_documents(self, *args: Any, **kwargs: Any) -> Any:
        assert args[0] == {}, args
        return self.server.call(
            f"{self.path}.count_documents", lambda: len(self._documents()), *args, **kwargs
        )

    def find(self, *args: Any, **kwargs: Any) -> Any:
        def found() -> list[dict[str, Any]]:
            query = args[0] if args else {}
            documents = self._copies()
            if "$text" in query:
                if self.key not in self.server.text_indexes:
                    raise OperationFailure("text index required for $text query", 27)
                word = query["$text"]["$search"]
                documents = [item for item in documents if word in item["body"].split()]
            else:
                assert query == {}, query
            fields = args[1] if len(args) > 1 else None
            return [{"_id": item["_id"]} if fields == {"_id": 1} else item for item in documents]

        return self.server.call(f"{self.path}.find", found, *args, **kwargs)

    def create_index(self, *args: Any, **kwargs: Any) -> Any:
        def create() -> str:
            if any(direction == "text" for _, direction in args[0]):
                self.server.text_indexes.add(self.key)
            return str(kwargs["name"])

        return self.server.call(f"{self.path}.create_index", create, *args, **kwargs)

    def aggregate(self, *args: Any, **kwargs: Any) -> Any:
        return self.server.call(
            f"{self.path}.aggregate",
            lambda: _aggregate(self._copies(), args[0], self._search),
            *args,
            **kwargs,
        )

    def _search(self, stage: str, spec: Mapping[str, Any]) -> list[dict[str, Any]]:
        """``$search`` and ``$vectorSearch``: nothing unless the named index is queryable."""
        indexes = {item["name"]: item for item in self.server.search.get(self.key, [])}
        index = indexes.get(spec["index"])
        if index is None or index["builds"][0] != "READY":
            return []
        documents = self._copies()
        if stage == "$search":
            text = spec["text"]
            return [item for item in documents if text["query"] in item[text["path"]].split()]
        query, path = spec["queryVector"], spec["path"]
        scored = sorted(documents, key=lambda item: (-_cosine(query, item[path]), item["_id"]))
        return scored[: spec["limit"]]

    def watch(self, *args: Any, **kwargs: Any) -> Any:
        def open_stream() -> _Stream:
            path = f"{self.path}.stream{self.server.next('stream')}"
            stream = _Stream(self.server, path, self.key, kwargs["max_await_time_ms"])
            self.server.streams.append(stream)
            return stream

        return self.server.call(f"{self.path}.watch", open_stream, *args, **kwargs)

    def list_search_indexes(self, *args: Any, **kwargs: Any) -> Any:
        def found() -> list[dict[str, Any]]:
            listed = []
            for item in self.server.search.get(self.key, []):
                if args and item["name"] != args[0]:
                    continue
                status = item["builds"][0]
                if args and len(item["builds"]) > 1:
                    item["builds"].pop(0)  # building moves on between polls
                listed.append(
                    {
                        "id": item["id"],
                        "name": item["name"],
                        "type": item["type"],
                        "status": status,
                        "queryable": status == "READY",
                        "latestDefinition": copy.deepcopy(item["definition"]),
                    }
                )
            return listed

        return self.server.call(f"{self.path}.list_search_indexes", found, *args, **kwargs)

    def create_search_index(self, *args: Any, **kwargs: Any) -> Any:
        def create() -> str:
            model = args[0]
            kind = model.get("type", "search")
            index = self.server.index(model["name"], kind, model["definition"], self.server.builds)
            self.server.search.setdefault(self.key, []).append(index)
            return str(model["name"])

        return self.server.call(f"{self.path}.create_search_index", create, *args, **kwargs)

    def drop_search_index(self, *args: Any, **kwargs: Any) -> Any:
        def drop() -> None:
            held = self.server.search.get(self.key, [])
            held[:] = [item for item in held if item["name"] != args[0]]

        return self.server.call(f"{self.path}.drop_search_index", drop, *args, **kwargs)


def _store(modules: Any, server: _Server) -> Any:
    settings = modules.settings.resolve_mongodb(environ=dict(ENVIRON))
    return modules.store.MongoDocumentStore(settings, driver=server)


def _probe(
    modules: Any,
    run: Callable[[Any, Any], Any],
    answers: Answers | None = None,
    prepare: Prepare = None,
) -> list[str]:
    """``run(capabilities, store)`` against the stand-in: every call, then the outcome."""
    log = _Log()
    clock = _Time(log)
    server = _Server(log, clock, answers)
    if prepare is not None:
        prepare(server)
    store = _store(modules, server)
    capabilities = modules.capabilities
    with (
        _patched(capabilities, "time", clock),
        _patched(capabilities, "vector", _Vectors(log, capabilities.vector)),
    ):
        log.step(lambda: run(capabilities, store))
    return log.log


def _other_database(indexes: int) -> Callable[[_Server], None]:
    """Another database with ``indexes`` built search indexes, a view and a system collection."""

    def prepare(server: _Server) -> None:
        server.databases[OTHER_DATABASE] = {
            "things": {"t1": {"_id": "t1"}},
            "example_view": {},
            "system.views": {"v": {"_id": "v"}},
        }
        server.views.add((OTHER_DATABASE, "example_view"))
        server.search[(OTHER_DATABASE, "things")] = [
            server.index(f"example_index_{number}", "search", {"mappings": {}}, ["READY"])
            for number in range(indexes)
        ]

    return prepare


def _builds(*states: str) -> Callable[[_Server], None]:
    def prepare(server: _Server) -> None:
        server.builds = list(states)

    return prepare


def _probe_collections(server: _Server) -> None:
    for name in ("dpl_probe_documents", "dpl_probe_texts", "dpl_probe_vectors", "dpl_probe_x"):
        server.databases[DATABASE][name] = {"p": {"_id": "p"}}


def _refused(code: int = 13) -> OperationFailure:
    return OperationFailure(f"not authorized on {DATABASE} to execute command (as {USER})", code)


def mongodb_probes(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every probe without vectors, ``search_index_total``, ``cleanup`` and ``_fresh``."""
    documents, validated = "['dpl_probe_documents']", "['dpl_probe_validated']"
    events, texts = "['dpl_probe_events']", "['dpl_probe_texts']"
    not_supported = OperationFailure("$search is not supported on this cluster", 8000)
    other_schema = {"bsonType": "object"}
    runs: dict[str, tuple[Callable[[Any, Any], Any], Answers, Prepare]] = {
        "crud": (lambda c, s: c.probe_crud(s).describe(), [], None),
        "crud, find differs": (
            lambda c, s: c.probe_crud(s).describe(),
            [(f"{documents}.find_one({{'_id': 'probe-1'}})", [{"_id": "probe-1", "kind": "x"}])],
            None,
        ),
        "crud, update differs": (
            lambda c, s: c.probe_crud(s).describe(),
            [(".update_one(", [SimpleNamespace(matched_count=1, modified_count=0)])],
            None,
        ),
        "crud, read-back differs": (
            lambda c, s: c.probe_crud(s).describe(),
            [("'probe-1'}, {'value': 1})", [{"_id": "probe-1", "value": 1.5}])],
            None,
        ),
        "crud, delete differs": (
            lambda c, s: c.probe_crud(s).describe(),
            [(".delete_one(", [SimpleNamespace(deleted_count=0)])],
            None,
        ),
        "crud, refused": (
            lambda c, s: c.probe_crud(s).describe(),
            [(".insert_one(", [_refused()])],
            None,
        ),
        "crud, preparation refused": (
            lambda c, s: c.probe_crud(s).describe(),
            [(".drop_collection(", [_refused()])],
            None,
        ),
        "crud, connection lost": (
            lambda c, s: c.probe_crud(s).describe(),
            [(".count_documents(", [AutoReconnect(f"{HOST}:27017: connection closed")])],
            None,
        ),
        "validation": (lambda c, s: c.probe_validation(s).describe(), [], None),
        "validation, invalid document accepted": (
            lambda c, s: c.probe_validation(s).describe(),
            [(f"{validated}.insert_one({{'_id': 'bad'", [SimpleNamespace(inserted_id="bad")])],
            None,
        ),
        "validation, refused with another code": (
            lambda c, s: c.probe_validation(s).describe(),
            [(f"{validated}.insert_one({{'_id': 'bad'", [OperationFailure("bad value", 2)])],
            None,
        ),
        "validation, read-back differs": (
            lambda c, s: c.probe_validation(s).describe(),
            [
                (
                    ".list_collections(",
                    [[{"name": "x", "options": {"validator": {"$jsonSchema": other_schema}}}]],
                )
            ],
            None,
        ),
        "validation, nothing read back": (
            lambda c, s: c.probe_validation(s).describe(),
            [(".list_collections(", [[]])],
            None,
        ),
        "validation, creation refused": (
            lambda c, s: c.probe_validation(s).describe(),
            [(".create_collection(", [_refused(20)])],
            None,
        ),
        "aggregation": (lambda c, s: c.probe_aggregation(s).describe(), [], None),
        "aggregation, totals differ": (
            lambda c, s: c.probe_aggregation(s).describe(),
            [(".aggregate(", [_Edit(lambda found: [*found[:2], {**found[2], "total": 0}])])],
            None,
        ),
        "aggregation, refused": (
            lambda c, s: c.probe_aggregation(s).describe(),
            [(".aggregate(", [OperationFailure("$group not allowed in this atlas tier", 8000)])],
            None,
        ),
        "transactions": (lambda c, s: c.probe_transactions(s).describe(), [], None),
        "transactions, aborted write kept": (
            lambda c, s: c.probe_transactions(s).describe(),
            [(f"{events}.find(", [_Edit(lambda found: [*found, {"_id": "t3"}])])],
            None,
        ),
        "transactions, not supported": (
            lambda c, s: c.probe_transactions(s).describe(),
            [(".start_session(", [OperationFailure("Transaction numbers are only allowed", 20)])],
            None,
        ),
        "transactions, commit failed": (
            lambda c, s: c.probe_transactions(s).describe(),
            [(".with_transaction(", [OperationFailure("NoSuchTransaction", 251)])],
            None,
        ),
        "change streams": (lambda c, s: c.probe_change_streams(s).describe(), [], None),
        "change streams, no event": (
            lambda c, s: c.probe_change_streams(s).describe(),
            [(f"{events}.insert_one(", [SimpleNamespace(inserted_id="cs-1")])],
            None,
        ),
        "change streams, no event in 2 s": (
            lambda c, s: c.probe_change_streams(s, 2.0).describe(),
            [(f"{events}.insert_one(", [SimpleNamespace(inserted_id="cs-1")])],
            None,
        ),
        "change streams, another operation": (
            lambda c, s: c.probe_change_streams(s).describe(),
            [
                (
                    ".try_next(",
                    [{"_id": {"_data": "8201"}, "operationType": "update", "documentKey": {}}],
                )
            ],
            None,
        ),
        "change streams, another key": (
            lambda c, s: c.probe_change_streams(s).describe(),
            [
                (
                    ".try_next(",
                    [
                        {
                            "_id": {"_data": "8201"},
                            "operationType": "insert",
                            "documentKey": {"_id": "cs-2"},
                        }
                    ],
                )
            ],
            None,
        ),
        "change streams, no resume token": (
            lambda c, s: c.probe_change_streams(s).describe(),
            [(".try_next(", [{"operationType": "insert", "documentKey": {"_id": "cs-1"}}])],
            None,
        ),
        "change streams, not supported": (
            lambda c, s: c.probe_change_streams(s).describe(),
            [(".watch(", [OperationFailure("$changeStream is not supported", 40573)])],
            None,
        ),
        "text index": (lambda c, s: c.probe_text_index(s).describe(), [], None),
        "text index, other matches": (
            lambda c, s: c.probe_text_index(s).describe(),
            [(f"{texts}.find(", [_Edit(lambda found: found[:2])])],
            None,
        ),
        "text index, not built": (
            lambda c, s: c.probe_text_index(s).describe(),
            [(".create_index(", ["body_text"])],
            None,
        ),
        "atlas search": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [],
            None,
        ),
        "atlas search, two indexes in use": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [],
            _other_database(2),
        ),
        "atlas search, limit reached": (
            lambda c, s: c.probe_atlas_search(s, 60.0).describe(),
            [],
            _other_database(3),
        ),
        "atlas search, texts missing": (
            lambda c, s: c.probe_atlas_search(s, 60.0).describe(),
            [],
            None,
        ),
        "atlas search, build failed": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [],
            _builds("PENDING", "FAILED"),
        ),
        "atlas search, not queryable in 10 s": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 10.0).describe(),
            ],
            [],
            _builds("PENDING"),
        ),
        "atlas search, other matches": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [(".aggregate(", [_Edit(lambda found: found[:1])])],
            None,
        ),
        "atlas search, $search refused": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [(".aggregate(", [not_supported])],
            None,
        ),
        "atlas search, creation refused": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [(".create_search_index(", [not_supported])],
            None,
        ),
        "atlas search, drop refused": (
            lambda c, s: [
                c.probe_text_index(s).describe(),
                c.probe_atlas_search(s, 60.0).describe(),
            ],
            [(".drop_search_index(", [_refused()])],
            None,
        ),
        "atlas search, listing refused": (
            lambda c, s: c.probe_atlas_search(s, 60.0).describe(),
            [(".list_search_indexes()", [_refused()])],
            None,
        ),
        "search index total": (lambda c, s: c.search_index_total(s), [], _other_database(2)),
        "search index total, none": (lambda c, s: c.search_index_total(s), [], None),
        "search index total, refused": (
            lambda c, s: c.search_index_total(s),
            [(".list_database_names(", [_refused()])],
            None,
        ),
        "cleanup": (lambda c, s: c.cleanup(s), [], _probe_collections),
        "cleanup, nothing to drop": (lambda c, s: c.cleanup(s), [], None),
        "cleanup, refused": (
            lambda c, s: c.cleanup(s),
            [(".drop_collection(", [_refused()])],
            _probe_collections,
        ),
        "fresh, another collection": (lambda c, s: c._fresh(s, "example_things"), [], None),
        "fresh, with options": (
            lambda c, s: c._fresh(s, "dpl_probe_x", capped=True, size=4096),
            [],
            _probe_collections,
        ),
    }
    return {name: _probe(modules, *case) for name, case in runs.items()}


def _changed_vector(found: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{**found[0], "embedding": [0.5] * len(found[0]["embedding"])}, *found[1:]]


def mongodb_vectors(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """The synthetic vectors and every probe that stores, ranks or searches them."""
    vectors = "['dpl_probe_vectors']"
    exact = "aggregate([{'$project': {'score'"
    search = "aggregate([{'$vectorSearch'"
    not_supported = OperationFailure("$vectorSearch is not supported on this cluster", 8000)

    def stored_then(name: str, *args: Any) -> Callable[[Any, Any], Any]:
        def run(c: Any, s: Any) -> Any:
            return [c.probe_vector_storage(s).describe(), getattr(c, name)(s, *args).describe()]

        return run

    def alone(name: str, *args: Any) -> Callable[[Any, Any], Any]:
        return lambda c, s: getattr(c, name)(s, *args).describe()

    runs: dict[str, tuple[Callable[[Any, Any], Any], Answers, Prepare]] = {
        "synthetic vectors": (lambda c, s: c._vectors(), [], None),
        "vector storage": (alone("probe_vector_storage"), [], None),
        "vector storage, a vector differs": (
            alone("probe_vector_storage"),
            [(f"{vectors}.find({{}})", [_Edit(_changed_vector)])],
            None,
        ),
        "vector storage, quota exceeded": (
            alone("probe_vector_storage"),
            [(".insert_many(", [OperationFailure("you are over your space quota", 8000)])],
            None,
        ),
        "exact similarity": (stored_then("probe_exact_similarity"), [], None),
        "exact similarity, top 3": (stored_then("probe_exact_similarity", 3), [], None),
        "exact similarity, vectors missing": (alone("probe_exact_similarity"), [], None),
        "exact similarity, scores differ": (
            stored_then("probe_exact_similarity"),
            [(exact, [_Edit(lambda found: [{**i, "score": i["score"] + 1e-6} for i in found])])],
            None,
        ),
        "exact similarity, fewer results": (
            stored_then("probe_exact_similarity"),
            [(exact, [_Edit(lambda found: found[:4])])],
            None,
        ),
        "exact similarity, another nearest": (
            stored_then("probe_exact_similarity"),
            [(exact, [_Edit(lambda found: [{**found[0], "_id": 7}, *found[1:]])])],
            None,
        ),
        "exact similarity, refused": (
            stored_then("probe_exact_similarity"),
            [(exact, [OperationFailure("$reduce not allowed in this atlas tier", 8000)])],
            None,
        ),
        "vector search": (stored_then("probe_vector_search", 60.0), [], None),
        "vector search, limit reached": (
            stored_then("probe_vector_search", 60.0),
            [],
            _other_database(3),
        ),
        "vector search, vectors missing": (alone("probe_vector_search", 60.0), [], None),
        "vector search, not ranked first": (
            stored_then("probe_vector_search", 60.0),
            [(search, [_Edit(lambda found: found[::-1])])],
            None,
        ),
        "vector search, no results": (
            stored_then("probe_vector_search", 60.0),
            [(search, [[]])],
            None,
        ),
        "vector search, partial overlap": (
            stored_then("probe_vector_search", 60.0),
            [(search, [_Edit(lambda found: [found[0], *({"_id": n} for n in (31, 30, 29, 28))])])],
            None,
        ),
        "vector search, build failed": (
            stored_then("probe_vector_search", 60.0),
            [],
            _builds("PENDING", "FAILED"),
        ),
        "vector search, not queryable in 10 s": (
            stored_then("probe_vector_search", 10.0),
            [],
            _builds("PENDING"),
        ),
        "vector search, creation refused": (
            stored_then("probe_vector_search", 60.0),
            [(".create_search_index(", [not_supported])],
            None,
        ),
        "similarity pipeline, first vector": (
            lambda c, s: c.similarity_pipeline(list(c._vectors()[0]), 5),
            [],
            None,
        ),
    }
    report: dict[str, Any] = {name: _probe(modules, *case) for name, case in runs.items()}
    report["similarity pipeline, small"] = [
        repr(modules.capabilities.similarity_pipeline([1.0, 2.0, 2.0], 2)),
        repr(modules.capabilities.similarity_pipeline([0.25], 1)),
    ]
    return report


def mongodb_provider(model: Any) -> Any:
    """A provider equal to the documented MongoDB Atlas M0 profile, in ``model``'s classes."""
    capability, evidence, quota, gb = model.Capability, model.Evidence, model.Quota, model.GB
    free = "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/"
    search = "https://www.mongodb.com/docs/atlas/atlas-search/limitations/"
    documented = (
        capability.DOCUMENT_STORE,
        capability.JSON_DOCUMENTS,
        capability.TRANSACTIONS,
        capability.CHANGE_STREAMS,
        capability.FULL_TEXT_SEARCH,
        capability.VECTOR_STORAGE,
        capability.VECTOR_SIMILARITY,
        capability.VECTOR_INDEX,
    )
    return model.Provider(
        provider_id="mongodb-atlas",
        supplier="MongoDB",
        service="MongoDB Atlas document database",
        plan="Free (M0)",
        env_file=None,
        capabilities={
            **{item: evidence.DOCUMENTED for item in documented},
            capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "storage",
                0.5 * gb,
                "bytes",
                "instant",
                "cluster",
                free,
                "Documented as 0.5 GB; writes are refused once it is exceeded.",
            ),
            quota("connections", 500, "connections", "instant", "cluster", free),
            quota(
                "operations-per-second",
                100,
                "operations",
                "second",
                "cluster",
                free,
                "Operations beyond the rate are throttled.",
            ),
            quota("data-transfer-in", 10 * gb, "bytes", "rolling-7-days", "cluster", free),
            quota("data-transfer-out", 10 * gb, "bytes", "rolling-7-days", "cluster", free),
            quota("databases", 100, "databases", "instant", "cluster", free),
            quota("collections", 500, "collections", "instant", "cluster", free),
            quota(
                "search-indexes",
                3,
                "indexes",
                "instant",
                "cluster",
                search,
                "Atlas Search and Vector Search indexes combined.",
            ),
        ),
        spending_guard="",
        docs=free,
        category="document",
        engine="mongodb",
        status=model.ProviderStatus.INACTIVE,
    )


def _discover(
    modules: Any, options: dict[str, Any], answers: Answers, prepare: Prepare
) -> tuple[list[str], Any]:
    """``discover`` against the stand-in: every call, and the report it returned (or ``None``)."""
    found: list[Any] = []

    def run(capabilities: Any, store: Any) -> int:
        provider_id = modules.settings.PROVIDER_ID
        found.append(capabilities.discover(store, provider_id=provider_id, **options))
        return len(found[0].results)

    calls = _probe(modules, run, answers, prepare)
    return calls, found[0] if found else None


def mongodb_reports(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """``discover``, and the reports it and a constructed result set describe, per registry."""
    capabilities, model = modules.capabilities, modules.model
    capability, evidence = model.Capability, model.Evidence
    provider = mongodb_provider(model)
    deployed = replace(
        provider,
        capabilities={
            **{item: evidence.VERIFIED for item in provider.capabilities},
            capability.VECTOR_INDEX: evidence.DOCUMENTED,
            capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
        },
        status=model.ProviderStatus.OPERATIONAL,
    )
    registries: dict[str, dict[str, Any]] = {
        "documented profile": {"mongodb-atlas": provider},
        "deployment's evidence": {"mongodb-atlas": deployed},
        "nothing registered": {},
        "another provider only": {"example-other": replace(provider, provider_id="example-other")},
    }
    failures: Answers = [
        ("dpl_probe_documents'].insert_one(", [_refused()]),
        (".watch(", [OperationFailure("$changeStream is not supported", 40573)]),
        ("aggregate([{'$vectorSearch'", [_Edit(lambda found: found[::-1])]),
    ]
    runs: dict[str, tuple[dict[str, Any], Answers, Prepare]] = {
        "without search": ({}, [], None),
        "with search": ({"search": True, "wait_seconds": 60.0}, [], None),
        "with search, limit reached": ({"search": True}, [], _other_database(3)),
        "with search, failures": ({"search": True, "wait_seconds": 10.0}, failures, None),
        "server info refused": ({}, [(".command('buildInfo')", [_refused()])], None),
        "a probe raises": ({}, [("aggregate([{'$match'", [[1]])], None),
        "cleanup refused": ({}, [(".list_collection_names()", [_refused()])], None),
    }
    report: dict[str, Any] = {}
    full: Any = None
    for name, (options, answers, prepare) in runs.items():
        calls, found = _discover(modules, options, answers, prepare)
        register(registries["documented profile"])
        described = None if found is None else _described(found.describe)
        report[f"discover: {name}"] = {"calls": calls, "report": described}
        full = found if name == "with search" else full
    for label, registered in registries.items():
        register(registered)
        report[f"full report, {label}"] = _described(full.describe)
    probe_result = capabilities.ProbeResult
    constructed = capabilities.CapabilityReport(
        "mongodb-atlas",
        (
            probe_result(capability.CHANGE_STREAMS, "change-stream", "verified", "ok"),
            probe_result(capability.VECTOR_INDEX, "atlas-vector-search", "skipped", "x"),
            probe_result(capability.FULL_TEXT_SEARCH, "text-index", "failed", "x", 27),
            probe_result(capability.FULL_TEXT_SEARCH, "atlas-search", "verified", "ok"),
            probe_result(capability.DOCUMENT_STORE, "crud", "skipped", "not run", None, 0.05),
            probe_result(capability.DOCUMENT_STORE, "validation", "verified", "ok", None, 12.3456),
            probe_result(capability.COLUMNAR_ANALYTICS, "example", "verified", "ok"),
        ),
        {"version": "8.0.4", "replica_set": True},
    )
    report["constructed report, outcome"] = {
        item.value: constructed.outcome(item) for item in capability
    }
    for label, registered in registries.items():
        register(registered)
        report[f"constructed report, {label}"] = _described(constructed.describe)
    register(registries["another provider only"])
    other = capabilities.CapabilityReport("example-other", constructed.results, {})
    report["constructed report, another provider ID"] = _described(other.describe)
    register({})
    report["module"] = [
        repr(
            (
                capabilities.PROBE_PREFIX,
                capabilities.DOCUMENTS,
                capabilities.VALIDATED,
                capabilities.EVENTS,
                capabilities.TEXTS,
                capabilities.VECTORS,
            )
        ),
        repr(capabilities.PROBE_COLLECTIONS),
        repr(
            (
                capabilities.SEARCH_INDEX,
                capabilities.VECTOR_INDEX,
                capabilities.SEARCH_INDEX_LIMIT,
                capabilities.DIMENSIONS,
                capabilities.VECTOR_COUNT,
            )
        ),
        repr(capabilities._TEXTS),
        repr(
            [
                kind.__mro__[1].__name__
                for kind in (capabilities.ProbeMismatch, capabilities.ProbeSkipped)
            ]
        ),
        repr(capabilities.ProbeResult(capability.VECTOR_INDEX, "x", "verified", "").describe()),
    ]
    return report


def _quota_databases(server: _Server) -> None:
    """Two user databases with collections, a view, a system collection and search indexes."""
    server.databases[DATABASE]["dpl_publications"] = {"l": {"_id": "l"}}
    _other_database(1)(server)
    server.search[(DATABASE, "example_things")] = [
        server.index("example_vectors", "vectorSearch", {"fields": []}, ["READY"])
    ]
    server.stats[DATABASE] = {"dataSize": 1536.0, "indexSize": 8192, "collections": 2}
    server.stats[OTHER_DATABASE] = {"dataSize": 250_000_000, "indexSize": 40_960.75}


def _no_databases(server: _Server) -> None:
    server.databases.clear()


def _partial_statistics(server: _Server) -> None:
    _quota_databases(server)
    server.stats[OTHER_DATABASE] = {"dataSize": 7.9, "collections": 3.0}
    del server.stats[DATABASE]["indexSize"]


def _assessed(item: Any) -> str:
    found = item.describe()
    return repr(tuple(found[key] for key in ("metric", "used", "basis", "ratio", "action")))


def _measure(
    modules: Any,
    roles: list[dict[str, str]],
    answers: Answers,
    prepare: Prepare,
    options: dict[str, Any],
) -> list[str]:
    """``measure`` against the stand-in: every call, every measurement, then each assessment's
    metric, figure, basis, ratio and action."""
    log = _Log()
    server = _Server(log, _Time(log), answers)
    server.roles = roles
    if prepare is not None:
        prepare(server)
    store = _store(modules, server)
    with _patched(modules.quota, "datetime", _Now(log)):
        figures = log.step(
            lambda: modules.quota.measure(store, **options), lambda found: f"{len(found)} figures"
        )
    if figures is None:
        return log.log
    assessed = _described(lambda: [_assessed(item) for item in modules.registry.assess(figures)])
    shown = [assessed] if isinstance(assessed, str) else assessed
    return [*log.log, *(repr(item) for item in figures), *shown]


def mongodb_quota(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """``measure`` with the documented quotas registered: calls, measurements and assessments."""
    provider = mongodb_provider(modules.model)
    wide = [{"role": "readWriteAnyDatabase", "db": "admin"}]
    every = [
        {"role": "atlasAdmin", "db": "admin"},
        {"role": "readAnyDatabase", "db": "admin"},
        {"role": "root", "db": "admin"},
    ]
    local = [{"role": "readWrite", "db": DATABASE}, {"role": "read", "db": OTHER_DATABASE}]
    elsewhere = [{"role": "readWriteAnyDatabase", "db": DATABASE}]
    cases: dict[str, tuple[list[dict[str, str]], Answers, Prepare, dict[str, Any]]] = {
        "a cluster-wide role": (wide, [], _quota_databases, {}),
        "every cluster-wide role": (every, [], _quota_databases, {}),
        "database roles only": (local, [], _quota_databases, {}),
        "a cluster-wide role name on a user database": (elsewhere, [], _quota_databases, {}),
        "roles refused": (
            wide,
            [(".command('connectionStatus')", [_refused()])],
            _quota_databases,
            {},
        ),
        "search indexes refused": (
            wide,
            [(".list_search_indexes()", [OperationFailure("not supported", 115)])],
            _quota_databases,
            {},
        ),
        "no user databases": (wide, [], _no_databases, {}),
        "partial statistics": (wide, [], _partial_statistics, {}),
        "database statistics refused": (
            wide,
            [(".command('dbStats')", [_refused()])],
            _quota_databases,
            {},
        ),
        "listing refused": (wide, [(".list_database_names(", [_refused()])], None, {}),
        "another provider ID": (wide, [], _quota_databases, {"provider_id": "example-other"}),
    }
    report: dict[str, Any] = {}
    for name, case in cases.items():
        provider_id = case[3].get("provider_id", modules.settings.PROVIDER_ID)
        register({provider_id: replace(provider, provider_id=provider_id)})
        report[name] = _measure(modules, *case)
    register({})
    report["module"] = [
        repr(sorted(modules.quota.CLUSTER_WIDE_ROLES)),
        repr(modules.quota.UNKNOWN),
    ]
    return report


MONGODB_SCENARIOS: dict[str, Callable[[Any, Callable[[Any], None]], dict[str, Any]]] = {
    "probes": mongodb_probes,
    "vectors": mongodb_vectors,
    "reports": mongodb_reports,
    "quota": mongodb_quota,
}


# Frozen from the lab: MONGODB_SCENARIOS at SOURCE_COMMIT, with the lab's seed.
LAB_FROZEN: dict[str, dict[str, Any]] = {
    "probes": {
        "crud": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': "
                "'verified', 'detail': 'insert, find, update and delete of one document', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "crud, find differs": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'insert/find differs', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "crud, update differs": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'update differs', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "crud, read-back differs": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'update differs', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "crud, delete differs": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'delete differs', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "crud, refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'not authorised for this operation', 'error_code': 13, 'elapsed_ms': "
                "1.5}"
            ),
        ],
        "crud, preparation refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'not authorised for this operation', 'error_code': 13, 'elapsed_ms': "
                "1.5}"
            ),
        ],
        "crud, connection lost": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
            ),
            "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
            (
                "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                "{'$set': {'value': 2.5}})"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                "{'value': 1})"
            ),
            "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
            "client1['example_db']['dpl_probe_documents'].count_documents({})",
            (
                "returned {'capability': 'document-store', 'probe': 'crud', 'status': 'failed', "
                "'detail': 'no server reachable (check the network access list and host)', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': 'one'})",
            "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'verified', 'detail': '$jsonSchema with validationAction=error "
                "refused an invalid document (121)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation, invalid document accepted": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': 'one'})",
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'failed', 'detail': 'an invalid document was accepted', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation, refused with another code": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': 'one'})",
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'failed', 'detail': 'the invalid document was refused with another "
                "code', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation, read-back differs": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': 'one'})",
            "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'failed', 'detail': 'validator read-back differs', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation, nothing read back": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
            "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': 'one'})",
            "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'failed', 'detail': 'validator read-back differs', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "validation, creation refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_validated')",
            (
                "client1['example_db'].create_collection('dpl_probe_validated', "
                "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                "'additionalProperties': False, 'properties': {'_id': {'bsonType': 'string'}, "
                "'n': {'bsonType': 'int'}}}}, validationLevel='strict', validationAction='error')"
            ),
            (
                "returned {'capability': 'document-store', 'probe': 'json-schema-validation', "
                "'status': 'failed', 'detail': 'the operation is not allowed', 'error_code': 20, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "aggregation": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': 'a2', "
                "'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, {'_id': 'a4', "
                "'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': 5}, {'_id': 'a6', "
                "'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, 'value': 7}, {'_id': 'a8', "
                "'group': 2, 'value': 8}, {'_id': 'a9', 'group': 0, 'value': 9}, {'_id': 'a10', "
                "'group': 1, 'value': 10}, {'_id': 'a11', 'group': 2, 'value': 11}, {'_id': "
                "'a12', 'group': 0, 'value': 12}, {'_id': 'a13', 'group': 1, 'value': 13}, "
                "{'_id': 'a14', 'group': 2, 'value': 14}, {'_id': 'a15', 'group': 0, 'value': "
                "15}, {'_id': 'a16', 'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, "
                "'value': 17}, {'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': "
                "1, 'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, {'_id': "
                "'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, "
                "{'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': "
                "26}, {'_id': 'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, "
                "'value': 28}, {'_id': 'a29', 'group': 2, 'value': 29}])"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': {'value': "
                "{'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, 'total': {'$sum': "
                "'$value'}}}, {'$sort': {'_id': 1}}])"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'aggregation', 'status': "
                "'verified', 'detail': '$match, $group and $sort over 30 documents', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "aggregation, totals differ": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': 'a2', "
                "'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, {'_id': 'a4', "
                "'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': 5}, {'_id': 'a6', "
                "'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, 'value': 7}, {'_id': 'a8', "
                "'group': 2, 'value': 8}, {'_id': 'a9', 'group': 0, 'value': 9}, {'_id': 'a10', "
                "'group': 1, 'value': 10}, {'_id': 'a11', 'group': 2, 'value': 11}, {'_id': "
                "'a12', 'group': 0, 'value': 12}, {'_id': 'a13', 'group': 1, 'value': 13}, "
                "{'_id': 'a14', 'group': 2, 'value': 14}, {'_id': 'a15', 'group': 0, 'value': "
                "15}, {'_id': 'a16', 'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, "
                "'value': 17}, {'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': "
                "1, 'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, {'_id': "
                "'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, "
                "{'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': "
                "26}, {'_id': 'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, "
                "'value': 28}, {'_id': 'a29', 'group': 2, 'value': 29}])"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': {'value': "
                "{'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, 'total': {'$sum': "
                "'$value'}}}, {'$sort': {'_id': 1}}])"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'aggregation', 'status': "
                "'failed', 'detail': 'the grouped totals differ', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "aggregation, refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].create_collection('dpl_probe_documents')",
            (
                "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': 'a2', "
                "'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, {'_id': 'a4', "
                "'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': 5}, {'_id': 'a6', "
                "'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, 'value': 7}, {'_id': 'a8', "
                "'group': 2, 'value': 8}, {'_id': 'a9', 'group': 0, 'value': 9}, {'_id': 'a10', "
                "'group': 1, 'value': 10}, {'_id': 'a11', 'group': 2, 'value': 11}, {'_id': "
                "'a12', 'group': 0, 'value': 12}, {'_id': 'a13', 'group': 1, 'value': 13}, "
                "{'_id': 'a14', 'group': 2, 'value': 14}, {'_id': 'a15', 'group': 0, 'value': "
                "15}, {'_id': 'a16', 'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, "
                "'value': 17}, {'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': "
                "1, 'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, {'_id': "
                "'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, "
                "{'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': "
                "26}, {'_id': 'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, "
                "'value': 28}, {'_id': 'a29', 'group': 2, 'value': 29}])"
            ),
            (
                "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': {'value': "
                "{'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, 'total': {'$sum': "
                "'$value'}}}, {'$sort': {'_id': 1}}])"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'aggregation', 'status': "
                "'failed', 'detail': 'the command is not available on this tier', 'error_code': "
                "8000, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1.start_session()",
            "client1.session1.__enter__()",
            (
                "client1.session1.with_transaction(<function "
                "probe_transactions.<locals>.body.<locals>.commit>)"
            ),
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': 1}, "
                "session=client1.session1)"
            ),
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': 2}, "
                "session=client1.session1)"
            ),
            "client1.session1.__exit__(None)",
            "client1.start_session()",
            "client1.session2.__enter__()",
            "client1.session2.start_transaction()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': 3}, "
                "session=client1.session2)"
            ),
            "client1.session2.abort_transaction()",
            "client1.session2.__exit__(None)",
            "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
            (
                "returned {'capability': 'transactions', 'probe': 'multi-document', 'status': "
                "'verified', 'detail': 'a two-document transaction committed; an aborted one "
                "left nothing', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, aborted write kept": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1.start_session()",
            "client1.session1.__enter__()",
            (
                "client1.session1.with_transaction(<function "
                "probe_transactions.<locals>.body.<locals>.commit>)"
            ),
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': 1}, "
                "session=client1.session1)"
            ),
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': 2}, "
                "session=client1.session1)"
            ),
            "client1.session1.__exit__(None)",
            "client1.start_session()",
            "client1.session2.__enter__()",
            "client1.session2.start_transaction()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': 3}, "
                "session=client1.session2)"
            ),
            "client1.session2.abort_transaction()",
            "client1.session2.__exit__(None)",
            "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
            (
                "returned {'capability': 'transactions', 'probe': 'multi-document', 'status': "
                "'failed', 'detail': 'committed and aborted writes differ from expectation', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, not supported": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1.start_session()",
            (
                "returned {'capability': 'transactions', 'probe': 'multi-document', 'status': "
                "'failed', 'detail': 'the operation is not allowed', 'error_code': 20, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, commit failed": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1.start_session()",
            "client1.session1.__enter__()",
            (
                "client1.session1.with_transaction(<function "
                "probe_transactions.<locals>.body.<locals>.commit>)"
            ),
            "client1.session1.__exit__('OperationFailure')",
            (
                "returned {'capability': 'transactions', 'probe': 'multi-document', 'status': "
                "'failed', 'detail': 'the server rejected the request', 'error_code': 251, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "change streams": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'verified', 'detail': 'an insert produced a change event with a resume token', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "change streams, no event": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'no change event arrived in time', 'error_code': None, "
                "'elapsed_ms': 15001.5}"
            ),
        ],
        "change streams, no event in 2 s": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'no change event arrived in time', 'error_code': None, "
                "'elapsed_ms': 2001.5}"
            ),
        ],
        "change streams, another operation": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'the event type differs', 'error_code': None, 'elapsed_ms': "
                "1.5}"
            ),
        ],
        "change streams, another key": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'the event key differs', 'error_code': None, 'elapsed_ms': "
                "1.5}"
            ),
        ],
        "change streams, no resume token": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
            (
                "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', 'kind': "
                "'insert'})"
            ),
            "client1['example_db']['dpl_probe_events'].stream1.try_next()",
            "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'the event has no resume token', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "change streams, not supported": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_events')",
            "client1['example_db'].create_collection('dpl_probe_events')",
            "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
            (
                "returned {'capability': 'change-streams', 'probe': 'change-stream', 'status': "
                "'failed', 'detail': 'the server rejected the request', 'error_code': 40573, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "text index": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            (
                "returned {'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "text index, other matches": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            (
                "returned {'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'failed', 'detail': 'the text search matched other documents', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "text index, not built": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            (
                "returned {'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'failed', 'detail': 'the server rejected the request', 'error_code': 27, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "atlas search": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            (
                "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                "{'$project': {'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'verified', 'detail': 'an Atlas Search index "
                "served $search; the index was then dropped', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "atlas search, two indexes in use": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            (
                "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                "{'$project': {'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'verified', 'detail': 'an Atlas Search index "
                "served $search; the index was then dropped', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "atlas search, limit reached": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            (
                "returned {'capability': 'full-text-search', 'probe': 'atlas-search', 'status': "
                "'skipped', 'detail': \"the Free cluster's three search indexes are in use\", "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "atlas search, texts missing": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "returned {'capability': 'full-text-search', 'probe': 'atlas-search', 'status': "
                "'failed', 'detail': 'unexpected ProbeSkipped', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "atlas search, build failed": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'failed', 'detail': 'the search index build "
                "failed', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "atlas search, not queryable in 10 s": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'failed', 'detail': 'the search index was "
                "not queryable within 10 s', 'error_code': None, 'elapsed_ms': 10001.5}]"
            ),
        ],
        "atlas search, other matches": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            (
                "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                "{'$project': {'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'failed', 'detail': '$search matched other "
                "documents', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "atlas search, $search refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            (
                "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                "{'$project': {'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'failed', 'detail': 'the command is not "
                "available on this tier', 'error_code': 8000, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "atlas search, creation refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'failed', 'detail': 'the command is not "
                "available on this tier', 'error_code': 8000, 'elapsed_ms': 1.5}]"
            ),
        ],
        "atlas search, drop refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].create_collection('dpl_probe_texts')",
            (
                "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour freight "
                "tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, {'_id': 't4', "
                "'body': 'echo gross value added industry'}, {'_id': 't5', 'body': 'foxtrot "
                "harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf population ageing "
                "ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer prices'}])"
            ),
            (
                "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                "name='body_text')"
            ),
            "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
            "client1['example_db']['dpl_probe_texts'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            (
                "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                "{'$project': {'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_search')",
            "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
            (
                "returned [{'capability': 'full-text-search', 'probe': 'text-index', 'status': "
                "'verified', 'detail': 'a text index matched 3 of 8 synthetic sentences', "
                "'error_code': None, 'elapsed_ms': 1.5}, {'capability': 'full-text-search', "
                "'probe': 'atlas-search', 'status': 'verified', 'detail': 'an Atlas Search index "
                "served $search; the index was then dropped', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "atlas search, listing refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            (
                "returned {'capability': 'full-text-search', 'probe': 'atlas-search', 'status': "
                "'failed', 'detail': 'not authorised for this operation', 'error_code': 13, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "search index total": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 2",
        ],
        "search index total, none": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "returned 0",
        ],
        "search index total, refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            (
                "raised MongoStoreError: list search indexes failed: not authorised for this "
                "operation (MongoDB code 13)."
            ),
        ],
        "cleanup": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].list_collection_names()",
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            "client1['example_db'].drop_collection('dpl_probe_texts')",
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "returned ['dpl_probe_documents', 'dpl_probe_texts', 'dpl_probe_vectors']",
        ],
        "cleanup, nothing to drop": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].list_collection_names()",
            "returned []",
        ],
        "cleanup, refused": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].list_collection_names()",
            "client1['example_db'].drop_collection('dpl_probe_documents')",
            (
                "raised MongoStoreError: clean up probes failed: not authorised for this "
                "operation (MongoDB code 13)."
            ),
        ],
        "fresh, another collection": ["raised ValueError: Only probe collections are dropped."],
        "fresh, with options": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_x')",
            "client1['example_db'].create_collection('dpl_probe_x', capped=True, size=4096)",
            "returned client1['example_db']['dpl_probe_x']",
        ],
    },
    "vectors": {
        "synthetic vectors": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "returned <3532 characters, sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4"
                "505ca16ff587b68fb4, from '[(0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.9'>"
            ),
        ],
        "vector storage": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector storage, a vector differs": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'stored vectors differ from the source', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector storage, quota exceeded": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'the free-tier storage quota is exceeded', 'error_code': "
                "8000, 'elapsed_ms': 1.5}"
            ),
        ],
        "exact similarity": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'verified', "
                "'detail': 'exact cosine top-5 in an aggregation pipeline matches Python to "
                "1e-9', 'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, top 3": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 3}])"
            ),
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 3, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'verified', "
                "'detail': 'exact cosine top-3 in an aggregation pipeline matches Python to "
                "1e-9', 'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, vectors missing": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "returned {'capability': 'vector-similarity', 'probe': 'aggregation-cosine', "
                "'status': 'failed', 'detail': 'unexpected ProbeSkipped', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "exact similarity, scores differ": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'server cosine scores differ from the exact computation', "
                "'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, fewer results": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'fewer results than requested', 'error_code': None, 'elapsed_ms': "
                "1.5}]"
            ),
        ],
        "exact similarity, another nearest": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'the query vector is not its own nearest neighbour', 'error_code': "
                "None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, refused": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.58984375, -0.7626953125, -0.107421875, "
                "-0.95703125, -0.966796875, 0.0361328125, 0.1298828125, 0.63671875], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'the command is not available on this tier', 'error_code': 8000, "
                "'elapsed_ms': 1.5}]"
            ),
        ],
        "vector search": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.58984375, "
                "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                "0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'verified', 'detail': "
                "'$vectorSearch served by a vector index; top-1 exact, 5/5 overlap with exact "
                "search; the index was then dropped', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, limit reached": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'skipped', 'detail': "
                "\"the Free cluster's three search indexes are in use\", 'error_code': None, "
                "'elapsed_ms': 1.5}]"
            ),
        ],
        "vector search, vectors missing": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "returned {'capability': 'vector-index', 'probe': 'atlas-vector-search', "
                "'status': 'failed', 'detail': 'unexpected ProbeSkipped', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "vector search, not ranked first": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.58984375, "
                "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                "0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the query vector was not ranked first', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "vector search, no results": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.58984375, "
                "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                "0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the query vector was not ranked first', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "vector search, partial overlap": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.58984375, "
                "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                "0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, sha256 "
                "d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, from "
                "'[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'verified', 'detail': "
                "'$vectorSearch served by a vector index; top-1 exact, 2/5 overlap with exact "
                "search; the index was then dropped', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, build failed": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the search index build failed', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, not queryable in 10 s": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the search index was not queryable within 10 s', 'error_code': None, "
                "'elapsed_ms': 10001.5}]"
            ),
        ],
        "vector search, creation refused": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, sha256 "
                "4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, from "
                "\"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the command is not available on this tier', 'error_code': 8000, 'elapsed_ms': "
                "1.5}]"
            ),
        ],
        "similarity pipeline, first vector": [
            "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
            (
                "returned [{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': "
                "[0, 8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': {'$add': "
                "['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', '$$this']}, "
                "{'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, 1.7931397466628227]}]}}}, "
                "{'$sort': {'score': -1, '_id': 1}}, {'$limit': 5}]"
            ),
        ],
        "similarity pipeline, small": [
            (
                "[{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 3]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': [[1.0, 2.0, 2.0], '$$this']}]}]}}}, "
                "{'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, 3]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                "3.0]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': 2}]"
            ),
            (
                "[{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 1]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': [[0.25], '$$this']}]}]}}}, "
                "{'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, 1]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                "0.25]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': 1}]"
            ),
        ],
    },
    "reports": {
        "discover: without search": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                    "{'$set': {'value': 2.5}})"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                    "{'value': 1})"
                ),
                "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
                "client1['example_db']['dpl_probe_documents'].count_documents({})",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1.start_session()",
                "client1.session1.__enter__()",
                (
                    "client1.session1.with_transaction(<function "
                    "probe_transactions.<locals>.body.<locals>.commit>)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': "
                    "1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': "
                    "2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': "
                    "3}, session=client1.session2)"
                ),
                "client1.session2.abort_transaction()",
                "client1.session2.__exit__(None)",
                "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
                "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', "
                    "'kind': 'insert'})"
                ),
                "client1['example_db']['dpl_probe_events'].stream1.try_next()",
                "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].create_collection('dpl_probe_texts')",
                (
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                    "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                    "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour "
                    "freight tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, "
                    "{'_id': 't4', 'body': 'echo gross value added industry'}, {'_id': 't5', "
                    "'body': 'foxtrot harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf "
                    "population ageing ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer "
                    "prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': "
                    "'harbour'}})"
                ),
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                    "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                    "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                    "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': "
                    "{'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "returned 8",
            ],
            "report": {
                "provider": "mongodb-atlas",
                "server": {
                    "version": "8.0.4",
                    "replica_set": True,
                    "max_wire_version": 25,
                    "logical_session_timeout_minutes": 30,
                },
                "capabilities": {
                    "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                    "transactions": {"documented": "documented", "probe": "verified"},
                    "json-documents": {"documented": "documented", "probe": "verified"},
                    "vector-storage": {"documented": "documented", "probe": "verified"},
                    "vector-similarity": {"documented": "documented", "probe": "verified"},
                    "vector-index": {"documented": "documented", "probe": "skipped"},
                    "full-text-search": {"documented": "documented", "probe": "verified"},
                    "document-store": {"documented": "documented", "probe": "verified"},
                    "change-streams": {"documented": "documented", "probe": "verified"},
                },
                "probes": [
                    {
                        "capability": "document-store",
                        "probe": "crud",
                        "status": "verified",
                        "detail": "insert, find, update and delete of one document",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "document-store",
                        "probe": "json-schema-validation",
                        "status": "verified",
                        "detail": (
                            "$jsonSchema with validationAction=error refused an invalid document "
                            "(121)"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "aggregation",
                        "status": "verified",
                        "detail": "$match, $group and $sort over 30 documents",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "multi-document",
                        "status": "verified",
                        "detail": (
                            "a two-document transaction committed; an aborted one left nothing"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "change-streams",
                        "probe": "change-stream",
                        "status": "verified",
                        "detail": "an insert produced a change event with a resume token",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "text-index",
                        "status": "verified",
                        "detail": "a text index matched 3 of 8 synthetic sentences",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "aggregation-cosine",
                        "status": "verified",
                        "detail": (
                            "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: with search": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                    "{'$set': {'value': 2.5}})"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                    "{'value': 1})"
                ),
                "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
                "client1['example_db']['dpl_probe_documents'].count_documents({})",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1.start_session()",
                "client1.session1.__enter__()",
                (
                    "client1.session1.with_transaction(<function "
                    "probe_transactions.<locals>.body.<locals>.commit>)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': "
                    "1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': "
                    "2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': "
                    "3}, session=client1.session2)"
                ),
                "client1.session2.abort_transaction()",
                "client1.session2.__exit__(None)",
                "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
                "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', "
                    "'kind': 'insert'})"
                ),
                "client1['example_db']['dpl_probe_events'].stream1.try_next()",
                "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].create_collection('dpl_probe_texts')",
                (
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                    "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                    "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour "
                    "freight tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, "
                    "{'_id': 't4', 'body': 'echo gross value added industry'}, {'_id': 't5', "
                    "'body': 'foxtrot harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf "
                    "population ageing ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer "
                    "prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': "
                    "'harbour'}})"
                ),
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                    "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                    "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                    "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': "
                    "{'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                    "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                "time.sleep(5)",
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                    "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                    "{'$project': {'_id': 1}}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                    "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': "
                    "[{'type': 'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': "
                    "'cosine'}]}})"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                "time.sleep(5)",
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                    "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': "
                    "[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, "
                    "{'$project': {'_id': 1}}])"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vect"
                    "or')"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "returned 10",
            ],
            "report": {
                "provider": "mongodb-atlas",
                "server": {
                    "version": "8.0.4",
                    "replica_set": True,
                    "max_wire_version": 25,
                    "logical_session_timeout_minutes": 30,
                },
                "capabilities": {
                    "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                    "transactions": {"documented": "documented", "probe": "verified"},
                    "json-documents": {"documented": "documented", "probe": "verified"},
                    "vector-storage": {"documented": "documented", "probe": "verified"},
                    "vector-similarity": {"documented": "documented", "probe": "verified"},
                    "vector-index": {"documented": "documented", "probe": "verified"},
                    "full-text-search": {"documented": "documented", "probe": "verified"},
                    "document-store": {"documented": "documented", "probe": "verified"},
                    "change-streams": {"documented": "documented", "probe": "verified"},
                },
                "probes": [
                    {
                        "capability": "document-store",
                        "probe": "crud",
                        "status": "verified",
                        "detail": "insert, find, update and delete of one document",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "document-store",
                        "probe": "json-schema-validation",
                        "status": "verified",
                        "detail": (
                            "$jsonSchema with validationAction=error refused an invalid document "
                            "(121)"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "aggregation",
                        "status": "verified",
                        "detail": "$match, $group and $sort over 30 documents",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "multi-document",
                        "status": "verified",
                        "detail": (
                            "a two-document transaction committed; an aborted one left nothing"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "change-streams",
                        "probe": "change-stream",
                        "status": "verified",
                        "detail": "an insert produced a change event with a resume token",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "text-index",
                        "status": "verified",
                        "detail": "a text index matched 3 of 8 synthetic sentences",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "aggregation-cosine",
                        "status": "verified",
                        "detail": (
                            "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "atlas-search",
                        "status": "verified",
                        "detail": (
                            "an Atlas Search index served $search; the index was then dropped"
                        ),
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                    {
                        "capability": "vector-index",
                        "probe": "atlas-vector-search",
                        "status": "verified",
                        "detail": (
                            "$vectorSearch served by a vector index; top-1 exact, 5/5 overlap "
                            "with exact search; the index was then dropped"
                        ),
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                ],
            },
        },
        "discover: with search, limit reached": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                    "{'$set': {'value': 2.5}})"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                    "{'value': 1})"
                ),
                "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
                "client1['example_db']['dpl_probe_documents'].count_documents({})",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1.start_session()",
                "client1.session1.__enter__()",
                (
                    "client1.session1.with_transaction(<function "
                    "probe_transactions.<locals>.body.<locals>.commit>)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': "
                    "1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': "
                    "2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': "
                    "3}, session=client1.session2)"
                ),
                "client1.session2.abort_transaction()",
                "client1.session2.__exit__(None)",
                "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
                "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', "
                    "'kind': 'insert'})"
                ),
                "client1['example_db']['dpl_probe_events'].stream1.try_next()",
                "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].create_collection('dpl_probe_texts')",
                (
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                    "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                    "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour "
                    "freight tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, "
                    "{'_id': 't4', 'body': 'echo gross value added industry'}, {'_id': 't5', "
                    "'body': 'foxtrot harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf "
                    "population ageing ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer "
                    "prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': "
                    "'harbour'}})"
                ),
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                    "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                    "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                    "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': "
                    "{'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_other']['things'].list_search_indexes()",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_other']['things'].list_search_indexes()",
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "returned 10",
            ],
            "report": {
                "provider": "mongodb-atlas",
                "server": {
                    "version": "8.0.4",
                    "replica_set": True,
                    "max_wire_version": 25,
                    "logical_session_timeout_minutes": 30,
                },
                "capabilities": {
                    "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                    "transactions": {"documented": "documented", "probe": "verified"},
                    "json-documents": {"documented": "documented", "probe": "verified"},
                    "vector-storage": {"documented": "documented", "probe": "verified"},
                    "vector-similarity": {"documented": "documented", "probe": "verified"},
                    "vector-index": {"documented": "documented", "probe": "skipped"},
                    "full-text-search": {"documented": "documented", "probe": "verified"},
                    "document-store": {"documented": "documented", "probe": "verified"},
                    "change-streams": {"documented": "documented", "probe": "verified"},
                },
                "probes": [
                    {
                        "capability": "document-store",
                        "probe": "crud",
                        "status": "verified",
                        "detail": "insert, find, update and delete of one document",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "document-store",
                        "probe": "json-schema-validation",
                        "status": "verified",
                        "detail": (
                            "$jsonSchema with validationAction=error refused an invalid document "
                            "(121)"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "aggregation",
                        "status": "verified",
                        "detail": "$match, $group and $sort over 30 documents",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "multi-document",
                        "status": "verified",
                        "detail": (
                            "a two-document transaction committed; an aborted one left nothing"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "change-streams",
                        "probe": "change-stream",
                        "status": "verified",
                        "detail": "an insert produced a change event with a resume token",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "text-index",
                        "status": "verified",
                        "detail": "a text index matched 3 of 8 synthetic sentences",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "aggregation-cosine",
                        "status": "verified",
                        "detail": (
                            "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "atlas-search",
                        "status": "skipped",
                        "detail": "the Free cluster's three search indexes are in use",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-index",
                        "probe": "atlas-vector-search",
                        "status": "skipped",
                        "detail": "the Free cluster's three search indexes are in use",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: with search, failures": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1.start_session()",
                "client1.session1.__enter__()",
                (
                    "client1.session1.with_transaction(<function "
                    "probe_transactions.<locals>.body.<locals>.commit>)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': "
                    "1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': "
                    "2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': "
                    "3}, session=client1.session2)"
                ),
                "client1.session2.abort_transaction()",
                "client1.session2.__exit__(None)",
                "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].create_collection('dpl_probe_texts')",
                (
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                    "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                    "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour "
                    "freight tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, "
                    "{'_id': 't4', 'body': 'echo gross value added industry'}, {'_id': 't5', "
                    "'body': 'foxtrot harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf "
                    "population ageing ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer "
                    "prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': "
                    "'harbour'}})"
                ),
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                    "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                    "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                    "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': "
                    "{'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_texts'].create_search_index({'name': "
                    "'dpl_probe_search', 'definition': {'mappings': {'dynamic': True}}})"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                "time.sleep(5)",
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].aggregate([{'$search': {'index': "
                    "'dpl_probe_search', 'text': {'query': 'harbour', 'path': 'body'}}}, "
                    "{'$project': {'_id': 1}}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].list_search_indexes('dpl_probe_sear"
                    "ch')"
                ),
                "client1['example_db']['dpl_probe_texts'].drop_search_index('dpl_probe_search')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                    "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': "
                    "[{'type': 'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': "
                    "'cosine'}]}})"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                "time.sleep(5)",
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                    "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': "
                    "[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': 5}}, "
                    "{'$project': {'_id': 1}}])"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_ve"
                    "ctor')"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vect"
                    "or')"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "returned 10",
            ],
            "report": {
                "provider": "mongodb-atlas",
                "server": {
                    "version": "8.0.4",
                    "replica_set": True,
                    "max_wire_version": 25,
                    "logical_session_timeout_minutes": 30,
                },
                "capabilities": {
                    "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                    "transactions": {"documented": "documented", "probe": "verified"},
                    "json-documents": {"documented": "documented", "probe": "verified"},
                    "vector-storage": {"documented": "documented", "probe": "verified"},
                    "vector-similarity": {"documented": "documented", "probe": "verified"},
                    "vector-index": {"documented": "documented", "probe": "failed"},
                    "full-text-search": {"documented": "documented", "probe": "verified"},
                    "document-store": {"documented": "documented", "probe": "failed"},
                    "change-streams": {"documented": "documented", "probe": "failed"},
                },
                "probes": [
                    {
                        "capability": "document-store",
                        "probe": "crud",
                        "status": "failed",
                        "detail": "not authorised for this operation",
                        "error_code": 13,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "document-store",
                        "probe": "json-schema-validation",
                        "status": "verified",
                        "detail": (
                            "$jsonSchema with validationAction=error refused an invalid document "
                            "(121)"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "aggregation",
                        "status": "verified",
                        "detail": "$match, $group and $sort over 30 documents",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "multi-document",
                        "status": "verified",
                        "detail": (
                            "a two-document transaction committed; an aborted one left nothing"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "change-streams",
                        "probe": "change-stream",
                        "status": "failed",
                        "detail": "the server rejected the request",
                        "error_code": 40573,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "text-index",
                        "status": "verified",
                        "detail": "a text index matched 3 of 8 synthetic sentences",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "aggregation-cosine",
                        "status": "verified",
                        "detail": (
                            "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "atlas-search",
                        "status": "verified",
                        "detail": (
                            "an Atlas Search index served $search; the index was then dropped"
                        ),
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                    {
                        "capability": "vector-index",
                        "probe": "atlas-vector-search",
                        "status": "failed",
                        "detail": "the query vector was not ranked first",
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                ],
            },
        },
        "discover: server info refused": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                (
                    "raised MongoStoreError: server info failed: not authorised for this "
                    "operation (MongoDB code 13)."
                ),
            ],
            "report": None,
        },
        "discover: a probe raises": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                    "{'$set': {'value': 2.5}})"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                    "{'value': 1})"
                ),
                "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
                "client1['example_db']['dpl_probe_documents'].count_documents({})",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "raised TypeError: 'int' object is not iterable",
            ],
            "report": None,
        },
        "discover: cleanup refused": {
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mo"
                    "ngodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': 'probe-1', "
                    "'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': 'probe-1'}, "
                    "{'$set': {'value': 2.5}})"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'}, "
                    "{'value': 1})"
                ),
                "client1['example_db']['dpl_probe_documents'].delete_one({'_id': 'probe-1'})",
                "client1['example_db']['dpl_probe_documents'].count_documents({})",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', 'n'], "
                    "'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', 'n': "
                    "'one'})"
                ),
                "client1['example_db'].list_collections(filter={'name': 'dpl_probe_validated'})",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_many([{'_id': 'a0', "
                    "'group': 0, 'value': 0}, {'_id': 'a1', 'group': 1, 'value': 1}, {'_id': "
                    "'a2', 'group': 2, 'value': 2}, {'_id': 'a3', 'group': 0, 'value': 3}, "
                    "{'_id': 'a4', 'group': 1, 'value': 4}, {'_id': 'a5', 'group': 2, 'value': "
                    "5}, {'_id': 'a6', 'group': 0, 'value': 6}, {'_id': 'a7', 'group': 1, "
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', 'group': "
                    "0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': 'a11', "
                    "'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, {'_id': "
                    "'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, 'value': 14}, "
                    "{'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', 'group': 1, "
                    "'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, {'_id': 'a18', "
                    "'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, 'value': 19}, {'_id': "
                    "'a20', 'group': 2, 'value': 20}, {'_id': 'a21', 'group': 0, 'value': 21}, "
                    "{'_id': 'a22', 'group': 1, 'value': 22}, {'_id': 'a23', 'group': 2, "
                    "'value': 23}, {'_id': 'a24', 'group': 0, 'value': 24}, {'_id': 'a25', "
                    "'group': 1, 'value': 25}, {'_id': 'a26', 'group': 2, 'value': 26}, {'_id': "
                    "'a27', 'group': 0, 'value': 27}, {'_id': 'a28', 'group': 1, 'value': 28}, "
                    "{'_id': 'a29', 'group': 2, 'value': 29}])"
                ),
                (
                    "client1['example_db']['dpl_probe_documents'].aggregate([{'$match': "
                    "{'value': {'$gte': 0}}}, {'$group': {'_id': '$group', 'n': {'$sum': 1}, "
                    "'total': {'$sum': '$value'}}}, {'$sort': {'_id': 1}}])"
                ),
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1.start_session()",
                "client1.session1.__enter__()",
                (
                    "client1.session1.with_transaction(<function "
                    "probe_transactions.<locals>.body.<locals>.commit>)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', 'step': "
                    "1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', 'step': "
                    "2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', 'step': "
                    "3}, session=client1.session2)"
                ),
                "client1.session2.abort_transaction()",
                "client1.session2.__exit__(None)",
                "client1['example_db']['dpl_probe_events'].find({}, {'_id': 1})",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].create_collection('dpl_probe_events')",
                "client1['example_db']['dpl_probe_events'].watch(max_await_time_ms=500)",
                "client1['example_db']['dpl_probe_events'].stream1.__enter__()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 'cs-1', "
                    "'kind': 'insert'})"
                ),
                "client1['example_db']['dpl_probe_events'].stream1.try_next()",
                "client1['example_db']['dpl_probe_events'].stream1.__exit__(None)",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].create_collection('dpl_probe_texts')",
                (
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', 'body': "
                    "'alpha harbour gross domestic product'}, {'_id': 't1', 'body': 'bravo "
                    "population census estimate'}, {'_id': 't2', 'body': 'charlie harbour "
                    "freight tonnage'}, {'_id': 't3', 'body': 'delta wage median weekly pay'}, "
                    "{'_id': 't4', 'body': 'echo gross value added industry'}, {'_id': 't5', "
                    "'body': 'foxtrot harbour passenger arrivals'}, {'_id': 't6', 'body': 'golf "
                    "population ageing ratio'}, {'_id': 't7', 'body': 'hotel inflation consumer "
                    "prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': "
                    "'harbour'}})"
                ),
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "vector.synthetic_vectors(32, 8, seed='dpl-mongodb')",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.58984375, "
                    "-0.7626953125, -0.107421875, -0.95703125, -0.966796875, 0.0361328125, "
                    "0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                    "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': "
                    "{'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                (
                    "vector.nearest([0.58984375, -0.7626953125, -0.107421875, -0.95703125, "
                    "-0.966796875, 0.0361328125, 0.1298828125, 0.63671875], <3532 characters, "
                    "sha256 d6d24ea10b6ed563d1d46f248fa70c9f7220a58b0eb2e4505ca16ff587b68fb4, "
                    "from '[(0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.9'>, 5, "
                    "'cosine')"
                ),
                "client1['example_db'].list_collection_names()",
                (
                    "raised MongoStoreError: clean up probes failed: not authorised for this "
                    "operation (MongoDB code 13)."
                ),
            ],
            "report": None,
        },
        "full report, documented profile": {
            "provider": "mongodb-atlas",
            "server": {
                "version": "8.0.4",
                "replica_set": True,
                "max_wire_version": 25,
                "logical_session_timeout_minutes": 30,
            },
            "capabilities": {
                "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                "transactions": {"documented": "documented", "probe": "verified"},
                "json-documents": {"documented": "documented", "probe": "verified"},
                "vector-storage": {"documented": "documented", "probe": "verified"},
                "vector-similarity": {"documented": "documented", "probe": "verified"},
                "vector-index": {"documented": "documented", "probe": "verified"},
                "full-text-search": {"documented": "documented", "probe": "verified"},
                "document-store": {"documented": "documented", "probe": "verified"},
                "change-streams": {"documented": "documented", "probe": "verified"},
            },
            "probes": [
                {
                    "capability": "document-store",
                    "probe": "crud",
                    "status": "verified",
                    "detail": "insert, find, update and delete of one document",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "document-store",
                    "probe": "json-schema-validation",
                    "status": "verified",
                    "detail": (
                        "$jsonSchema with validationAction=error refused an invalid document (121)"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "aggregation",
                    "status": "verified",
                    "detail": "$match, $group and $sort over 30 documents",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "transactions",
                    "probe": "multi-document",
                    "status": "verified",
                    "detail": "a two-document transaction committed; an aborted one left nothing",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "change-streams",
                    "probe": "change-stream",
                    "status": "verified",
                    "detail": "an insert produced a change event with a resume token",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "text-index",
                    "status": "verified",
                    "detail": "a text index matched 3 of 8 synthetic sentences",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-storage",
                    "probe": "double-arrays",
                    "status": "verified",
                    "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "aggregation-cosine",
                    "status": "verified",
                    "detail": (
                        "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "atlas-search",
                    "status": "verified",
                    "detail": "an Atlas Search index served $search; the index was then dropped",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "vector-index",
                    "probe": "atlas-vector-search",
                    "status": "verified",
                    "detail": (
                        "$vectorSearch served by a vector index; top-1 exact, 5/5 overlap with "
                        "exact search; the index was then dropped"
                    ),
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
            ],
        },
        "full report, deployment's evidence": {
            "provider": "mongodb-atlas",
            "server": {
                "version": "8.0.4",
                "replica_set": True,
                "max_wire_version": 25,
                "logical_session_timeout_minutes": 30,
            },
            "capabilities": {
                "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                "transactions": {"documented": "verified", "probe": "verified"},
                "json-documents": {"documented": "verified", "probe": "verified"},
                "vector-storage": {"documented": "verified", "probe": "verified"},
                "vector-similarity": {"documented": "verified", "probe": "verified"},
                "vector-index": {"documented": "documented", "probe": "verified"},
                "full-text-search": {"documented": "verified", "probe": "verified"},
                "document-store": {"documented": "verified", "probe": "verified"},
                "change-streams": {"documented": "verified", "probe": "verified"},
            },
            "probes": [
                {
                    "capability": "document-store",
                    "probe": "crud",
                    "status": "verified",
                    "detail": "insert, find, update and delete of one document",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "document-store",
                    "probe": "json-schema-validation",
                    "status": "verified",
                    "detail": (
                        "$jsonSchema with validationAction=error refused an invalid document (121)"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "aggregation",
                    "status": "verified",
                    "detail": "$match, $group and $sort over 30 documents",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "transactions",
                    "probe": "multi-document",
                    "status": "verified",
                    "detail": "a two-document transaction committed; an aborted one left nothing",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "change-streams",
                    "probe": "change-stream",
                    "status": "verified",
                    "detail": "an insert produced a change event with a resume token",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "text-index",
                    "status": "verified",
                    "detail": "a text index matched 3 of 8 synthetic sentences",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-storage",
                    "probe": "double-arrays",
                    "status": "verified",
                    "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "aggregation-cosine",
                    "status": "verified",
                    "detail": (
                        "exact cosine top-5 in an aggregation pipeline matches Python to 1e-9"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "atlas-search",
                    "status": "verified",
                    "detail": "an Atlas Search index served $search; the index was then dropped",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "vector-index",
                    "probe": "atlas-vector-search",
                    "status": "verified",
                    "detail": (
                        "$vectorSearch served by a vector index; top-1 exact, 5/5 overlap with "
                        "exact search; the index was then dropped"
                    ),
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
            ],
        },
        "full report, nothing registered": (
            "raised KeyError: \"Unknown provider 'mongodb-atlas'; known: .\""
        ),
        "full report, another provider only": (
            "raised KeyError: \"Unknown provider 'mongodb-atlas'; known: example-other.\""
        ),
        "constructed report, outcome": {
            "object-storage": "skipped",
            "relational-sql": "skipped",
            "transactions": "skipped",
            "distributed-transactions": "skipped",
            "columnar-analytics": "verified",
            "json-documents": "skipped",
            "vector-storage": "skipped",
            "vector-similarity": "skipped",
            "vector-index": "skipped",
            "full-text-search": "failed",
            "document-store": "verified",
            "change-streams": "verified",
            "hybrid-execution": "skipped",
            "iceberg-tables": "skipped",
            "ducklake-tables": "skipped",
            "event-broker": "skipped",
        },
        "constructed report, documented profile": {
            "provider": "mongodb-atlas",
            "server": {"version": "8.0.4", "replica_set": True},
            "capabilities": {
                "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                "transactions": {"documented": "documented", "probe": "skipped"},
                "columnar-analytics": {"documented": "unknown", "probe": "verified"},
                "json-documents": {"documented": "documented", "probe": "skipped"},
                "vector-storage": {"documented": "documented", "probe": "skipped"},
                "vector-similarity": {"documented": "documented", "probe": "skipped"},
                "vector-index": {"documented": "documented", "probe": "skipped"},
                "full-text-search": {"documented": "documented", "probe": "failed"},
                "document-store": {"documented": "documented", "probe": "verified"},
                "change-streams": {"documented": "documented", "probe": "verified"},
            },
            "probes": [
                {
                    "capability": "change-streams",
                    "probe": "change-stream",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "vector-index",
                    "probe": "atlas-vector-search",
                    "status": "skipped",
                    "detail": "x",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "text-index",
                    "status": "failed",
                    "detail": "x",
                    "error_code": 27,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "atlas-search",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "document-store",
                    "probe": "crud",
                    "status": "skipped",
                    "detail": "not run",
                    "error_code": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "document-store",
                    "probe": "validation",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 12.3,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "example",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
            ],
        },
        "constructed report, deployment's evidence": {
            "provider": "mongodb-atlas",
            "server": {"version": "8.0.4", "replica_set": True},
            "capabilities": {
                "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                "transactions": {"documented": "verified", "probe": "skipped"},
                "columnar-analytics": {"documented": "unknown", "probe": "verified"},
                "json-documents": {"documented": "verified", "probe": "skipped"},
                "vector-storage": {"documented": "verified", "probe": "skipped"},
                "vector-similarity": {"documented": "verified", "probe": "skipped"},
                "vector-index": {"documented": "documented", "probe": "skipped"},
                "full-text-search": {"documented": "verified", "probe": "failed"},
                "document-store": {"documented": "verified", "probe": "verified"},
                "change-streams": {"documented": "verified", "probe": "verified"},
            },
            "probes": [
                {
                    "capability": "change-streams",
                    "probe": "change-stream",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "vector-index",
                    "probe": "atlas-vector-search",
                    "status": "skipped",
                    "detail": "x",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "text-index",
                    "status": "failed",
                    "detail": "x",
                    "error_code": 27,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "atlas-search",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "document-store",
                    "probe": "crud",
                    "status": "skipped",
                    "detail": "not run",
                    "error_code": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "document-store",
                    "probe": "validation",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 12.3,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "example",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
            ],
        },
        "constructed report, nothing registered": (
            "raised KeyError: \"Unknown provider 'mongodb-atlas'; known: .\""
        ),
        "constructed report, another provider only": (
            "raised KeyError: \"Unknown provider 'mongodb-atlas'; known: example-other.\""
        ),
        "constructed report, another provider ID": {
            "provider": "example-other",
            "server": {},
            "capabilities": {
                "relational-sql": {"documented": "unsupported", "probe": "skipped"},
                "transactions": {"documented": "documented", "probe": "skipped"},
                "columnar-analytics": {"documented": "unknown", "probe": "verified"},
                "json-documents": {"documented": "documented", "probe": "skipped"},
                "vector-storage": {"documented": "documented", "probe": "skipped"},
                "vector-similarity": {"documented": "documented", "probe": "skipped"},
                "vector-index": {"documented": "documented", "probe": "skipped"},
                "full-text-search": {"documented": "documented", "probe": "failed"},
                "document-store": {"documented": "documented", "probe": "verified"},
                "change-streams": {"documented": "documented", "probe": "verified"},
            },
            "probes": [
                {
                    "capability": "change-streams",
                    "probe": "change-stream",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "vector-index",
                    "probe": "atlas-vector-search",
                    "status": "skipped",
                    "detail": "x",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "text-index",
                    "status": "failed",
                    "detail": "x",
                    "error_code": 27,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "atlas-search",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "document-store",
                    "probe": "crud",
                    "status": "skipped",
                    "detail": "not run",
                    "error_code": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "document-store",
                    "probe": "validation",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 12.3,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "example",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
            ],
        },
        "module": [
            (
                "('dpl_probe_', 'dpl_probe_documents', 'dpl_probe_validated', "
                "'dpl_probe_events', 'dpl_probe_texts', 'dpl_probe_vectors')"
            ),
            (
                "('dpl_probe_documents', 'dpl_probe_validated', 'dpl_probe_events', "
                "'dpl_probe_texts', 'dpl_probe_vectors')"
            ),
            "('dpl_probe_search', 'dpl_probe_vector', 3, 8, 32)",
            (
                "('alpha harbour gross domestic product', 'bravo population census estimate', "
                "'charlie harbour freight tonnage', 'delta wage median weekly pay', 'echo gross "
                "value added industry', 'foxtrot harbour passenger arrivals', 'golf population "
                "ageing ratio', 'hotel inflation consumer prices')"
            ),
            "['RuntimeError', 'RuntimeError']",
            (
                "{'capability': 'vector-index', 'probe': 'x', 'status': 'verified', 'detail': "
                "'', 'error_code': None, 'elapsed_ms': 0.0}"
            ),
        ],
    },
    "quota": {
        "a cluster-wide role": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'measured', 0.02, 'ok')",
            "('collections', 5, 'measured', 0.01, 'ok')",
            "('search-indexes', 2, 'measured', 0.666667, 'ok')",
        ],
        "every cluster-wide role": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'measured', 0.02, 'ok')",
            "('collections', 5, 'measured', 0.01, 'ok')",
            "('search-indexes', 2, 'measured', 0.666667, 'ok')",
        ],
        "database roles only": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'lower-bound', 0.02, 'ok')",
            "('collections', 5, 'lower-bound', 0.01, 'ok')",
            "('search-indexes', 2, 'lower-bound', 0.666667, 'ok')",
        ],
        "a cluster-wide role name on a user database": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'lower-bound', 0.02, 'ok')",
            "('collections', 5, 'lower-bound', 0.01, 'ok')",
            "('search-indexes', 2, 'lower-bound', 0.666667, 'ok')",
        ],
        "roles refused": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'lower-bound', 0.02, 'ok')",
            "('collections', 5, 'lower-bound', 0.01, 'ok')",
            "('search-indexes', 2, 'lower-bound', 0.666667, 'ok')",
        ],
        "search indexes refused": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=None, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'measured', 0.02, 'ok')",
            "('collections', 5, 'measured', 0.01, 'ok')",
            "('search-indexes', None, None, None, 'unknown')",
        ],
        "no user databases": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1.list_database_names()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=0, "
                "unit='bytes', method='dbStats dataSize + indexSize over 0 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=0, "
                "unit='databases', method='0 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=0, "
                "unit='collections', method='dbStats collections over 0 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=0, "
                "unit='indexes', method='$listSearchIndexes over 0 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 0, 'estimated', 0.0, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 0, 'measured', 0.0, 'ok')",
            "('collections', 0, 'measured', 0.0, 'ok')",
            "('search-indexes', 0, 'measured', 0.0, 'ok')",
        ],
        "partial statistics": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='mongodb-atlas', metric='storage', value=22023, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='mongodb-atlas', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 22023, 'estimated', 4.4e-05, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'measured', 0.02, 'ok')",
            "('collections', 5, 'measured', 0.01, 'ok')",
            "('search-indexes', 2, 'measured', 0.666667, 'ok')",
        ],
        "database statistics refused": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            (
                "raised MongoStoreError: database stats failed: not authorised for this "
                "operation (MongoDB code 13)."
            ),
        ],
        "listing refused": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            (
                "raised MongoStoreError: list databases failed: not authorised for this "
                "operation (MongoDB code 13)."
            ),
        ],
        "another provider ID": [
            "datetime.now(datetime.timezone.utc)",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.admin.command('connectionStatus')",
            "client1.list_database_names()",
            "client1['example_db'].command('dbStats')",
            "client1['example_other'].command('dbStats')",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_publications'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            "returned 8 figures",
            (
                "Measurement(provider_id='example-other', metric='storage', value=250050688, "
                "unit='bytes', method='dbStats dataSize + indexSize over 2 listable "
                "database(s)', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='databases', value=2, "
                "unit='databases', method='2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='collections', value=5, "
                "unit='collections', method='dbStats collections over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='search-indexes', value=2, "
                "unit='indexes', method='$listSearchIndexes over 2 listable database(s)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='connections', value=None, "
                "unit='connections', method='not exposed to database users on the Free tier', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='operations-per-second', "
                "value=None, unit='operations', method='not exposed to database users on the "
                "Free tier', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                "'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='data-transfer-in', value=None, "
                "unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='example-other', metric='data-transfer-out', "
                "value=None, unit='bytes', method='Atlas UI only (rolling 7 days)', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: 'measured'>)"
            ),
            "('storage', 250050688, 'estimated', 0.500101, 'ok')",
            "('connections', None, None, None, 'unknown')",
            "('operations-per-second', None, None, None, 'unknown')",
            "('data-transfer-in', None, None, None, 'unknown')",
            "('data-transfer-out', None, None, None, 'unknown')",
            "('databases', 2, 'measured', 0.02, 'ok')",
            "('collections', 5, 'measured', 0.01, 'ok')",
            "('search-indexes', 2, 'measured', 0.666667, 'ok')",
        ],
        "module": [
            (
                "['atlasAdmin@admin', 'readAnyDatabase@admin', 'readWriteAnyDatabase@admin', "
                "'root@admin']"
            ),
            (
                "(('connections', 'connections', 'not exposed to database users on the Free "
                "tier'), ('operations-per-second', 'operations', 'not exposed to database users "
                "on the Free tier'), ('data-transfer-in', 'bytes', 'Atlas UI only (rolling 7 "
                "days)'), ('data-transfer-out', 'bytes', 'Atlas UI only (rolling 7 days)'))"
            ),
        ],
    },
}


# Frozen from this package: mongodb_vectors with the default VECTOR_SEED.
DEFAULT_SEED_FROZEN: dict[str, dict[str, Any]] = {
    "vectors": {
        "synthetic vectors": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "returned <3527 characters, sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb7"
                "7e0054651ae4c10e8b, from '[(0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8'>"
            ),
        ],
        "vector storage": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector storage, a vector differs": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'stored vectors differ from the source', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector storage, quota exceeded": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            (
                "returned {'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'the free-tier storage quota is exceeded', 'error_code': "
                "8000, 'elapsed_ms': 1.5}"
            ),
        ],
        "exact similarity": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'verified', "
                "'detail': 'exact cosine top-5 in an aggregation pipeline matches Python to "
                "1e-9', 'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, top 3": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 3}])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 3, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'verified', "
                "'detail': 'exact cosine top-3 in an aggregation pipeline matches Python to "
                "1e-9', 'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, vectors missing": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "returned {'capability': 'vector-similarity', 'probe': 'aggregation-cosine', "
                "'status': 'failed', 'detail': 'unexpected ProbeSkipped', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "exact similarity, scores differ": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'server cosine scores differ from the exact computation', "
                "'error_code': None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, fewer results": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'fewer results than requested', 'error_code': None, 'elapsed_ms': "
                "1.5}]"
            ),
        ],
        "exact similarity, another nearest": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'the query vector is not its own nearest neighbour', 'error_code': "
                "None, 'elapsed_ms': 1.5}]"
            ),
        ],
        "exact similarity, refused": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': {'score': "
                "{'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                "'$$this']}, {'$arrayElemAt': [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375], "
                "'$$this']}]}]}}}, {'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, "
                "8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', "
                "'$$this']}]}]}}}}, 1.8134820842504789]}]}}}, {'$sort': {'score': -1, '_id': "
                "1}}, {'$limit': 5}])"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-similarity', 'probe': 'aggregation-cosine', 'status': 'failed', "
                "'detail': 'the command is not available on this tier', 'error_code': 8000, "
                "'elapsed_ms': 1.5}]"
            ),
        ],
        "vector search": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.962890625, "
                "-0.033203125, -0.81640625, -0.349609375, -0.8466796875, -0.88671875, "
                "0.19140625, -0.1787109375], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'verified', 'detail': "
                "'$vectorSearch served by a vector index; top-1 exact, 5/5 overlap with exact "
                "search; the index was then dropped', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, limit reached": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "client1['example_other'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_other']['things'].list_search_indexes()",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'skipped', 'detail': "
                "\"the Free cluster's three search indexes are in use\", 'error_code': None, "
                "'elapsed_ms': 1.5}]"
            ),
        ],
        "vector search, vectors missing": [
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "returned {'capability': 'vector-index', 'probe': 'atlas-vector-search', "
                "'status': 'failed', 'detail': 'unexpected ProbeSkipped', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "vector search, not ranked first": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.962890625, "
                "-0.033203125, -0.81640625, -0.349609375, -0.8466796875, -0.88671875, "
                "0.19140625, -0.1787109375], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the query vector was not ranked first', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "vector search, no results": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.962890625, "
                "-0.033203125, -0.81640625, -0.349609375, -0.8466796875, -0.88671875, "
                "0.19140625, -0.1787109375], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the query vector was not ranked first', 'error_code': None, 'elapsed_ms': "
                "5001.5}]"
            ),
        ],
        "vector search, partial overlap": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            (
                "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': [0.962890625, "
                "-0.033203125, -0.81640625, -0.349609375, -0.8466796875, -0.88671875, "
                "0.19140625, -0.1787109375], 'numCandidates': 32, 'limit': 5}}, {'$project': "
                "{'_id': 1}}])"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                "-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], <3527 characters, "
                "sha256 c4086eb3d59ac54741ee01c980ebb227909932caba0fb77e0054651ae4c10e8b, from "
                "'[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'verified', 'detail': "
                "'$vectorSearch served by a vector index; top-1 exact, 1/5 overlap with exact "
                "search; the index was then dropped', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, build failed": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the search index build failed', 'error_code': None, 'elapsed_ms': 5001.5}]"
            ),
        ],
        "vector search, not queryable in 10 s": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "time.sleep(5)",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_vector')",
            "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the search index was not queryable within 10 s', 'error_code': None, "
                "'elapsed_ms': 10001.5}]"
            ),
        ],
        "vector search, creation refused": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd.mongod"
                "b.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                "retryWrites=True, retryReads=True, w='majority')"
            ),
            "client1['example_db'].drop_collection('dpl_probe_vectors')",
            "client1['example_db'].create_collection('dpl_probe_vectors')",
            (
                "client1['example_db']['dpl_probe_vectors'].insert_many(<4349 characters, sha256 "
                "25c80cc81bc79b906d6be480d9b69e6eb7886e5f57b1591aa0b60e31d60f5e33, from "
                "\"[{'_id': 0, 'embedding': [0.962890625, -0.033203125, -0.8164\">)"
            ),
            "client1['example_db']['dpl_probe_vectors'].find({})",
            "client1.list_database_names()",
            "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
            "client1['example_db']['example_things'].list_search_indexes()",
            "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            "client1['example_db']['dpl_probe_vectors'].count_documents({})",
            (
                "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': [{'type': "
                "'vector', 'path': 'embedding', 'numDimensions': 8, 'similarity': 'cosine'}]}})"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '32 synthetic 8-dimensional vectors round-tripped "
                "exactly', 'error_code': None, 'elapsed_ms': 1.5}, {'capability': "
                "'vector-index', 'probe': 'atlas-vector-search', 'status': 'failed', 'detail': "
                "'the command is not available on this tier', 'error_code': 8000, 'elapsed_ms': "
                "1.5}]"
            ),
        ],
        "similarity pipeline, first vector": [
            "vector.synthetic_vectors(32, 8, seed='dpl-probe')",
            (
                "returned [{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': "
                "[0, 8]}, 'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': [[0.962890625, "
                "-0.033203125, -0.81640625, -0.349609375, -0.8466796875, -0.88671875, "
                "0.19140625, -0.1787109375], '$$this']}]}]}}}, {'$multiply': [{'$sqrt': "
                "{'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, 'in': {'$add': "
                "['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', '$$this']}, "
                "{'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, 1.8134820842504789]}]}}}, "
                "{'$sort': {'score': -1, '_id': 1}}, {'$limit': 5}]"
            ),
        ],
        "similarity pipeline, small": [
            (
                "[{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 3]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': [[1.0, 2.0, 2.0], '$$this']}]}]}}}, "
                "{'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, 3]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                "3.0]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': 2}]"
            ),
            (
                "[{'$project': {'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 1]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': [[0.25], '$$this']}]}]}}}, "
                "{'$multiply': [{'$sqrt': {'$reduce': {'input': {'$range': [0, 1]}, "
                "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': "
                "['$embedding', '$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                "0.25]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': 1}]"
            ),
        ],
    },
}


# Tests ------------------------------------------------------------------------------------

CONNECTORS = SimpleNamespace(
    capabilities=connectors_capabilities,
    quota=connectors_quota,
    store=mongodb_store,
    settings=mongodb_settings,
    registry=provider_registry,
    model=core_providers,
)
"""This package's modules, in the roles the scenarios give the lab's."""
LAB_CASES = [(scenario, case) for scenario, cases in LAB_FROZEN.items() for case in cases]
DEFAULT_SEED_CASES = [
    (scenario, case) for scenario, cases in DEFAULT_SEED_FROZEN.items() for case in cases
]


@contextmanager
def _registry() -> Iterator[Callable[[Any], None]]:
    """``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does; the registry is restored afterwards."""
    saved = provider_registry.REGISTRATIONS, provider_registry._registered

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    try:
        yield register
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved


@pytest.fixture(scope="module")
def lab_seed_reports() -> dict[str, dict[str, Any]]:
    """Every scenario on this package's modules, with ``VECTOR_SEED`` set as the lab sets it."""
    with _registry() as register, _patched(connectors_capabilities, "VECTOR_SEED", LAB_SEED):
        return {name: run(CONNECTORS, register) for name, run in MONGODB_SCENARIOS.items()}


@pytest.fixture(scope="module")
def default_seed_reports() -> dict[str, dict[str, Any]]:
    """The vector scenario on this package's modules, with the default ``VECTOR_SEED``."""
    with _registry() as register:
        return {"vectors": mongodb_vectors(CONNECTORS, register)}


@pytest.mark.parametrize(("scenario", "case"), LAB_CASES)
def test_lab_calls_and_outcomes_are_frozen(
    lab_seed_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert lab_seed_reports[scenario][case] == LAB_FROZEN[scenario][case]


def test_every_lab_case_is_frozen(lab_seed_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: list(cases) for name, cases in lab_seed_reports.items()} == {
        name: list(cases) for name, cases in LAB_FROZEN.items()
    }


@pytest.mark.parametrize(("scenario", "case"), DEFAULT_SEED_CASES)
def test_default_seed_calls_and_outcomes_are_frozen(
    default_seed_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert default_seed_reports[scenario][case] == DEFAULT_SEED_FROZEN[scenario][case]


def test_every_default_seed_case_is_frozen(
    default_seed_reports: dict[str, dict[str, Any]],
) -> None:
    assert {name: list(cases) for name, cases in default_seed_reports.items()} == {
        name: list(cases) for name, cases in DEFAULT_SEED_FROZEN.items()
    }


def test_the_seed_is_the_only_difference() -> None:
    """The default seed and the lab's are used where the lab used its own, and nowhere else."""
    lab = repr(LAB_FROZEN["vectors"])
    default = repr(DEFAULT_SEED_FROZEN["vectors"])
    assert connectors_capabilities.VECTOR_SEED == "dpl-probe"
    assert f"seed={LAB_SEED!r}" in lab and LAB_SEED not in default
    assert lab.count(f"seed={LAB_SEED!r}") == default.count("seed='dpl-probe'") > 10
    assert LAB_SEED not in repr(LAB_FROZEN).replace(f"seed={LAB_SEED!r}", "")


def test_the_scenario_provider_is_the_documented_profile() -> None:
    """The reports and assessments above were built over the documented profile itself."""
    assert mongodb_provider(core_providers) == documented.MONGODB_ATLAS


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
