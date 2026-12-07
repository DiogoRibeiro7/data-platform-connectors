"""Byte-equality with data-platform-lab for the MongoDB CLI.

The prog string, every help text, message, refusal and sanitised error, the exit codes, the JSON
the commands print and write, every call the CLI makes through PyMongo, and every request it
sends to the Atlas Administration API must not change when the lab's ``data-platform-lab mongodb``
starts calling this module: operators and workflows read that output, the lab's receipts,
reports and ledger entries are compared with earlier ones, and its cluster has received these
requests. Every expected value below was computed by running the lab's own code at
``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src`` with DataExcept 1.2.0) on Python
3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. The scenario code is shared: it is the
code that ran against the lab. The commands run against recording stand-ins for PyMongo over an
in-memory server and for the Administration API's transport and ``urlopen``, never a cluster or
a network; the password, the service account's secret and the access token are never logged.
Only argparse's own usage wrapping and choice quoting, which differ between Python versions, are
normalised (``_lines``).

This package runs in lab mode: ``cli.support.DEFAULT_CACHE`` is the lab's research cache and
``document.mongodb.capabilities.VECTOR_SEED`` the lab's seed, as the lab's root sets them. With
this package's own defaults only the cache passed to the resolver and the probe vectors sent to
the server change; every output, exit status and file stays the lab's. All inputs are neutral
examples.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import io
import json
import math
import os
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import chdir, contextmanager, redirect_stderr, redirect_stdout
from datetime import date, datetime
from operator import itemgetter
from pathlib import Path
from types import FunctionType, SimpleNamespace
from typing import Any
from urllib.error import URLError

import pytest
from data_platform_core import tables as core_tables
from data_platform_core.config import errors as core_errors
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.cli import mongodb as connectors_mongodb_cli
from data_platform_connectors.cli import support as connectors_cli_support
from data_platform_connectors.document import publication as document_publication
from data_platform_connectors.document.mongodb import atlas as mongodb_atlas
from data_platform_connectors.document.mongodb import capabilities as connectors_capabilities
from data_platform_connectors.document.mongodb import quota as connectors_quota
from data_platform_connectors.document.mongodb import store as mongodb_store
from data_platform_connectors.providers import registry as provider_registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# mongodb/cli.py (with publishing/cli_support.py, the mongodb/ modules it calls,
# documents/publication.py, config/mongodb.py, config/providers.py and tables.py) at
# SOURCE_COMMIT. The scenario takes ``modules``, the modules it drives in the roles the lab's
# play (``support`` and ``mongodb_cli`` for the two CLI modules; ``store``, ``atlas``,
# ``capabilities``, ``quota`` and ``publication``, whose seams a case patches; ``model``, the
# provider model; ``tables`` and ``errors`` for the exceptions a resolver raises), a scratch
# directory, and ``register``, which makes a mapping of providers the registry that the
# capability report and the quota assessments read. PyMongo is a recording stand-in over an
# in-memory server, and the Atlas Administration API a recording stand-in for the transport and
# for ``urlopen``; no command reaches a network. Every input is a neutral example, and the
# password, the service account's secret and the access token are never logged.

LONG = 1500
"""A logged argument whose ``repr`` is longer is logged as its length, SHA-256 and start."""
HOST = "example-cluster.ab12cd.mongodb.net"
CLUSTER = "example-cluster"
USER = "example_user"
PASSWORD = "example-password-1"
DATABASE = "example_db"
PROJECT = "a1b2c3d4e5f6a7b8c9d0e1f2"
CLIENT_ID = "mdb_sa_id_example0001"
CLIENT_SECRET = "mdb_sa_sk_example0001"
TOKEN = "example-access-token"
HIDDEN = {PASSWORD: "<password>", CLIENT_SECRET: "<client secret>", TOKEN: "<token>"}
"""Values that are never logged: each is replaced by its placeholder."""
PUBLIC_IP = "8.8.4.4"  # a global address; no network call is made
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
CLOCK = datetime(2026, 12, 7, 12, 0, 0)
"""What ``datetime.now`` returns in the publication, quota and Atlas modules (in the given zone)."""
SERVER_TEXT = f"bad auth : authentication failed for {USER} on {HOST}"
"""Server text that a sanitised error must never repeat."""
MONGODB_SETTINGS: dict[str, str] = {
    "MONGODB_CLUSTER": CLUSTER,
    "MONGODB_HOST": HOST,
    "MONGODB_DATABASE": DATABASE,
    "MONGODB_USERNAME": USER,
    "MONGODB_PASSWORD": PASSWORD,
    "MONGODB_ATLAS_PROJECT_ID": PROJECT,
    "MONGODB_ATLAS_CLIENT_ID": CLIENT_ID,
    "MONGODB_ATLAS_CLIENT_SECRET": CLIENT_SECRET,
}
LOCAL_SETTINGS = {"MONGODB_URI": "mongodb://localhost:27017/", "MONGODB_DATABASE": DATABASE}
ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0", "NO_COLOR": "1", "FORCE_COLOR": None}
"""Process settings while a command runs: argparse wraps at 100 columns, never in colour."""
_CHOICES = re.compile(r"\(choose from (?P<choices>.*)\)$")
Answers = list[tuple[str, list[Any]]]


def _lines(text: str) -> list[str]:
    """``text`` as lines, with each argparse usage on one line and invalid choices unquoted.

    Python 3.13 wraps a long usage differently from 3.11 and 3.12, and Python 3.12 stopped
    quoting the choices of an invalid-choice error. Neither comes from the CLI, so neither is
    frozen; every other character is.
    """
    lines: list[str] = []
    usage = False
    for line in text.splitlines():
        if usage and line.startswith(" "):
            lines[-1] = f"{lines[-1]} {line.strip()}"
            continue
        usage = line.startswith("usage: ")
        match = _CHOICES.search(line) if "invalid choice: " in line else None
        if match is not None:
            line = f"{line[: match.start('choices')]}{match['choices'].replace(chr(39), '')})"
        lines.append(line)
    return lines


def _scrub(text: str) -> str:
    for value, placeholder in HIDDEN.items():
        text = text.replace(value, placeholder)
    return text


def _shown(value: Any) -> str:
    """``repr`` without memory addresses or hidden values; a long one is shortened."""
    if isinstance(value, FunctionType):
        text = f"<function {value.__qualname__}>"
    else:
        text = repr(value)
        if text == object.__repr__(value):
            text = f"<{type(value).__name__}>"
    text = _scrub(text)
    if len(text) <= LONG:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"<{len(text)} characters, sha256 {digest}, from {text[:60]!r}>"


class _Log:
    """Every call made on a stand-in, in order, as strings."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def record(self, path: str, /, *args: Any, **kwargs: Any) -> str:
        shown = [_shown(item) for item in args]
        shown += [f"{key}={_shown(item)}" for key, item in kwargs.items()]
        line = f"{path}({', '.join(shown)})"
        self.log.append(line)
        return line


class _Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _home(path: Any) -> str:
    """A path under the home directory as ``~/<posix path>``; any other path as it is."""
    try:
        return "~/" + Path(path).relative_to(Path.home()).as_posix()
    except ValueError:
        return Path(path).as_posix()


class _Time:
    """A stand-in for :mod:`time`: ``sleep`` is logged and moves the clock on at once."""

    def __init__(self, log: _Log) -> None:
        self.log = log
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.00123
        return self.now

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.log.record("time.sleep", seconds)
        self.now += seconds


class _ClockType(type):
    """Instances of the real ``datetime`` count as instances of the stand-in."""

    def __instancecheck__(cls, instance: Any) -> bool:
        return isinstance(instance, datetime)


class _Clock(metaclass=_ClockType):
    """A stand-in for the ``datetime`` class: ``now`` is :data:`CLOCK`, in the given zone."""

    @staticmethod
    def now(tz: Any = None) -> datetime:
        return CLOCK.replace(tzinfo=tz)

    fromisoformat = staticmethod(datetime.fromisoformat)


@contextmanager
def _patched(*patches: tuple[Any, str, Any]) -> Iterator[None]:
    """Set each ``(owner, name, value)``, and the process settings of :data:`ENVIRONMENT`."""
    saved = [(owner, name, getattr(owner, name)) for owner, name, _ in patches]
    environment = {name: os.environ.get(name) for name in ENVIRONMENT}
    for owner, name, value in patches:
        setattr(owner, name, value)
    for name, value in ENVIRONMENT.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value
    try:
        yield
    finally:
        for owner, name, value in reversed(saved):
            setattr(owner, name, value)
        for name, value in environment.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


# A recording stand-in for PyMongo and an in-memory MongoDB behind it.


class OperationFailure(Exception):
    """What PyMongo raises for a server error: a message and the numeric ``code``."""

    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


def _error(name: str, message: str, **attributes: Any) -> Exception:
    """An exception of a class named like a PyMongo error, with ``attributes`` set on it."""
    error: Exception = type(name, (Exception,), {})(message)
    for key, value in attributes.items():
        setattr(error, key, value)
    return error


def _refused(code: int = 13) -> OperationFailure:
    return OperationFailure(f"not authorized on {DATABASE} to execute command (as {USER})", code)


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


class _Request:
    """What the stand-in's ``ReplaceOne`` was called with."""

    def __init__(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        self.args, self.kwargs = args, kwargs

    def __repr__(self) -> str:
        shown = [repr(item) for item in self.args]
        shown += [f"{key}={item!r}" for key, item in self.kwargs.items()]
        return f"ReplaceOne({', '.join(shown)})"


class _Server:
    """A recording stand-in for the ``pymongo`` module and the one server behind it.

    Clients are named ``client<n>``, and every call is logged with the path it was made
    through, such as ``client1['example_db']['dpl_publications'].find_one``. A call is answered
    by the first of ``answers`` whose text occurs in its logged form: its next item, the last one
    repeating. An exception is raised, an :class:`_Edit` changes the server's own answer, and
    anything else is returned. Without a match the server answers as MongoDB would from what it
    holds: documents (``$jsonSchema`` validation and unique ``_id`` on inserts; bulk upserts are
    stored as sent), collection options, views, transactions, change events, text indexes, Atlas
    Search indexes (each built through the states of ``builds``, one per poll by name),
    statistics and the aggregation stages the probes use.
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
        self.roles: list[dict[str, str]] = [{"role": "readWriteAnyDatabase", "db": "admin"}]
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

    def ReplaceOne(self, *args: Any, **kwargs: Any) -> _Request:
        return _Request(args, kwargs)


class _Admin:
    def __init__(self, server: _Server, path: str) -> None:
        self.server, self.path = server, path

    def command(self, *args: Any, **kwargs: Any) -> Any:
        replies: dict[str, dict[str, Any]] = {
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
            if args[0] == "collStats":
                count = len(collections.get(args[1], {}))
                return {
                    "ns": f"{self.name}.{args[1]}",
                    "count": count,
                    "size": 100.0 * count,
                    "storageSize": 4096.0,
                    "totalIndexSize": 4096.0,
                    "ok": 1.0,
                }
            assert args[0] == "dbStats", args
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


class _Cursor(list[dict[str, Any]]):
    """The documents a ``find`` returned, with ``limit`` and ``sort`` logged."""

    def __init__(self, server: _Server, path: str, documents: list[dict[str, Any]]) -> None:
        super().__init__(documents)
        self.server, self.path = server, path

    def limit(self, *args: Any, **kwargs: Any) -> Any:
        def limited() -> _Cursor:
            return _Cursor(self.server, self.path, list(self)[: args[0]])

        return self.server.call(f"{self.path}.limit", limited, *args, **kwargs)

    def sort(self, *args: Any, **kwargs: Any) -> Any:
        def ordered() -> _Cursor:
            found = sorted(self, key=lambda item: str(item[args[0]]), reverse=args[1] == -1)
            return _Cursor(self.server, self.path, found)

        return self.server.call(f"{self.path}.sort", ordered, *args, **kwargs)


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

    def bulk_write(self, *args: Any, **kwargs: Any) -> Any:
        def write() -> SimpleNamespace:
            for request in args[0]:
                filter, document = request.args[:2]
                self._documents(create=True)[filter["_id"]] = copy.deepcopy(dict(document))
            return SimpleNamespace(acknowledged=True)

        return self.server.call(f"{self.path}.bulk_write", write, *args, **kwargs)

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
        def found() -> _Cursor:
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
            shown = [{"_id": item["_id"]} if fields == {"_id": 1} else item for item in documents]
            return _Cursor(self.server, f"{self.path}.cursor", shown)

        return self.server.call(f"{self.path}.find", found, *args, **kwargs)

    def index_information(self, *args: Any, **kwargs: Any) -> Any:
        def indexes() -> dict[str, Any]:
            found = {"_id_": {"v": 2, "key": [("_id", 1)]}}
            if self.key in self.server.text_indexes:
                found["body_text"] = {"v": 2, "key": [("_fts", "text"), ("_ftsx", 1)]}
            return found

        return self.server.call(f"{self.path}.index_information", indexes, *args, **kwargs)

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


# A recording stand-in for the Atlas Administration API: the transport and ``urlopen``.


def _json(value: object) -> bytes:
    return json.dumps(value).encode("utf-8")


def _cluster(**changes: Any) -> bytes:
    """The cluster description the API returns: the configured host on M0, unless changed."""
    region = {
        "providerName": "TENANT",
        "backingProviderName": "AWS",
        "regionName": "EXAMPLE_REGION_1",
        "electableSpecs": {"instanceSize": changes.pop("instance_size", "M0")},
    }
    payload = {
        "name": CLUSTER,
        "clusterType": "REPLICASET",
        "stateName": "IDLE",
        "paused": False,
        "mongoDBVersion": "8.0.4",
        "connectionStrings": {"standardSrv": f"mongodb+srv://{HOST.upper()}"},
        "replicationSpecs": [{"regionConfigs": [region]}],
        **changes,
    }
    return _json(payload)


ACCESS_LIST = {
    "results": [
        {"ipAddress": "198.51.100.1", "cidrBlock": "198.51.100.1/32", "comment": "office"},
        {"cidrBlock": "0.0.0.0/0"},
        {"ipAddress": PUBLIC_IP, "deleteAfterDate": "2026-12-07T13:00:00Z"},
    ],
    "totalCount": 3,
}
ATLAS_RESPONSES: dict[str, tuple[int, bytes]] = {
    "token": (200, _json({"access_token": TOKEN, "expires_in": 3600})),
    "cluster": (200, _cluster()),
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


class _Atlas:
    """A recording stand-in for the transport, answering like the Administration API."""

    def __init__(self, log: _Log, responses: Mapping[str, tuple[int, bytes]]) -> None:
        self.log = log
        self.responses = {**ATLAS_RESPONSES, **responses}

    def __call__(self, *args: Any, **kwargs: Any) -> tuple[int, bytes]:
        method, url, headers = args[:3]
        self.log.record("transport", method, url, _headers(headers), *args[3:], **kwargs)
        return self.responses[_atlas_kind(method, url)]


# Providers, in the classes of ``model``: neutral examples of what a deployment registers.

ATLAS_FREE = "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/"
ATLAS_SEARCH = "https://www.mongodb.com/docs/atlas/atlas-search/limitations/"


def deployed_atlas(model: Any) -> Any:
    """A deployment's MongoDB Atlas M0 cluster: the documented quotas, evidence verified."""
    capability, evidence, quota, gb = model.Capability, model.Evidence, model.Quota, model.GB
    verified = (
        capability.DOCUMENT_STORE,
        capability.JSON_DOCUMENTS,
        capability.TRANSACTIONS,
        capability.CHANGE_STREAMS,
        capability.FULL_TEXT_SEARCH,
        capability.VECTOR_STORAGE,
        capability.VECTOR_SIMILARITY,
    )
    return model.Provider(
        provider_id="mongodb-atlas",
        supplier="MongoDB",
        service="MongoDB Atlas document database (cluster example-cluster)",
        plan="Free (M0)",
        env_file=".env.mongodb",
        capabilities={
            **{item: evidence.VERIFIED for item in verified},
            capability.VECTOR_INDEX: evidence.DOCUMENTED,
            capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "storage",
                0.5 * gb,
                "bytes",
                "instant",
                "cluster",
                ATLAS_FREE,
                "Documented as 0.5 GB; writes are refused once it is exceeded.",
            ),
            quota("connections", 500, "connections", "instant", "cluster", ATLAS_FREE),
            quota(
                "operations-per-second",
                100,
                "operations",
                "second",
                "cluster",
                ATLAS_FREE,
                "Operations beyond the rate are throttled.",
            ),
            quota("data-transfer-in", 10 * gb, "bytes", "rolling-7-days", "cluster", ATLAS_FREE),
            quota("data-transfer-out", 10 * gb, "bytes", "rolling-7-days", "cluster", ATLAS_FREE),
            quota("databases", 100, "databases", "instant", "cluster", ATLAS_FREE),
            quota("collections", 500, "collections", "instant", "cluster", ATLAS_FREE),
            quota(
                "search-indexes",
                3,
                "indexes",
                "instant",
                "cluster",
                ATLAS_SEARCH,
                "Atlas Search and Vector Search indexes combined.",
            ),
        ),
        spending_guard="An example guard: the cluster stays on M0.",
        docs="https://example.org/docs/mongodb-atlas.html",
        category="document",
        engine="mongodb",
        status=model.ProviderStatus.OPERATIONAL,
        auth="One database user; a service account for tier checks",
        credential_references=(
            "MONGODB_USERNAME",
            "MONGODB_PASSWORD",
            "MONGODB_ATLAS_CLIENT_ID",
            "MONGODB_ATLAS_CLIENT_SECRET",
        ),
    )


def local_mongodb(model: Any) -> Any:
    """A deployment's disposable local server: a document store, with no quotas."""
    return model.Provider(
        provider_id="mongodb",
        supplier="MongoDB",
        service="Example local MongoDB",
        plan="Self-hosted",
        env_file=None,
        capabilities={model.Capability.DOCUMENT_STORE: model.Evidence.DOCUMENTED},
        quotas=(),
        spending_guard="Runs locally.",
        docs="https://example.org/docs/mongodb.html",
        category="document",
        engine="mongodb",
        status=model.ProviderStatus.LOCAL,
        auth="Loopback connection",
    )


def providers(model: Any) -> dict[str, Any]:
    made = (deployed_atlas(model), local_mongodb(model))
    return {item.provider_id: item for item in made}


# Pinned sources and the resolver that returns them.

SOURCE_ROWS: tuple[tuple[Any, ...], ...] = (
    ("AAA", 2020, 1.5, date(2020, 12, 31)),
    ("AAA", 2021, None, date(2021, 12, 31)),
    ("BBB", 2020, -0.25, None),
)


def _source(modules: Any, **changes: Any) -> Any:
    arguments: dict[str, Any] = {
        "dataset_id": "example-dataset.observations",
        "name": "observations",
        "columns": (
            ("geo", "VARCHAR"),
            ("year", "SMALLINT"),
            ("value", "DOUBLE"),
            ("observed", "DATE"),
        ),
        "keys": ("geo", "year"),
        "catalog_sha256": CATALOG,
        "parquet_sha256": PARQUET,
        "rows": SOURCE_ROWS,
        **changes,
    }
    return modules.tables.SourceTable(**arguments)


class _Resolver:
    """A source resolver: logs its arguments, then returns ``result`` or raises it."""

    def __init__(self, log: _Log, root: Path, result: Any) -> None:
        self.log = log
        self.root = root
        self.result = result

    def __call__(
        self,
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Any,
        root: Path | None,
    ) -> Any:
        self.log.record(
            "resolver",
            dataset_id,
            catalog_sha256,
            parquet_sha256,
            backend=backend,
            cache_root=_Shown(_home(cache_root)),
            environ=sorted(environ) if environ is not None else None,
            root=_Shown(
                "None"
                if root is None
                else "<root>"
                if root.resolve() == self.root.resolve()
                else "other"
            ),
        )
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


@contextmanager
def _resolver(modules: Any, resolver: Any) -> Iterator[None]:
    previous = modules.support.install_source_resolver(resolver)
    try:
        yield
    finally:
        modules.support.install_source_resolver(previous)


# One case: a root directory with settings files, the server, the API and the commands run there.


def _files(local: bool = False, **changes: str | None) -> dict[str, str]:
    """``.env.mongodb`` with the hosted (or local) settings; a ``None`` change removes one."""
    settings = {**(LOCAL_SETTINGS if local else MONGODB_SETTINGS), **changes}
    text = "".join(f"{key}={value}\n" for key, value in settings.items() if value is not None)
    return {".env.mongodb": text}


class _Run:
    """One case: settings files in a root directory, the server and the API behind them."""

    def __init__(
        self,
        modules: Any,
        root: Path,
        *,
        answers: Answers | None = None,
        atlas: Mapping[str, tuple[int, bytes]] | None = None,
        driver: str = "installed",
        files: dict[str, str] | None = None,
    ) -> None:
        self.modules = modules
        self.root = root.absolute()
        self.log = _Log()
        self.clock = _Time(self.log)
        self.server = _Server(self.log, self.clock, answers)
        self.atlas = _Atlas(self.log, atlas or {})
        self.installed = driver == "installed"
        root.mkdir(parents=True)
        (root / ".env.example").write_text("", encoding="utf-8")
        for name, text in (_files() if files is None else files).items():
            (root / name).write_bytes(text.encode("utf-8"))

    def import_module(self, *args: Any, **kwargs: Any) -> Any:
        self.log.record("import_module", *args, **kwargs)
        if not self.installed:
            raise ModuleNotFoundError(f"No module named {args[0]!r}")
        return self.server

    def urlopen(self, *args: Any, **kwargs: Any) -> Any:
        request = args[0]
        headers = _headers(dict(request.header_items()))
        method, url = request.get_method(), request.full_url
        self.log.record("urlopen", method, url, headers, request.data, *args[1:], **kwargs)
        raise URLError("example network unreachable")

    def scrub(self, text: str) -> str:
        for root in {self.root, self.root.resolve()}:
            for form in (str(root), json.dumps(str(root))[1:-1]):
                text = text.replace(form, "<root>")
        return _scrub(text)

    def argument(self, item: str) -> str:
        """``item`` scrubbed, with a path under the root in POSIX form."""
        text = self.scrub(item)
        return text.replace("\\", "/") if text.startswith("<root>") else text

    def command(
        self,
        main: Any,
        argv: list[str],
        *,
        environ: dict[str, str] | None = None,
        lazy: bool = False,
        urllib: bool = False,
    ) -> dict[str, Any]:
        """Run ``main`` in the root: calls, exit status, output and new or changed files.

        The driver is the stand-in unless ``lazy`` (then the store imports it), and the
        transport the API stand-in unless ``urllib`` (then the default transport calls
        ``urlopen``).
        """
        modules = self.modules
        before = {path for path in self.root.rglob("*") if path.is_file()}
        texts = {path: path.read_bytes() for path in before}
        options: dict[str, Any] = {
            "environ": {"DPL_ENV_DIR": str(self.root)} if environ is None else environ
        }
        if not lazy:
            options["driver"] = self.server
        if not urllib:
            options["transport"] = self.atlas
        stdout, stderr = io.StringIO(), io.StringIO()
        start = len(self.log.log)
        status: Any = 0
        patches = (
            (modules.store, "import_module", self.import_module),
            (modules.atlas, "urlopen", self.urlopen),
            (modules.atlas, "datetime", _Clock),
            (modules.mongodb_cli, "time", self.clock),
            (modules.capabilities, "time", self.clock),
            (modules.publication, "datetime", _Clock),
            (modules.quota, "datetime", _Clock),
        )
        with _patched(*patches), chdir(self.root), redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                main(argv, **options)
            except SystemExit as error:
                status = error.code
            except Exception as error:
                status = f"raised {type(error).__name__}: {error}"
        files = {
            path.relative_to(self.root).as_posix(): self.scrub(path.read_text(encoding="utf-8"))
            for path in sorted(self.root.rglob("*"))
            if path.is_file() and (path not in before or path.read_bytes() != texts[path])
        }
        report: dict[str, Any] = {
            "argv": [self.argument(item) for item in argv],
            "calls": [self.scrub(line) for line in self.log.log[start:]],
            "exit": self.scrub(status) if isinstance(status, str) else status,
            "stdout": _lines(self.scrub(stdout.getvalue())),
        }
        if stderr.getvalue():
            report["stderr"] = _lines(self.scrub(stderr.getvalue()))
        if files:
            report["files"] = {name: text.splitlines() for name, text in files.items()}
        return report


# The MongoDB CLI: every command, against the stand-ins, with a recording resolver for the pins.


def mongodb_cli(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every MongoDB command: checks, connections, tier, access, probes, publication and quota."""
    register(providers(modules.model))
    main = modules.mongodb_cli.main
    cases: dict[str, Any] = {}
    index = 0
    pins = ["--dataset", "example-dataset.observations", "--catalog", CATALOG, "--parquet", PARQUET]
    pins += ["--cache-root", "cache"]
    no_api = _files(
        MONGODB_ATLAS_PROJECT_ID=None,
        MONGODB_ATLAS_CLIENT_ID=None,
        MONGODB_ATLAS_CLIENT_SECRET=None,
    )
    local = _files(local=True)

    def run(**options: Any) -> _Run:
        nonlocal index
        index += 1
        return _Run(modules, root / f"mongodb-{index}", **options)

    def once(argv: list[str], **options: Any) -> dict[str, Any]:
        call = options.pop("call", {})
        return run(**options).command(main, argv, **call)

    def resolved(context: _Run, argv: list[str], result: Any) -> dict[str, Any]:
        with _resolver(modules, _Resolver(context.log, context.root, result)):
            return context.command(main, argv)

    source = _source(modules)
    plan = modules.publication.DocumentPlan.build(source)

    cases["help"] = once(["--help"])
    cases["access help"] = once(["access", "--help"])
    cases["publish help"] = once(["publish", "--help"])
    cases["no command"] = once([])
    cases["an unknown command"] = once(["drop"])
    cases["an abbreviated option"] = once(["capabilities", "--wait", "5"])
    cases["access, an unknown action"] = once(["access", "open", "--ip", PUBLIC_IP])
    cases["access, no address"] = once(["access", "grant"])
    cases["access, minutes not a number"] = once(
        ["access", "grant", "--ip", PUBLIC_IP, "--minutes", "x"]
    )

    cases["check"] = once(["check"])
    cases["check, without the Atlas API"] = once(["check"], files=no_api)
    cases["check, local deployment"] = once(["check"], files=local)
    cases["check, settings missing"] = once(["check"], files={})
    cases["check, a reserved database"] = once(["check"], files=_files(MONGODB_DATABASE="admin"))
    cases["check, a host outside Atlas"] = once(
        ["check"], files=_files(MONGODB_HOST="mongodb.example.org")
    )
    cases["check, partial Atlas API settings"] = once(
        ["check"], files=_files(MONGODB_ATLAS_CLIENT_SECRET=None)
    )

    cases["connect"] = once(["connect"])
    cases["connect, local deployment"] = once(["connect"], files=local)
    cases["connect, authentication refused"] = once(
        ["connect"], answers=[(".command('ping')", [OperationFailure(SERVER_TEXT, 8000)])]
    )
    cases["connect, no server reachable"] = once(
        ["connect"],
        answers=[
            (".command('ping')", [_error("ServerSelectionTimeoutError", f"{HOST}: timed out")])
        ],
    )
    cases["connect, the driver refuses the settings"] = once(
        ["connect"], answers=[("MongoClient(", [_error("ConfigurationError", SERVER_TEXT)])]
    )
    cases["connect, roles refused"] = once(
        ["connect"], answers=[(".command('connectionStatus')", [_refused()])]
    )
    cases["connect, PyMongo imported on first use"] = once(["connect"], call={"lazy": True})
    cases["connect, PyMongo missing"] = once(["connect"], driver="missing", call={"lazy": True})
    cases["connect, settings missing"] = once(["connect"], files=_files(MONGODB_PASSWORD=None))

    cases["tier"] = once(["tier"])
    cases["tier, another cluster"] = once(
        ["tier"],
        atlas={
            "cluster": (
                200,
                _cluster(
                    connectionStrings={"standardSrv": "mongodb+srv://other.zz99yy.mongodb.net"}
                ),
            )
        },
    )
    cases["tier, local deployment"] = once(["tier"], files=local)
    cases["tier, without the Atlas API"] = once(["tier"], files=no_api)
    cases["tier, cluster not found"] = once(
        ["tier"],
        atlas={"cluster": (404, _json({"errorCode": "CLUSTER_NOT_FOUND", "detail": HOST}))},
    )
    cases["tier, token refused"] = once(
        ["tier"],
        atlas={"token": (401, _json({"errorCode": "INVALID_CREDENTIALS", "detail": TOKEN}))},
    )
    cases["tier, access list refused"] = once(
        ["tier"], atlas={"access-list": (403, _json({"errorCode": "USER_UNAUTHORIZED"}))}
    )
    cases["tier, unreachable through the default transport"] = once(["tier"], call={"urllib": True})

    cases["access grant"] = once(["access", "grant", "--ip", PUBLIC_IP, "--minutes", "30"])
    cases["access grant, IPv6 for the default minutes"] = once(
        ["access", "grant", "--ip", " 2001:4860:4860::8844 "]
    )
    cases["access revoke"] = once(["access", "revoke", "--ip", PUBLIC_IP])
    cases["access revoke, already gone"] = once(
        ["access", "revoke", "--ip", PUBLIC_IP], atlas={"revoke": (404, b"")}
    )
    for address in ("0.0.0.0", "10.0.0.1", "203.0.113.7", "1.2.3.0/24", "::1", "x"):
        cases[f"access grant, refused address {address}"] = once(
            ["access", "grant", "--ip", address]
        )
    for minutes in ("4", "361"):
        cases[f"access grant, {minutes} minutes"] = once(
            ["access", "grant", "--ip", PUBLIC_IP, "--minutes", minutes]
        )
    cases["access revoke, without the Atlas API"] = once(
        ["access", "revoke", "--ip", PUBLIC_IP], files=no_api
    )
    cases["access grant, the API refuses"] = once(
        ["access", "grant", "--ip", PUBLIC_IP],
        atlas={"grant": (409, _json({"errorCode": "DUPLICATE_ENTRY", "detail": PUBLIC_IP}))},
    )

    cases["capabilities, local deployment"] = once(
        ["capabilities", "--output", "out/capabilities.json"], files=local
    )
    cases["capabilities, with search"] = once(["capabilities", "--search", "--wait-seconds", "30"])
    cases["capabilities, without the Atlas API"] = once(["capabilities"], files=no_api)
    cases["capabilities, another tier"] = once(
        ["capabilities"], atlas={"cluster": (200, _cluster(instance_size="M10"))}
    )
    cases["capabilities, cluster paused"] = once(
        ["capabilities"], atlas={"cluster": (200, _cluster(paused=True))}
    )
    cases["capabilities, a probe refused"] = once(
        ["capabilities", "--wait-seconds", "2"],
        answers=[("dpl_probe_documents'].insert_one(", [_refused()])],
    )
    cases["capabilities, server information refused"] = once(
        ["capabilities"], answers=[(".command('buildInfo')", [_refused()])]
    )
    context = run()
    register({})
    try:
        cases["capabilities, provider not registered"] = context.command(main, ["capabilities"])
    finally:
        register(providers(modules.model))

    cases["inspect"] = once(["inspect", "--output", "out/inspect.json"])
    cases["inspect, listing refused"] = once(
        ["inspect"], answers=[(".list_collection_names(", [_refused()])]
    )
    cases["quota"] = once(["quota", "--output", "out/quota.json"])
    cases["quota, database roles only"] = once(
        ["quota"], answers=[(".command('connectionStatus')", [_refused()])]
    )
    cases["quota, local deployment"] = once(["quota"], files=local)
    cases["quota, statistics refused"] = once(
        ["quota"], answers=[(".command('dbStats')", [_refused()])]
    )
    context = run()
    register({})
    try:
        cases["quota, provider not registered"] = context.command(main, ["quota"])
    finally:
        register(providers(modules.model))

    context = run()
    cases["publish, preview"] = resolved(context, ["publish", *pins], (source, 4096))
    context = run()
    cases["publish, preview with the default cache"] = resolved(
        context, ["publish", *pins[:6]], (source, 4096)
    )
    context = run()
    cases["reconcile from r2, nothing accepted"] = resolved(
        context, ["reconcile", *pins, "--backend", "r2"], (source, 4096)
    )
    context = run()
    refused = modules.tables.PublicationError("Expected a complete SHA-256.")
    cases["publish, a refused pin"] = resolved(context, ["publish", *pins, "--apply"], refused)
    context = run()
    missing = modules.errors.ConfigurationError(
        "Archive settings are missing.", missing=("DPL_CURATED_BUCKET",)
    )
    cases["publish, archive settings missing"] = resolved(context, ["publish", *pins], missing)
    context = run()
    with _resolver(modules, None):
        cases["publish, no resolver installed"] = context.command(main, ["publish", *pins])
    context = run()
    duplicates = _source(modules, rows=(("AAA", 2020, 1.0, None), ("AAA", 2020, 2.0, None)))
    cases["publish, duplicate keys"] = resolved(context, ["publish", *pins], (duplicates, 4096))

    context = run()
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        apply = ["publish", *pins, "--apply", "--batch-size", "2", "--receipt", "out/receipt.json"]
        sequence = [
            context.command(main, apply),
            context.command(main, ["reconcile", *pins, "--output", "out/reconcile.json"]),
            context.command(main, ["inspect"]),
            context.command(main, apply[:-2]),
        ]
        published = context.server.databases[DATABASE][plan.collection]
        next(iter(published.values()))["value"] = 9.0
        sequence.append(context.command(main, ["reconcile", *pins]))
        cases["publish --apply, reconcile, inspect, publish again, drift"] = sequence
    context = run(files=no_api)
    cases["publish --apply, without the Atlas API"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run(atlas={"cluster": (200, _cluster(instance_size="M10"))})
    cases["publish --apply, another tier"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run(files=local)
    cases["publish --apply, local deployment"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run()
    context.server.stats[DATABASE] = {"dataSize": 480_000_000.0}
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        cases["publish --apply, quota stops non-essential, then essential"] = [
            context.command(main, ["publish", *pins, "--apply"]),
            context.command(main, ["publish", *pins, "--apply", "--essential"]),
        ]
    context = run()
    large = 64 * 1024 * 1024 + 1
    cases["publish --apply, a large table"] = resolved(
        context, ["publish", *pins, "--apply", "--essential"], (source, large)
    )
    bulk = _error(
        "BulkWriteError",
        SERVER_TEXT,
        details={"writeErrors": [{"index": 0, "code": 121, "errmsg": SERVER_TEXT}]},
    )
    context = run(answers=[(".bulk_write(", [bulk])])
    cases["publish --apply, a write refused"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run()
    context.server.databases[DATABASE][plan.collection] = {"x": {"_id": "x"}}
    cases["publish --apply, a collection without the validator"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run()
    cases["publish --apply, batch size 0"] = resolved(
        context, ["publish", *pins, "--apply", "--batch-size", "0"], (source, 4096)
    )
    context = run()
    register({})
    try:
        cases["publish --apply, provider not registered"] = resolved(
            context, ["publish", *pins, "--apply"], (source, 4096)
        )
    finally:
        register(providers(modules.model))

    context = run()
    cases["reconcile, nothing accepted"] = resolved(context, ["reconcile", *pins], (source, 4096))
    context = run()
    context.server.databases[DATABASE]["dpl_publications"] = {
        plan.ledger_id: {
            "_id": plan.ledger_id,
            "collection": plan.collection,
            "content_sha256": "f" * 64,
            "documents": 3,
            "accepted_at": "2026-12-06T00:00:00+00:00",
        }
    }
    cases["reconcile, different content"] = resolved(context, ["reconcile", *pins], (source, 4096))
    return cases


CLI_SCENARIOS: dict[str, Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]] = {
    "mongodb": mongodb_cli,
}


# Frozen from the lab: CLI_SCENARIOS at SOURCE_COMMIT.
CLI_FROZEN: dict[str, dict[str, Any]] = {
    "mongodb": {
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab mongodb [-h] "
                    "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} "
                    "..."
                ),
                "",
                "positional arguments:",
                "  {check,connect,tier,access,capabilities,inspect,quota,publish,reconcile}",
                "    check               Validate settings; no connection.",
                "    connect             Connect and report value-free facts.",
                "    tier                Read the cluster tier through the Atlas API.",
                "    access              Temporary network access for one address.",
                "    capabilities        Documented versus verified capabilities.",
                "    inspect             Collections, sizes, indexes and publications.",
                "    quota               Measure what a login can observe and assess it.",
                "    publish             Preview or publish one pinned Parquet table.",
                "    reconcile           Re-verify an accepted publication (read-only).",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "access help": {
            "argv": [
                "access",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab mongodb access [-h] --ip IP [--minutes MINUTES] "
                    "{grant,revoke}"
                ),
                "",
                "positional arguments:",
                "  {grant,revoke}",
                "",
                "options:",
                "  -h, --help         show this help message and exit",
                "  --ip IP            One public IP address (no CIDR).",
                "  --minutes MINUTES",
            ],
        },
        "publish help": {
            "argv": [
                "publish",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab mongodb publish [-h] --dataset DATASET --catalog "
                    "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--batch-size BATCH_SIZE] [--receipt "
                    "RECEIPT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --apply",
                "  --essential",
                "  --batch-size BATCH_SIZE",
                "  --receipt RECEIPT",
            ],
        },
        "no command": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab mongodb [-h] "
                    "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} "
                    "..."
                ),
                "data-platform-lab mongodb: error: the following arguments are required: command",
            ],
        },
        "an unknown command": {
            "argv": [
                "drop",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab mongodb [-h] "
                    "{check,connect,tier,access,capabilities,inspect,quota,publish,reconcile} "
                    "..."
                ),
                (
                    "data-platform-lab mongodb: error: argument command: invalid choice: "
                    "'drop' (choose from check, connect, tier, access, capabilities, inspect, "
                    "quota, publish, reconcile)"
                ),
            ],
        },
        "an abbreviated option": {
            "argv": [
                "capabilities",
                "--wait",
                "5",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': "
                    "'probe-1', 'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': "
                    "'probe-1'}, {'$set': {'value': 2.5}})"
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
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', "
                    "'n'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', "
                    "'n': 'one'})"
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
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', "
                    "'group': 0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': "
                    "'a11', 'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, "
                    "{'_id': 'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, "
                    "'value': 14}, {'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', "
                    "'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, "
                    "{'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, "
                    "'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                    "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, "
                    "{'_id': 'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, "
                    "'value': 24}, {'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', "
                    "'group': 2, 'value': 26}, {'_id': 'a27', 'group': 0, 'value': 27}, "
                    "{'_id': 'a28', 'group': 1, 'value': 28}, {'_id': 'a29', 'group': 2, "
                    "'value': 29}])"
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
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', "
                    "'step': 1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', "
                    "'step': 2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', "
                    "'step': 3}, session=client1.session2)"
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
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', "
                    "'body': 'alpha harbour gross domestic product'}, {'_id': 't1', 'body': "
                    "'bravo population census estimate'}, {'_id': 't2', 'body': 'charlie "
                    "harbour freight tonnage'}, {'_id': 't3', 'body': 'delta wage median "
                    "weekly pay'}, {'_id': 't4', 'body': 'echo gross value added industry'}, "
                    "{'_id': 't5', 'body': 'foxtrot harbour passenger arrivals'}, {'_id': "
                    "'t6', 'body': 'golf population ageing ratio'}, {'_id': 't7', 'body': "
                    "'hotel inflation consumer prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': "
                    "[[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': "
                    "[{'$sqrt': {'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                    "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "change-streams": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-index": {',
                '      "documented": "documented",',
                '      "probe": "skipped"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "document-store",',
                '      "detail": "insert, find, update and delete of one document",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "crud",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                (
                    '      "detail": "$jsonSchema with validationAction=error refused an '
                    'invalid document (121)",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "json-schema-validation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "$match, $group and $sort over 30 documents",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a two-document transaction committed; an aborted one '
                    'left nothing",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "multi-document",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "change-streams",',
                '      "detail": "an insert produced a change event with a resume token",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "change-stream",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "a text index matched 3 of 8 synthetic sentences",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "text-index",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                (
                    '      "detail": "exact cosine top-5 in an aggregation pipeline matches '
                    'Python to 1e-9",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation-cosine",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "mongodb-atlas",',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "tier": {',
                '    "backing_provider": "AWS",',
                '    "cluster": "example-cluster",',
                '    "evidence": "atlas-admin-api",',
                '    "free_tier": true,',
                '    "host_matches": true,',
                '    "instance_size": "M0",',
                '    "mongodb_version": "8.0.4",',
                '    "paused": false,',
                '    "provider": "TENANT",',
                '    "region": "EXAMPLE_REGION_1",',
                '    "state": "IDLE"',
                "  }",
                "}",
            ],
        },
        "access, an unknown action": {
            "argv": [
                "access",
                "open",
                "--ip",
                "8.8.4.4",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab mongodb access [-h] --ip IP [--minutes MINUTES] "
                    "{grant,revoke}"
                ),
                (
                    "data-platform-lab mongodb access: error: argument action: invalid choice: "
                    "'open' (choose from grant, revoke)"
                ),
            ],
        },
        "access, no address": {
            "argv": [
                "access",
                "grant",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab mongodb access [-h] --ip IP [--minutes MINUTES] "
                    "{grant,revoke}"
                ),
                (
                    "data-platform-lab mongodb access: error: the following arguments are "
                    "required: --ip"
                ),
            ],
        },
        "access, minutes not a number": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "8.8.4.4",
                "--minutes",
                "x",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab mongodb access [-h] --ip IP [--minutes MINUTES] "
                    "{grant,revoke}"
                ),
                (
                    "data-platform-lab mongodb access: error: argument --minutes: invalid int "
                    "value: 'x'"
                ),
            ],
        },
        "check": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "atlas_api": {',
                '    "client": "***",',
                '    "cluster": "example-cluster",',
                '    "project_id": "configured"',
                "  },",
                '  "cluster": "example-cluster",',
                '  "database": "example_db",',
                '  "deployment": "atlas",',
                '  "host": "atlas-srv",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb-atlas",',
                '  "sources": {',
                '    "MONGODB_CLUSTER": ".env.mongodb",',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_HOST": ".env.mongodb",',
                '    "MONGODB_USERNAME": ".env.mongodb"',
                "  },",
                '  "status": "valid",',
                '  "tls": true,',
                '  "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",',
                '  "user": "***"',
                "}",
            ],
        },
        "check, without the Atlas API": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "atlas_api": null,',
                '  "cluster": "example-cluster",',
                '  "database": "example_db",',
                '  "deployment": "atlas",',
                '  "host": "atlas-srv",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb-atlas",',
                '  "sources": {',
                '    "MONGODB_CLUSTER": ".env.mongodb",',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_HOST": ".env.mongodb",',
                '    "MONGODB_USERNAME": ".env.mongodb"',
                "  },",
                '  "status": "valid",',
                '  "tls": true,',
                '  "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",',
                '  "user": "***"',
                "}",
            ],
        },
        "check, local deployment": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "atlas_api": null,',
                '  "cluster": null,',
                '  "database": "example_db",',
                '  "deployment": "local",',
                '  "host": "local",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb",',
                '  "sources": {',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_URI": ".env.mongodb"',
                "  },",
                '  "status": "valid",',
                '  "tls": false,',
                '  "uri_source": "MONGODB_URI",',
                '  "user": null',
                "}",
            ],
        },
        "check, settings missing": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MongoDB settings are incomplete, invalid or conflicting.", '
                    '"invalid": [], "missing": ["MONGODB_HOST", "MONGODB_USERNAME", '
                    '"MONGODB_PASSWORD", "MONGODB_DATABASE"], "status": "failed"}'
                ),
            ],
        },
        "check, a reserved database": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MongoDB settings are incomplete, invalid or conflicting.", '
                    '"invalid": ["MONGODB_DATABASE"], "missing": [], "status": '
                    '"failed"}'
                ),
            ],
        },
        "check, a host outside Atlas": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MongoDB settings are incomplete, invalid or conflicting.", '
                    '"invalid": ["MONGODB_HOST"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "check, partial Atlas API settings": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Atlas Administration API settings are incomplete or '
                    'invalid.", "invalid": [], "missing": '
                    '["MONGODB_ATLAS_CLIENT_SECRET"], "status": "failed"}'
                ),
            ],
        },
        "connect": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1.admin.command('connectionStatus')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "cluster": "example-cluster",',
                '  "database": "example_db",',
                '  "deployment": "atlas",',
                '  "host": "atlas-srv",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb-atlas",',
                '  "roles": [',
                '    "readWriteAnyDatabase@admin"',
                "  ],",
                '  "round_trip_ms": 1.2,',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "sources": {',
                '    "MONGODB_CLUSTER": ".env.mongodb",',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_HOST": ".env.mongodb",',
                '    "MONGODB_USERNAME": ".env.mongodb"',
                "  },",
                '  "status": "connected",',
                '  "tls": true,',
                '  "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",',
                '  "user": "***"',
                "}",
            ],
        },
        "connect, local deployment": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb://localhost:27017/', connectTimeoutMS=10000, "
                    "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, maxPoolSize=10, "
                    "appname='data-platform-lab', retryWrites=True, retryReads=True, "
                    "w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1.admin.command('connectionStatus')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "cluster": null,',
                '  "database": "example_db",',
                '  "deployment": "local",',
                '  "host": "local",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb",',
                '  "roles": [',
                '    "readWriteAnyDatabase@admin"',
                "  ],",
                '  "round_trip_ms": 1.2,',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "sources": {',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_URI": ".env.mongodb"',
                "  },",
                '  "status": "connected",',
                '  "tls": false,',
                '  "uri_source": "MONGODB_URI",',
                '  "user": null',
                "}",
            ],
        },
        "connect, authentication refused": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 8000, "error": "ping failed: authentication failed (check '
                    'the user name and password) (MongoDB code 8000).", "status": '
                    '"failed"}'
                ),
            ],
        },
        "connect, no server reachable": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "ping failed: no server reachable (check the '
                    'network access list and host).", "status": "failed"}'
                ),
            ],
        },
        "connect, the driver refuses the settings": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "connect failed: the connection settings '
                    'were rejected by the driver.", "status": "failed"}'
                ),
            ],
        },
        "connect, roles refused": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1.admin.command('connectionStatus')",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 13, "error": "connection status failed: not authorised for '
                    'this operation (MongoDB code 13).", "status": "failed"}'
                ),
            ],
        },
        "connect, PyMongo imported on first use": {
            "argv": [
                "connect",
            ],
            "calls": [
                "import_module('pymongo')",
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('ping')",
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1.admin.command('connectionStatus')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "cluster": "example-cluster",',
                '  "database": "example_db",',
                '  "deployment": "atlas",',
                '  "host": "atlas-srv",',
                '  "legacy_settings": [],',
                '  "provider": "mongodb-atlas",',
                '  "roles": [',
                '    "readWriteAnyDatabase@admin"',
                "  ],",
                '  "round_trip_ms": 1.2,',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "sources": {',
                '    "MONGODB_CLUSTER": ".env.mongodb",',
                '    "MONGODB_DATABASE": ".env.mongodb",',
                '    "MONGODB_HOST": ".env.mongodb",',
                '    "MONGODB_USERNAME": ".env.mongodb"',
                "  },",
                '  "status": "connected",',
                '  "tls": true,',
                '  "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",',
                '  "user": "***"',
                "}",
            ],
        },
        "connect, PyMongo missing": {
            "argv": [
                "connect",
            ],
            "calls": [
                "import_module('pymongo')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "connect failed: PyMongo is not installed '
                    '(poetry install --extras mongodb).", "status": "failed"}'
                ),
            ],
        },
        "connect, settings missing": {
            "argv": [
                "connect",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MongoDB settings are incomplete, invalid or conflicting.", '
                    '"invalid": [], "missing": ["MONGODB_PASSWORD"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "tier": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList?itemsPerPage=500', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "backing_provider": "AWS",',
                '  "cluster": "example-cluster",',
                '  "free_tier": true,',
                '  "host_matches": true,',
                '  "instance_size": "M0",',
                '  "mongodb_version": "8.0.4",',
                '  "network_access": {',
                '    "entries": 3,',
                '    "open_to_world": 1,',
                '    "permanent_entries": 2,',
                '    "temporary_entries": 1',
                "  },",
                '  "paused": false,',
                '  "provider": "TENANT",',
                '  "region": "EXAMPLE_REGION_1",',
                '  "state": "IDLE",',
                '  "status": "read"',
                "}",
            ],
        },
        "tier, another cluster": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList?itemsPerPage=500', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "backing_provider": "AWS",',
                '  "cluster": "example-cluster",',
                '  "free_tier": true,',
                '  "host_matches": false,',
                '  "instance_size": "M0",',
                '  "mongodb_version": "8.0.4",',
                '  "network_access": {',
                '    "entries": 3,',
                '    "open_to_world": 1,',
                '    "permanent_entries": 2,',
                '    "temporary_entries": 1',
                "  },",
                '  "paused": false,',
                '  "provider": "TENANT",',
                '  "region": "EXAMPLE_REGION_1",',
                '  "state": "IDLE",',
                '  "status": "read"',
                "}",
            ],
        },
        "tier, local deployment": {
            "argv": [
                "tier",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The configured deployment is local; there is no Atlas '
                    'tier.", "status": "failed"}'
                ),
            ],
        },
        "tier, without the Atlas API": {
            "argv": [
                "tier",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The Atlas Administration API is not configured: set '
                    "MONGODB_ATLAS_PROJECT_ID, MONGODB_ATLAS_CLIENT_ID and "
                    'MONGODB_ATLAS_CLIENT_SECRET.", "status": "failed"}'
                ),
            ],
        },
        "tier, cluster not found": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "Atlas API read cluster failed (HTTP 404, '
                    'CLUSTER_NOT_FOUND).", "http_status": 404, "status": "failed"}'
                ),
            ],
        },
        "tier, token refused": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "Atlas API token failed (HTTP 401, INVALID_CREDENTIALS).", '
                    '"http_status": 401, "status": "failed"}'
                ),
            ],
        },
        "tier, access list refused": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList?itemsPerPage=500', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "Atlas API read access list failed (HTTP 403, '
                    'USER_UNAUTHORIZED).", "http_status": 403, "status": "failed"}'
                ),
            ],
        },
        "tier, unreachable through the default transport": {
            "argv": [
                "tier",
            ],
            "calls": [
                (
                    "urlopen('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "timeout=20.0)"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "Atlas API token failed (no response).", "http_status": '
                    'null, "status": "failed"}'
                ),
            ],
        },
        "access grant": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "8.8.4.4",
                "--minutes",
                "30",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('POST', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
                    '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", '
                    '"comment": "data-platform-lab CI runner (temporary)", '
                    '"deleteAfterDate": "2026-12-07T12:30:00Z"}]\', 20.0)'
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "address": "***",',
                '  "expires_at": "2026-12-07T12:30:00Z",',
                '  "status": "granted"',
                "}",
            ],
        },
        "access grant, IPv6 for the default minutes": {
            "argv": [
                "access",
                "grant",
                "--ip",
                " 2001:4860:4860::8844 ",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('POST', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
                    "'application/vnd.atlas.2025-03-12+json'}, b'[{\"ipAddress\": "
                    '"2001:4860:4860::8844", "comment": "data-platform-lab CI runner '
                    '(temporary)", "deleteAfterDate": "2026-12-07T13:00:00Z"}]\', 20.0)'
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "address": "***",',
                '  "expires_at": "2026-12-07T13:00:00Z",',
                '  "status": "granted"',
                "}",
            ],
        },
        "access revoke": {
            "argv": [
                "access",
                "revoke",
                "--ip",
                "8.8.4.4",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('DELETE', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList/8.8.4.4', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "address": "***",',
                '  "status": "revoked"',
                "}",
            ],
        },
        "access revoke, already gone": {
            "argv": [
                "access",
                "revoke",
                "--ip",
                "8.8.4.4",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('DELETE', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList/8.8.4.4', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json'}, None, 20.0)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "address": "***",',
                '  "status": "absent"',
                "}",
            ],
        },
        "access grant, refused address 0.0.0.0": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "0.0.0.0",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a public address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, refused address 10.0.0.1": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "10.0.0.1",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a public address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, refused address 203.0.113.7": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "203.0.113.7",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a public address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, refused address 1.2.3.0/24": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "1.2.3.0/24",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a single IP address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, refused address ::1": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "::1",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a public address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, refused address x": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "x",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The runner address must be a single IP address.", '
                    '"invalid": ["--ip"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, 4 minutes": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "8.8.4.4",
                "--minutes",
                "4",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--minutes must be from 5 to 360.", "invalid": '
                    '["--minutes"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access grant, 361 minutes": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "8.8.4.4",
                "--minutes",
                "361",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--minutes must be from 5 to 360.", "invalid": '
                    '["--minutes"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "access revoke, without the Atlas API": {
            "argv": [
                "access",
                "revoke",
                "--ip",
                "8.8.4.4",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The Atlas Administration API is not configured: set '
                    "MONGODB_ATLAS_PROJECT_ID, MONGODB_ATLAS_CLIENT_ID and "
                    'MONGODB_ATLAS_CLIENT_SECRET.", "status": "failed"}'
                ),
            ],
        },
        "access grant, the API refuses": {
            "argv": [
                "access",
                "grant",
                "--ip",
                "8.8.4.4",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('POST', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/ac"
                    "cessList', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2025-03-12+json', 'Content-Type': "
                    '\'application/vnd.atlas.2025-03-12+json\'}, b\'[{"ipAddress": "8.8.4.4", '
                    '"comment": "data-platform-lab CI runner (temporary)", '
                    '"deleteAfterDate": "2026-12-07T13:00:00Z"}]\', 20.0)'
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "Atlas API add access entry failed (HTTP 409, '
                    'DUPLICATE_ENTRY).", "http_status": 409, "status": "failed"}'
                ),
            ],
        },
        "capabilities, local deployment": {
            "argv": [
                "capabilities",
                "--output",
                "out/capabilities.json",
            ],
            "calls": [
                (
                    "MongoClient('mongodb://localhost:27017/', connectTimeoutMS=10000, "
                    "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, maxPoolSize=10, "
                    "appname='data-platform-lab', retryWrites=True, retryReads=True, "
                    "w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': "
                    "'probe-1', 'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': "
                    "'probe-1'}, {'$set': {'value': 2.5}})"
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
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', "
                    "'n'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', "
                    "'n': 'one'})"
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
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', "
                    "'group': 0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': "
                    "'a11', 'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, "
                    "{'_id': 'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, "
                    "'value': 14}, {'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', "
                    "'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, "
                    "{'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, "
                    "'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                    "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, "
                    "{'_id': 'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, "
                    "'value': 24}, {'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', "
                    "'group': 2, 'value': 26}, {'_id': 'a27', 'group': 0, 'value': 27}, "
                    "{'_id': 'a28', 'group': 1, 'value': 28}, {'_id': 'a29', 'group': 2, "
                    "'value': 29}])"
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
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', "
                    "'step': 1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', "
                    "'step': 2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', "
                    "'step': 3}, session=client1.session2)"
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
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', "
                    "'body': 'alpha harbour gross domestic product'}, {'_id': 't1', 'body': "
                    "'bravo population census estimate'}, {'_id': 't2', 'body': 'charlie "
                    "harbour freight tonnage'}, {'_id': 't3', 'body': 'delta wage median "
                    "weekly pay'}, {'_id': 't4', 'body': 'echo gross value added industry'}, "
                    "{'_id': 't5', 'body': 'foxtrot harbour passenger arrivals'}, {'_id': "
                    "'t6', 'body': 'golf population ageing ratio'}, {'_id': 't7', 'body': "
                    "'hotel inflation consumer prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': "
                    "[[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': "
                    "[{'$sqrt': {'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                    "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "change-streams": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    },",
                '    "json-documents": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    },",
                '    "transactions": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "unknown",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "document-store",',
                '      "detail": "insert, find, update and delete of one document",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "crud",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                (
                    '      "detail": "$jsonSchema with validationAction=error refused an '
                    'invalid document (121)",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "json-schema-validation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "$match, $group and $sort over 30 documents",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a two-document transaction committed; an aborted one '
                    'left nothing",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "multi-document",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "change-streams",',
                '      "detail": "an insert produced a change event with a resume token",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "change-stream",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "a text index matched 3 of 8 synthetic sentences",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "text-index",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                (
                    '      "detail": "exact cosine top-5 in an aggregation pipeline matches '
                    'Python to 1e-9",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation-cosine",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "mongodb",',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "tier": {',
                '    "deployment": "local",',
                '    "evidence": "loopback host"',
                "  }",
                "}",
            ],
            "files": {
                "out/capabilities.json": [
                    "{",
                    '  "capabilities": {',
                    '    "change-streams": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    },",
                    '    "document-store": {',
                    '      "documented": "documented",',
                    '      "probe": "verified"',
                    "    },",
                    '    "full-text-search": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    },",
                    '    "json-documents": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    },",
                    '    "transactions": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    },",
                    '    "vector-similarity": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    },",
                    '    "vector-storage": {',
                    '      "documented": "unknown",',
                    '      "probe": "verified"',
                    "    }",
                    "  },",
                    '  "probes": [',
                    "    {",
                    '      "capability": "document-store",',
                    '      "detail": "insert, find, update and delete of one document",',
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "crud",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "document-store",',
                    (
                        '      "detail": "$jsonSchema with validationAction=error refused '
                        'an invalid document (121)",'
                    ),
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "json-schema-validation",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "json-documents",',
                    '      "detail": "$match, $group and $sort over 30 documents",',
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "aggregation",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "transactions",',
                    (
                        '      "detail": "a two-document transaction committed; an aborted '
                        'one left nothing",'
                    ),
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "multi-document",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "change-streams",',
                    '      "detail": "an insert produced a change event with a resume token",',
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "change-stream",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "full-text-search",',
                    '      "detail": "a text index matched 3 of 8 synthetic sentences",',
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "text-index",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "vector-storage",',
                    ('      "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",'),
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "double-arrays",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "vector-similarity",',
                    (
                        '      "detail": "exact cosine top-5 in an aggregation pipeline '
                        'matches Python to 1e-9",'
                    ),
                    '      "elapsed_ms": 1.2,',
                    '      "error_code": null,',
                    '      "probe": "aggregation-cosine",',
                    '      "status": "verified"',
                    "    }",
                    "  ],",
                    '  "provider": "mongodb",',
                    '  "server": {',
                    '    "logical_session_timeout_minutes": 30,',
                    '    "max_wire_version": 25,',
                    '    "replica_set": true,',
                    '    "version": "8.0.4"',
                    "  },",
                    '  "tier": {',
                    '    "deployment": "local",',
                    '    "evidence": "loopback host"',
                    "  }",
                    "}",
                ],
            },
        },
        "capabilities, with search": {
            "argv": [
                "capabilities",
                "--search",
                "--wait-seconds",
                "30",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': "
                    "'probe-1', 'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': "
                    "'probe-1'}, {'$set': {'value': 2.5}})"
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
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', "
                    "'n'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', "
                    "'n': 'one'})"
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
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', "
                    "'group': 0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': "
                    "'a11', 'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, "
                    "{'_id': 'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, "
                    "'value': 14}, {'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', "
                    "'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, "
                    "{'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, "
                    "'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                    "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, "
                    "{'_id': 'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, "
                    "'value': 24}, {'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', "
                    "'group': 2, 'value': 26}, {'_id': 'a27', 'group': 0, 'value': 27}, "
                    "{'_id': 'a28', 'group': 1, 'value': 28}, {'_id': 'a29', 'group': 2, "
                    "'value': 29}])"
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
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', "
                    "'step': 1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', "
                    "'step': 2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', "
                    "'step': 3}, session=client1.session2)"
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
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', "
                    "'body': 'alpha harbour gross domestic product'}, {'_id': 't1', 'body': "
                    "'bravo population census estimate'}, {'_id': 't2', 'body': 'charlie "
                    "harbour freight tonnage'}, {'_id': 't3', 'body': 'delta wage median "
                    "weekly pay'}, {'_id': 't4', 'body': 'echo gross value added industry'}, "
                    "{'_id': 't5', 'body': 'foxtrot harbour passenger arrivals'}, {'_id': "
                    "'t6', 'body': 'golf population ageing ratio'}, {'_id': 't7', 'body': "
                    "'hotel inflation consumer prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': "
                    "[[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': "
                    "[{'$sqrt': {'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                    "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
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
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['dpl_probe_validated'].list_search_indexes()",
                "client1['example_db']['dpl_probe_documents'].list_search_indexes()",
                "client1['example_db']['dpl_probe_events'].list_search_indexes()",
                "client1['example_db']['dpl_probe_texts'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].list_search_indexes()",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].create_search_index({'name': "
                    "'dpl_probe_vector', 'type': 'vectorSearch', 'definition': {'fields': "
                    "[{'type': 'vector', 'path': 'embedding', 'numDimensions': 8, "
                    "'similarity': 'cosine'}]}})"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_"
                    "vector')"
                ),
                "time.sleep(5)",
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_"
                    "vector')"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$vectorSearch': "
                    "{'index': 'dpl_probe_vector', 'path': 'embedding', 'queryVector': "
                    "[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], 'numCandidates': 32, 'limit': "
                    "5}}, {'$project': {'_id': 1}}])"
                ),
                (
                    "client1['example_db']['dpl_probe_vectors'].list_search_indexes('dpl_probe_"
                    "vector')"
                ),
                "client1['example_db']['dpl_probe_vectors'].drop_search_index('dpl_probe_vector')",
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "change-streams": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-index": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "document-store",',
                '      "detail": "insert, find, update and delete of one document",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "crud",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                (
                    '      "detail": "$jsonSchema with validationAction=error refused an '
                    'invalid document (121)",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "json-schema-validation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "$match, $group and $sort over 30 documents",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a two-document transaction committed; an aborted one '
                    'left nothing",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "multi-document",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "change-streams",',
                '      "detail": "an insert produced a change event with a resume token",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "change-stream",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "a text index matched 3 of 8 synthetic sentences",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "text-index",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                (
                    '      "detail": "exact cosine top-5 in an aggregation pipeline matches '
                    'Python to 1e-9",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation-cosine",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                (
                    '      "detail": "an Atlas Search index served $search; the index was '
                    'then dropped",'
                ),
                '      "elapsed_ms": 5001.2,',
                '      "error_code": null,',
                '      "probe": "atlas-search",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-index",',
                (
                    '      "detail": "$vectorSearch served by a vector index; top-1 exact, '
                    '5/5 overlap with exact search; the index was then dropped",'
                ),
                '      "elapsed_ms": 5001.2,',
                '      "error_code": null,',
                '      "probe": "atlas-vector-search",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "mongodb-atlas",',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "tier": {',
                '    "backing_provider": "AWS",',
                '    "cluster": "example-cluster",',
                '    "evidence": "atlas-admin-api",',
                '    "free_tier": true,',
                '    "host_matches": true,',
                '    "instance_size": "M0",',
                '    "mongodb_version": "8.0.4",',
                '    "paused": false,',
                '    "provider": "TENANT",',
                '    "region": "EXAMPLE_REGION_1",',
                '    "state": "IDLE"',
                "  }",
                "}",
            ],
        },
        "capabilities, without the Atlas API": {
            "argv": [
                "capabilities",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Hosted writes need the cluster tier verified through the '
                    "Atlas Administration API (MONGODB_ATLAS_PROJECT_ID, "
                    'MONGODB_ATLAS_CLIENT_ID, MONGODB_ATLAS_CLIENT_SECRET).", "status": '
                    '"failed"}'
                ),
            ],
        },
        "capabilities, another tier": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The cluster tier is M10, not M0; hosted writes are '
                    'refused.", "status": "failed"}'
                ),
            ],
        },
        "capabilities, cluster paused": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The cluster is paused.", "status": "failed"}',
            ],
        },
        "capabilities, a probe refused": {
            "argv": [
                "capabilities",
                "--wait-seconds",
                "2",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': "
                    "'probe-1', 'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                (
                    "client1['example_db'].create_collection('dpl_probe_validated', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', "
                    "'n'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', "
                    "'n': 'one'})"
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
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', "
                    "'group': 0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': "
                    "'a11', 'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, "
                    "{'_id': 'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, "
                    "'value': 14}, {'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', "
                    "'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, "
                    "{'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, "
                    "'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                    "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, "
                    "{'_id': 'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, "
                    "'value': 24}, {'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', "
                    "'group': 2, 'value': 26}, {'_id': 'a27', 'group': 0, 'value': 27}, "
                    "{'_id': 'a28', 'group': 1, 'value': 28}, {'_id': 'a29', 'group': 2, "
                    "'value': 29}])"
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
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', "
                    "'step': 1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', "
                    "'step': 2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', "
                    "'step': 3}, session=client1.session2)"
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
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', "
                    "'body': 'alpha harbour gross domestic product'}, {'_id': 't1', 'body': "
                    "'bravo population census estimate'}, {'_id': 't2', 'body': 'charlie "
                    "harbour freight tonnage'}, {'_id': 't3', 'body': 'delta wage median "
                    "weekly pay'}, {'_id': 't4', 'body': 'echo gross value added industry'}, "
                    "{'_id': 't5', 'body': 'foxtrot harbour passenger arrivals'}, {'_id': "
                    "'t6', 'body': 'golf population ageing ratio'}, {'_id': 't7', 'body': "
                    "'hotel inflation consumer prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': "
                    "[[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': "
                    "[{'$sqrt': {'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                    "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "change-streams": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "verified",',
                '      "probe": "failed"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-index": {',
                '      "documented": "documented",',
                '      "probe": "skipped"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "document-store",',
                '      "detail": "not authorised for this operation",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": 13,',
                '      "probe": "crud",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                (
                    '      "detail": "$jsonSchema with validationAction=error refused an '
                    'invalid document (121)",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "json-schema-validation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "$match, $group and $sort over 30 documents",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a two-document transaction committed; an aborted one '
                    'left nothing",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "multi-document",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "change-streams",',
                '      "detail": "an insert produced a change event with a resume token",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "change-stream",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "a text index matched 3 of 8 synthetic sentences",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "text-index",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "32 synthetic 8-dimensional vectors round-tripped exactly",',
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                (
                    '      "detail": "exact cosine top-5 in an aggregation pipeline matches '
                    'Python to 1e-9",'
                ),
                '      "elapsed_ms": 1.2,',
                '      "error_code": null,',
                '      "probe": "aggregation-cosine",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "mongodb-atlas",',
                '  "server": {',
                '    "logical_session_timeout_minutes": 30,',
                '    "max_wire_version": 25,',
                '    "replica_set": true,',
                '    "version": "8.0.4"',
                "  },",
                '  "tier": {',
                '    "backing_provider": "AWS",',
                '    "cluster": "example-cluster",',
                '    "evidence": "atlas-admin-api",',
                '    "free_tier": true,',
                '    "host_matches": true,',
                '    "instance_size": "M0",',
                '    "mongodb_version": "8.0.4",',
                '    "paused": false,',
                '    "provider": "TENANT",',
                '    "region": "EXAMPLE_REGION_1",',
                '    "state": "IDLE"',
                "  }",
                "}",
            ],
        },
        "capabilities, server information refused": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 13, "error": "server info failed: not authorised for this '
                    'operation (MongoDB code 13).", "status": "failed"}'
                ),
            ],
        },
        "capabilities, provider not registered": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('buildInfo')",
                "client1.admin.command('hello')",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].create_collection('dpl_probe_documents')",
                (
                    "client1['example_db']['dpl_probe_documents'].insert_one({'_id': "
                    "'probe-1', 'kind': 'gdp', 'value': 1.5, 'tags': ['a']})"
                ),
                "client1['example_db']['dpl_probe_documents'].find_one({'_id': 'probe-1'})",
                (
                    "client1['example_db']['dpl_probe_documents'].update_one({'_id': "
                    "'probe-1'}, {'$set': {'value': 2.5}})"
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
                    "validator={'$jsonSchema': {'bsonType': 'object', 'required': ['_id', "
                    "'n'], 'additionalProperties': False, 'properties': {'_id': {'bsonType': "
                    "'string'}, 'n': {'bsonType': 'int'}}}}, validationLevel='strict', "
                    "validationAction='error')"
                ),
                "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'ok', 'n': 1})",
                (
                    "client1['example_db']['dpl_probe_validated'].insert_one({'_id': 'bad', "
                    "'n': 'one'})"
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
                    "'value': 7}, {'_id': 'a8', 'group': 2, 'value': 8}, {'_id': 'a9', "
                    "'group': 0, 'value': 9}, {'_id': 'a10', 'group': 1, 'value': 10}, {'_id': "
                    "'a11', 'group': 2, 'value': 11}, {'_id': 'a12', 'group': 0, 'value': 12}, "
                    "{'_id': 'a13', 'group': 1, 'value': 13}, {'_id': 'a14', 'group': 2, "
                    "'value': 14}, {'_id': 'a15', 'group': 0, 'value': 15}, {'_id': 'a16', "
                    "'group': 1, 'value': 16}, {'_id': 'a17', 'group': 2, 'value': 17}, "
                    "{'_id': 'a18', 'group': 0, 'value': 18}, {'_id': 'a19', 'group': 1, "
                    "'value': 19}, {'_id': 'a20', 'group': 2, 'value': 20}, {'_id': 'a21', "
                    "'group': 0, 'value': 21}, {'_id': 'a22', 'group': 1, 'value': 22}, "
                    "{'_id': 'a23', 'group': 2, 'value': 23}, {'_id': 'a24', 'group': 0, "
                    "'value': 24}, {'_id': 'a25', 'group': 1, 'value': 25}, {'_id': 'a26', "
                    "'group': 2, 'value': 26}, {'_id': 'a27', 'group': 0, 'value': 27}, "
                    "{'_id': 'a28', 'group': 1, 'value': 28}, {'_id': 'a29', 'group': 2, "
                    "'value': 29}])"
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
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't1', "
                    "'step': 1}, session=client1.session1)"
                ),
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't2', "
                    "'step': 2}, session=client1.session1)"
                ),
                "client1.session1.__exit__(None)",
                "client1.start_session()",
                "client1.session2.__enter__()",
                "client1.session2.start_transaction()",
                (
                    "client1['example_db']['dpl_probe_events'].insert_one({'_id': 't3', "
                    "'step': 3}, session=client1.session2)"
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
                    "client1['example_db']['dpl_probe_texts'].insert_many([{'_id': 't0', "
                    "'body': 'alpha harbour gross domestic product'}, {'_id': 't1', 'body': "
                    "'bravo population census estimate'}, {'_id': 't2', 'body': 'charlie "
                    "harbour freight tonnage'}, {'_id': 't3', 'body': 'delta wage median "
                    "weekly pay'}, {'_id': 't4', 'body': 'echo gross value added industry'}, "
                    "{'_id': 't5', 'body': 'foxtrot harbour passenger arrivals'}, {'_id': "
                    "'t6', 'body': 'golf population ageing ratio'}, {'_id': 't7', 'body': "
                    "'hotel inflation consumer prices'}])"
                ),
                (
                    "client1['example_db']['dpl_probe_texts'].create_index([('body', 'text')], "
                    "name='body_text')"
                ),
                "client1['example_db']['dpl_probe_texts'].find({'$text': {'$search': 'harbour'}})",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1['example_db'].create_collection('dpl_probe_vectors')",
                (
                    "client1['example_db']['dpl_probe_vectors'].insert_many(<4354 characters, "
                    "sha256 4d3f9c77fc94fe7e7dda17cb4d1c1a43172a15298245d60f5311299a6d4f6d31, "
                    "from \"[{'_id': 0, 'embedding': [0.58984375, -0.7626953125, -0.1074\">)"
                ),
                "client1['example_db']['dpl_probe_vectors'].find({})",
                "client1['example_db']['dpl_probe_vectors'].count_documents({})",
                (
                    "client1['example_db']['dpl_probe_vectors'].aggregate([{'$project': "
                    "{'score': {'$divide': [{'$reduce': {'input': {'$range': [0, 8]}, "
                    "'initialValue': 0.0, 'in': {'$add': ['$$value', {'$multiply': "
                    "[{'$arrayElemAt': ['$embedding', '$$this']}, {'$arrayElemAt': "
                    "[[0.58984375, -0.7626953125, -0.107421875, -0.95703125, -0.966796875, "
                    "0.0361328125, 0.1298828125, 0.63671875], '$$this']}]}]}}}, {'$multiply': "
                    "[{'$sqrt': {'$reduce': {'input': {'$range': [0, 8]}, 'initialValue': 0.0, "
                    "'in': {'$add': ['$$value', {'$multiply': [{'$arrayElemAt': ['$embedding', "
                    "'$$this']}, {'$arrayElemAt': ['$embedding', '$$this']}]}]}}}}, "
                    "1.7931397466628227]}]}}}, {'$sort': {'score': -1, '_id': 1}}, {'$limit': "
                    "5}])"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].drop_collection('dpl_probe_documents')",
                "client1['example_db'].drop_collection('dpl_probe_validated')",
                "client1['example_db'].drop_collection('dpl_probe_events')",
                "client1['example_db'].drop_collection('dpl_probe_texts')",
                "client1['example_db'].drop_collection('dpl_probe_vectors')",
                "client1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'mongodb-atlas'; known: .\"",
            "stdout": [],
        },
        "inspect": {
            "argv": [
                "inspect",
                "--output",
                "out/inspect.json",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1['example_db'].list_collection_names()",
                "client1['example_db'].command('collStats', 'example_things')",
                "client1['example_db']['example_things'].index_information()",
                "client1['example_db'].list_collections(filter={'name': 'example_things'})",
                "client1['example_db'].list_collection_names()",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "collections": [',
                "    {",
                '      "collection": "example_things",',
                '      "documents": 1,',
                '      "index_bytes": 4096.0,',
                '      "indexes": [',
                '        "_id_"',
                "      ],",
                '      "size_bytes": 100.0,',
                '      "storage_bytes": 4096.0,',
                '      "validated": false',
                "    }",
                "  ],",
                '  "database": "example_db",',
                '  "publications": [],',
                '  "status": "inspected"',
                "}",
            ],
            "files": {
                "out/inspect.json": [
                    "{",
                    '  "collections": [',
                    "    {",
                    '      "collection": "example_things",',
                    '      "documents": 1,',
                    '      "index_bytes": 4096.0,',
                    '      "indexes": [',
                    '        "_id_"',
                    "      ],",
                    '      "size_bytes": 100.0,',
                    '      "storage_bytes": 4096.0,',
                    '      "validated": false',
                    "    }",
                    "  ],",
                    '  "database": "example_db",',
                    '  "publications": [],',
                    '  "status": "inspected"',
                    "}",
                ],
            },
        },
        "inspect, listing refused": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1['example_db'].list_collection_names()",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 13, "error": "list collections failed: not authorised for '
                    'this operation (MongoDB code 13).", "status": "failed"}'
                ),
            ],
        },
        "quota": {
            "argv": [
                "quota",
                "--output",
                "out/quota.json",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 500000000.0,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "dbStats dataSize + indexSize over 1 listable database(s)",',
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 8e-06,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": 4196',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 500,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed to database users on the Free tier",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "connections",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 100,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed to database users on the Free tier",',
                '      "metric": "operations-per-second",',
                '      "period": "second",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "Atlas UI only (rolling 7 days)",',
                '      "metric": "data-transfer-in",',
                '      "period": "rolling-7-days",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "Atlas UI only (rolling 7 days)",',
                '      "metric": "data-transfer-out",',
                '      "period": "rolling-7-days",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "measured",',
                '      "confirms_capacity": true,',
                '      "limit": 100,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "1 listable database(s)",',
                '      "metric": "databases",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.01,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "databases",',
                '      "used": 1',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "measured",',
                '      "confirms_capacity": true,',
                '      "limit": 500,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "dbStats collections over 1 listable database(s)",',
                '      "metric": "collections",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.002,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "collections",',
                '      "used": 1',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "measured",',
                '      "confirms_capacity": true,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "$listSearchIndexes over 1 listable database(s)",',
                '      "metric": "search-indexes",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.0,',
                ('      "source": "https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'),
                '      "unit": "indexes",',
                '      "used": 0',
                "    }",
                "  ],",
                '  "provider": "mongodb-atlas"',
                "}",
            ],
            "files": {
                "out/quota.json": [
                    "{",
                    '  "assessments": [',
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "estimated",',
                    '      "confirms_capacity": false,',
                    '      "limit": 500000000.0,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    ('      "method": "dbStats dataSize + indexSize over 1 listable database(s)",'),
                    '      "metric": "storage",',
                    '      "period": "instant",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": 8e-06,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "bytes",',
                    '      "used": 4196',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 500,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "not exposed to database users on the Free tier",',
                    '      "metric": "connections",',
                    '      "period": "instant",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": null,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "connections",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 100,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "not exposed to database users on the Free tier",',
                    '      "metric": "operations-per-second",',
                    '      "period": "second",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": null,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "operations",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 10000000000,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "Atlas UI only (rolling 7 days)",',
                    '      "metric": "data-transfer-in",',
                    '      "period": "rolling-7-days",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": null,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "bytes",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 10000000000,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "Atlas UI only (rolling 7 days)",',
                    '      "metric": "data-transfer-out",',
                    '      "period": "rolling-7-days",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": null,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "bytes",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "measured",',
                    '      "confirms_capacity": true,',
                    '      "limit": 100,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "1 listable database(s)",',
                    '      "metric": "databases",',
                    '      "period": "instant",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": 0.01,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "databases",',
                    '      "used": 1',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "measured",',
                    '      "confirms_capacity": true,',
                    '      "limit": 500,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "dbStats collections over 1 listable database(s)",',
                    '      "metric": "collections",',
                    '      "period": "instant",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": 0.002,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '      "unit": "collections",',
                    '      "used": 1',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "measured",',
                    '      "confirms_capacity": true,',
                    '      "limit": 3,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "$listSearchIndexes over 1 listable database(s)",',
                    '      "metric": "search-indexes",',
                    '      "period": "instant",',
                    '      "provider": "mongodb-atlas",',
                    '      "ratio": 0.0,',
                    (
                        '      "source": '
                        '"https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'
                    ),
                    '      "unit": "indexes",',
                    '      "used": 0',
                    "    }",
                    "  ],",
                    '  "provider": "mongodb-atlas"',
                    "}",
                ],
            },
        },
        "quota, database roles only": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 500000000.0,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "dbStats dataSize + indexSize over 1 listable database(s)",',
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 8e-06,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": 4196',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 500,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed to database users on the Free tier",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "connections",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 100,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed to database users on the Free tier",',
                '      "metric": "operations-per-second",',
                '      "period": "second",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "Atlas UI only (rolling 7 days)",',
                '      "metric": "data-transfer-in",',
                '      "period": "rolling-7-days",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "Atlas UI only (rolling 7 days)",',
                '      "metric": "data-transfer-out",',
                '      "period": "rolling-7-days",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": null,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 100,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "1 listable database(s)",',
                '      "metric": "databases",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.01,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "databases",',
                '      "used": 1',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 500,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "dbStats collections over 1 listable database(s)",',
                '      "metric": "collections",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.002,',
                (
                    '      "source": '
                    '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",'
                ),
                '      "unit": "collections",',
                '      "used": 1',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "$listSearchIndexes over 1 listable database(s)",',
                '      "metric": "search-indexes",',
                '      "period": "instant",',
                '      "provider": "mongodb-atlas",',
                '      "ratio": 0.0,',
                ('      "source": "https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'),
                '      "unit": "indexes",',
                '      "used": 0',
                "    }",
                "  ],",
                '  "provider": "mongodb-atlas"',
                "}",
            ],
        },
        "quota, local deployment": {
            "argv": [
                "quota",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [],',
                '  "note": "local deployment",',
                '  "provider": "mongodb"',
                "}",
            ],
        },
        "quota, statistics refused": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 13, "error": "database stats failed: not authorised for '
                    'this operation (MongoDB code 13).", "status": "failed"}'
                ),
            ],
        },
        "quota, provider not registered": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'mongodb-atlas' in measurements.\"",
            "stdout": [],
        },
        "publish, preview": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "plan": {',
                (
                    '    "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '    "collection": "observations__0123456789ab",',
                (
                    '    "content_sha256": '
                    '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                ),
                '    "contract_version": 1,',
                '    "dataset_id": "example-dataset.observations",',
                '    "documents": 3,',
                '    "example_id": "[\\"AAA\\",2020]",',
                '    "key": [',
                '      "geo",',
                '      "year"',
                "    ],",
                (
                    '    "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"'
                ),
                "  },",
                '  "status": "preview"',
                "}",
            ],
        },
        "publish, preview with the default cache": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "plan": {',
                (
                    '    "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '    "collection": "observations__0123456789ab",',
                (
                    '    "content_sha256": '
                    '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                ),
                '    "contract_version": 1,',
                '    "dataset_id": "example-dataset.observations",',
                '    "documents": 3,',
                '    "example_id": "[\\"AAA\\",2020]",',
                '    "key": [',
                '      "geo",',
                '      "year"',
                "    ],",
                (
                    '    "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"'
                ),
                "  },",
                '  "status": "preview"',
                "}",
            ],
        },
        "reconcile from r2, nothing accepted": {
            "argv": [
                "reconcile",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--backend",
                "r2",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='r2', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client1['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client1.close()",
            ],
            "exit": 4,
            "stdout": [
                ('{"error": "No accepted publication exists for these pins.", "status": "failed"}'),
            ],
        },
        "publish, a refused pin": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "Expected a complete SHA-256.", "status": "failed"}',
            ],
        },
        "publish, archive settings missing": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Archive settings are missing.", "invalid": [], '
                    '"missing": ["DPL_CURATED_BUCKET"], "status": "failed"}'
                ),
            ],
        },
        "publish, no resolver installed": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [],
            "exit": (
                "raised RuntimeError: No source resolver is installed; the data-platform-lab "
                "entry point installs one."
            ),
            "stdout": [],
        },
        "publish, duplicate keys": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The source has duplicate keys.", "status": "failed"}',
            ],
        },
        "publish --apply, reconcile, inspect, publish again, drift": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--batch-size",
                    "2",
                    "--receipt",
                    "out/receipt.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                        "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                        "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                        "'application/x-www-form-urlencoded'}, "
                        "b'grant_type=client_credentials', 20.0)"
                    ),
                    (
                        "transport('GET', "
                        "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f"
                        "2/clusters/example-cluster', {'Authorization': 'Bearer <token>', "
                        "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    "client1.admin.command('connectionStatus')",
                    "client1.list_database_names()",
                    "client1['example_db'].command('dbStats')",
                    "client1.list_database_names()",
                    "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                    "client1['example_db']['example_things'].list_search_indexes()",
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    (
                        "client2['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    "client2['example_db'].list_collection_names()",
                    (
                        "client2['example_db'].create_collection('observations__0123456789ab', "
                        "validator={'$jsonSchema': {'bsonType': 'object', 'title': "
                        "'example-dataset.observations contract v1', 'required': ['_id', "
                        "'geo', 'year', 'value', 'observed'], 'additionalProperties': False, "
                        "'properties': {'_id': {'bsonType': 'string'}, 'geo': {'bsonType': "
                        "'string'}, 'year': {'bsonType': 'int'}, 'value': {'bsonType': "
                        "['double', 'null']}, 'observed': {'bsonType': ['date', 'null']}}}}, "
                        "validationLevel='strict', validationAction='error')"
                    ),
                    "client2['example_db']['observations__0123456789ab'].count_documents({})",
                    (
                        "client2['example_db']['observations__0123456789ab'].bulk_write([Replac"
                        "eOne({'_id': '[\"AAA\",2020]'}, {'_id': '[\"AAA\",2020]', 'geo': "
                        "'AAA', 'year': 2020, 'value': 1.5, 'observed': "
                        "datetime.datetime(2020, 12, 31, 0, 0, tzinfo=datetime.timezone.utc)}, "
                        "upsert=True), ReplaceOne({'_id': '[\"AAA\",2021]'}, {'_id': "
                        "'[\"AAA\",2021]', 'geo': 'AAA', 'year': 2021, 'value': None, "
                        "'observed': datetime.datetime(2021, 12, 31, 0, 0, "
                        "tzinfo=datetime.timezone.utc)}, upsert=True)], ordered=False)"
                    ),
                    (
                        "client2['example_db']['observations__0123456789ab'].bulk_write([Replac"
                        "eOne({'_id': '[\"BBB\",2020]'}, {'_id': '[\"BBB\",2020]', 'geo': "
                        "'BBB', 'year': 2020, 'value': -0.25, 'observed': None}, "
                        "upsert=True)], ordered=False)"
                    ),
                    (
                        "client1['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client1['example_db']['observations__0123456789ab'].count_documents({})",
                    "client1['example_db']['observations__0123456789ab'].find({})",
                    "client1['example_db']['observations__0123456789ab'].cursor.limit(4)",
                    (
                        "client2['example_db']['dpl_publications'].insert_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef', 'dataset_id': "
                        "'example-dataset.observations', 'catalog_sha256': "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'parquet_sha256': "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'content_sha256': "
                        "'3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293', "
                        "'collection': 'observations__0123456789ab', 'documents': 3, "
                        "'contract_version': 1, 'accepted_at': '2026-12-07T12:00:00+00:00'})"
                    ),
                    (
                        "client1['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    "client1.admin.command('buildInfo')",
                    "client1.admin.command('hello')",
                    "client2.close()",
                    "client1.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                    ),
                    '  "contract_version": 1,',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "documents": 3,',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "count": "passed",',
                    '    "ledger": "passed",',
                    '    "validator": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "mongodb-atlas",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 500000000.0,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "dbStats dataSize + indexSize over 1 listable '
                        'database(s)",'
                    ),
                    '        "metric": "storage",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 8e-06,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": 4196',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "operations-per-second",',
                    '        "period": "second",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-in",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-out",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "1 listable database(s)",',
                    '        "metric": "databases",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.01,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "databases",',
                    '        "used": 1',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "dbStats collections over 1 listable database(s)",',
                    '        "metric": "collections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.002,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "collections",',
                    '        "used": 1',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "$listSearchIndexes over 1 listable database(s)",',
                    '        "metric": "search-indexes",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.0,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'
                    ),
                    '        "unit": "indexes",',
                    '        "used": 0',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "server": {',
                    '    "logical_session_timeout_minutes": 30,',
                    '    "max_wire_version": 25,',
                    '    "replica_set": true,',
                    '    "version": "8.0.4"',
                    "  },",
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "tier": {',
                    '    "backing_provider": "AWS",',
                    '    "cluster": "example-cluster",',
                    '    "evidence": "atlas-admin-api",',
                    '    "free_tier": true,',
                    '    "host_matches": true,',
                    '    "instance_size": "M0",',
                    '    "mongodb_version": "8.0.4",',
                    '    "paused": false,',
                    '    "provider": "TENANT",',
                    '    "region": "EXAMPLE_REGION_1",',
                    '    "state": "IDLE"',
                    "  },",
                    '  "written": 3',
                    "}",
                ],
                "files": {
                    "out/receipt.json": [
                        "{",
                        (
                            '  "catalog_sha256": '
                            '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                            '",'
                        ),
                        '  "collection": "observations__0123456789ab",',
                        (
                            '  "content_sha256": '
                            '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293'
                            '",'
                        ),
                        '  "contract_version": 1,',
                        '  "dataset_id": "example-dataset.observations",',
                        '  "documents": 3,',
                        '  "finished_at": "2026-12-07T12:00:00+00:00",',
                        '  "gates": {',
                        '    "content-sha256": "passed",',
                        '    "count": "passed",',
                        '    "ledger": "passed",',
                        '    "validator": "passed"',
                        "  },",
                        '  "key": [',
                        '    "geo",',
                        '    "year"',
                        "  ],",
                        (
                            '  "parquet_sha256": '
                            '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'
                            '",'
                        ),
                        '  "provider": "mongodb-atlas",',
                        '  "quota_gate": {',
                        '    "action": "ok",',
                        '    "assessments": [',
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "estimated",',
                        '        "confirms_capacity": false,',
                        '        "limit": 500000000.0,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "dbStats dataSize + indexSize over 1 '
                            'listable database(s)",'
                        ),
                        '        "metric": "storage",',
                        '        "period": "instant",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": 8e-06,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "bytes",',
                        '        "used": 4196',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 500,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "not exposed to database users on the Free tier",',
                        '        "metric": "connections",',
                        '        "period": "instant",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": null,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "connections",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 100,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "not exposed to database users on the Free tier",',
                        '        "metric": "operations-per-second",',
                        '        "period": "second",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": null,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "operations",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 10000000000,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "Atlas UI only (rolling 7 days)",',
                        '        "metric": "data-transfer-in",',
                        '        "period": "rolling-7-days",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": null,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "bytes",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 10000000000,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "Atlas UI only (rolling 7 days)",',
                        '        "metric": "data-transfer-out",',
                        '        "period": "rolling-7-days",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": null,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "bytes",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "measured",',
                        '        "confirms_capacity": true,',
                        '        "limit": 100,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "1 listable database(s)",',
                        '        "metric": "databases",',
                        '        "period": "instant",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": 0.01,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "databases",',
                        '        "used": 1',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "measured",',
                        '        "confirms_capacity": true,',
                        '        "limit": 500,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "dbStats collections over 1 listable database(s)",',
                        '        "metric": "collections",',
                        '        "period": "instant",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": 0.002,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitat'
                            'ions/",'
                        ),
                        '        "unit": "collections",',
                        '        "used": 1',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "measured",',
                        '        "confirms_capacity": true,',
                        '        "limit": 3,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "$listSearchIndexes over 1 listable database(s)",',
                        '        "metric": "search-indexes",',
                        '        "period": "instant",',
                        '        "provider": "mongodb-atlas",',
                        '        "ratio": 0.0,',
                        (
                            '        "source": '
                            '"https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'
                        ),
                        '        "unit": "indexes",',
                        '        "used": 0',
                        "      }",
                        "    ],",
                        '    "essential": false,',
                        '    "large": false',
                        "  },",
                        '  "server": {',
                        '    "logical_session_timeout_minutes": 30,',
                        '    "max_wire_version": 25,',
                        '    "replica_set": true,',
                        '    "version": "8.0.4"',
                        "  },",
                        '  "started_at": "2026-12-07T12:00:00+00:00",',
                        '  "status": "published",',
                        '  "tier": {',
                        '    "backing_provider": "AWS",',
                        '    "cluster": "example-cluster",',
                        '    "evidence": "atlas-admin-api",',
                        '    "free_tier": true,',
                        '    "host_matches": true,',
                        '    "instance_size": "M0",',
                        '    "mongodb_version": "8.0.4",',
                        '    "paused": false,',
                        '    "provider": "TENANT",',
                        '    "region": "EXAMPLE_REGION_1",',
                        '    "state": "IDLE"',
                        "  },",
                        '  "written": 3',
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "reconcile",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--output",
                    "out/reconcile.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    (
                        "client3['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    (
                        "client3['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client3['example_db']['observations__0123456789ab'].count_documents({})",
                    "client3['example_db']['observations__0123456789ab'].find({})",
                    "client3['example_db']['observations__0123456789ab'].cursor.limit(4)",
                    "client3.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "documents": 3,',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "count": "passed",',
                    '    "validator": "passed"',
                    "  },",
                    '  "status": "reconciled"',
                    "}",
                ],
                "files": {
                    "out/reconcile.json": [
                        "{",
                        '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                        '  "collection": "observations__0123456789ab",',
                        (
                            '  "content_sha256": '
                            '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293'
                            '",'
                        ),
                        '  "dataset_id": "example-dataset.observations",',
                        '  "documents": 3,',
                        '  "gates": {',
                        '    "content-sha256": "passed",',
                        '    "count": "passed",',
                        '    "validator": "passed"',
                        "  },",
                        '  "status": "reconciled"',
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "inspect",
                ],
                "calls": [
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    "client4['example_db'].list_collection_names()",
                    "client4['example_db'].command('collStats', 'dpl_publications')",
                    "client4['example_db']['dpl_publications'].index_information()",
                    "client4['example_db'].list_collections(filter={'name': 'dpl_publications'})",
                    "client4['example_db'].command('collStats', 'example_things')",
                    "client4['example_db']['example_things'].index_information()",
                    "client4['example_db'].list_collections(filter={'name': 'example_things'})",
                    "client4['example_db'].command('collStats', 'observations__0123456789ab')",
                    "client4['example_db']['observations__0123456789ab'].index_information()",
                    (
                        "client4['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client4['example_db'].list_collection_names()",
                    "client4['example_db']['dpl_publications'].find({})",
                    "client4['example_db']['dpl_publications'].cursor.sort('_id', 1)",
                    "client4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "collections": [',
                    "    {",
                    '      "collection": "dpl_publications",',
                    '      "documents": 1,',
                    '      "index_bytes": 4096.0,',
                    '      "indexes": [',
                    '        "_id_"',
                    "      ],",
                    '      "size_bytes": 100.0,',
                    '      "storage_bytes": 4096.0,',
                    '      "validated": false',
                    "    },",
                    "    {",
                    '      "collection": "example_things",',
                    '      "documents": 1,',
                    '      "index_bytes": 4096.0,',
                    '      "indexes": [',
                    '        "_id_"',
                    "      ],",
                    '      "size_bytes": 100.0,',
                    '      "storage_bytes": 4096.0,',
                    '      "validated": false',
                    "    },",
                    "    {",
                    '      "collection": "observations__0123456789ab",',
                    '      "documents": 3,',
                    '      "index_bytes": 4096.0,',
                    '      "indexes": [',
                    '        "_id_"',
                    "      ],",
                    '      "size_bytes": 300.0,',
                    '      "storage_bytes": 4096.0,',
                    '      "validated": true',
                    "    }",
                    "  ],",
                    '  "database": "example_db",',
                    '  "publications": [',
                    "    {",
                    (
                        '      "_id": '
                        '"example-dataset.observations@0123456789abcdef0123456789abcdef0123456'
                        '789abcdef0123456789abcdef",'
                    ),
                    '      "accepted_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '      "collection": "observations__0123456789ab",',
                    (
                        '      "content_sha256": '
                        '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                    ),
                    '      "contract_version": 1,',
                    '      "dataset_id": "example-dataset.observations",',
                    '      "documents": 3,',
                    (
                        '      "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"'
                    ),
                    "    }",
                    "  ],",
                    '  "status": "inspected"',
                    "}",
                ],
            },
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--batch-size",
                    "2",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                        "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                        "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                        "'application/x-www-form-urlencoded'}, "
                        "b'grant_type=client_credentials', 20.0)"
                    ),
                    (
                        "transport('GET', "
                        "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f"
                        "2/clusters/example-cluster', {'Authorization': 'Bearer <token>', "
                        "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    "client5.admin.command('connectionStatus')",
                    "client5.list_database_names()",
                    "client5['example_db'].command('dbStats')",
                    "client5.list_database_names()",
                    "client5['example_db'].list_collection_names(filter={'type': 'collection'})",
                    "client5['example_db']['example_things'].list_search_indexes()",
                    "client5['example_db']['observations__0123456789ab'].list_search_indexes()",
                    "client5['example_db']['dpl_publications'].list_search_indexes()",
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    (
                        "client6['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    (
                        "client5['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client5['example_db']['observations__0123456789ab'].count_documents({})",
                    "client5['example_db']['observations__0123456789ab'].find({})",
                    "client5['example_db']['observations__0123456789ab'].cursor.limit(4)",
                    "client5.admin.command('buildInfo')",
                    "client5.admin.command('hello')",
                    "client6.close()",
                    "client5.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                    ),
                    '  "contract_version": 1,',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "documents": 3,',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "count": "passed",',
                    '    "validator": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "mongodb-atlas",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 500000000.0,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "dbStats dataSize + indexSize over 1 listable '
                        'database(s)",'
                    ),
                    '        "metric": "storage",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 2.6e-05,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": 12788',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "operations-per-second",',
                    '        "period": "second",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-in",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-out",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "1 listable database(s)",',
                    '        "metric": "databases",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.01,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "databases",',
                    '        "used": 1',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "dbStats collections over 1 listable database(s)",',
                    '        "metric": "collections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.006,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "collections",',
                    '        "used": 3',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "$listSearchIndexes over 1 listable database(s)",',
                    '        "metric": "search-indexes",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.0,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'
                    ),
                    '        "unit": "indexes",',
                    '        "used": 0',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "server": {',
                    '    "logical_session_timeout_minutes": 30,',
                    '    "max_wire_version": 25,',
                    '    "replica_set": true,',
                    '    "version": "8.0.4"',
                    "  },",
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "reused",',
                    '  "tier": {',
                    '    "backing_provider": "AWS",',
                    '    "cluster": "example-cluster",',
                    '    "evidence": "atlas-admin-api",',
                    '    "free_tier": true,',
                    '    "host_matches": true,',
                    '    "instance_size": "M0",',
                    '    "mongodb_version": "8.0.4",',
                    '    "paused": false,',
                    '    "provider": "TENANT",',
                    '    "region": "EXAMPLE_REGION_1",',
                    '    "state": "IDLE"',
                    "  },",
                    '  "written": 0',
                    "}",
                ],
            },
            {
                "argv": [
                    "reconcile",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    (
                        "client7['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    (
                        "client7['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client7['example_db']['observations__0123456789ab'].count_documents({})",
                    "client7['example_db']['observations__0123456789ab'].find({})",
                    "client7['example_db']['observations__0123456789ab'].cursor.limit(4)",
                    "client7.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "Content of observations__0123456789ab differs from the '
                        'source.", "status": "failed"}'
                    ),
                ],
            },
        ],
        "publish --apply, without the Atlas API": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Hosted writes need the cluster tier verified through the '
                    "Atlas Administration API (MONGODB_ATLAS_PROJECT_ID, "
                    'MONGODB_ATLAS_CLIENT_ID, MONGODB_ATLAS_CLIENT_SECRET).", "status": '
                    '"failed"}'
                ),
            ],
        },
        "publish --apply, another tier": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The cluster tier is M10, not M0; hosted writes are '
                    'refused.", "status": "failed"}'
                ),
            ],
        },
        "publish --apply, local deployment": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "MongoClient('mongodb://localhost:27017/', connectTimeoutMS=10000, "
                    "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, maxPoolSize=10, "
                    "appname='data-platform-lab', retryWrites=True, retryReads=True, "
                    "w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": "raised KeyError: \"mongodb has no quota named 'storage'.\"",
            "stdout": [],
        },
        "publish --apply, quota stops non-essential, then essential": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                        "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                        "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                        "'application/x-www-form-urlencoded'}, "
                        "b'grant_type=client_credentials', 20.0)"
                    ),
                    (
                        "transport('GET', "
                        "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f"
                        "2/clusters/example-cluster', {'Authorization': 'Bearer <token>', "
                        "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    "client1.admin.command('connectionStatus')",
                    "client1.list_database_names()",
                    "client1['example_db'].command('dbStats')",
                    "client1.list_database_names()",
                    "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                    "client1['example_db']['example_things'].list_search_indexes()",
                    "client1.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "Quota gate refused the publication '
                        '(stop-non-essential).", "status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--essential",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                        "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                        "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                        "'application/x-www-form-urlencoded'}, "
                        "b'grant_type=client_credentials', 20.0)"
                    ),
                    (
                        "transport('GET', "
                        "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f"
                        "2/clusters/example-cluster', {'Authorization': 'Bearer <token>', "
                        "'Accept': 'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                    ),
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    "client2.admin.command('connectionStatus')",
                    "client2.list_database_names()",
                    "client2['example_db'].command('dbStats')",
                    "client2.list_database_names()",
                    "client2['example_db'].list_collection_names(filter={'type': 'collection'})",
                    "client2['example_db']['example_things'].list_search_indexes()",
                    (
                        "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab1"
                        "2cd.mongodb.net/', connectTimeoutMS=10000, "
                        "serverSelectionTimeoutMS=10000, socketTimeoutMS=30000, "
                        "maxPoolSize=10, appname='example-cluster', retryWrites=True, "
                        "retryReads=True, w='majority')"
                    ),
                    (
                        "client3['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    "client3['example_db'].list_collection_names()",
                    (
                        "client3['example_db'].create_collection('observations__0123456789ab', "
                        "validator={'$jsonSchema': {'bsonType': 'object', 'title': "
                        "'example-dataset.observations contract v1', 'required': ['_id', "
                        "'geo', 'year', 'value', 'observed'], 'additionalProperties': False, "
                        "'properties': {'_id': {'bsonType': 'string'}, 'geo': {'bsonType': "
                        "'string'}, 'year': {'bsonType': 'int'}, 'value': {'bsonType': "
                        "['double', 'null']}, 'observed': {'bsonType': ['date', 'null']}}}}, "
                        "validationLevel='strict', validationAction='error')"
                    ),
                    "client3['example_db']['observations__0123456789ab'].count_documents({})",
                    (
                        "client3['example_db']['observations__0123456789ab'].bulk_write([Replac"
                        "eOne({'_id': '[\"AAA\",2020]'}, {'_id': '[\"AAA\",2020]', 'geo': "
                        "'AAA', 'year': 2020, 'value': 1.5, 'observed': "
                        "datetime.datetime(2020, 12, 31, 0, 0, tzinfo=datetime.timezone.utc)}, "
                        "upsert=True), ReplaceOne({'_id': '[\"AAA\",2021]'}, {'_id': "
                        "'[\"AAA\",2021]', 'geo': 'AAA', 'year': 2021, 'value': None, "
                        "'observed': datetime.datetime(2021, 12, 31, 0, 0, "
                        "tzinfo=datetime.timezone.utc)}, upsert=True), ReplaceOne({'_id': "
                        "'[\"BBB\",2020]'}, {'_id': '[\"BBB\",2020]', 'geo': 'BBB', 'year': "
                        "2020, 'value': -0.25, 'observed': None}, upsert=True)], ordered=False)"
                    ),
                    (
                        "client2['example_db'].list_collections(filter={'name': "
                        "'observations__0123456789ab'})"
                    ),
                    "client2['example_db']['observations__0123456789ab'].count_documents({})",
                    "client2['example_db']['observations__0123456789ab'].find({})",
                    "client2['example_db']['observations__0123456789ab'].cursor.limit(4)",
                    (
                        "client3['example_db']['dpl_publications'].insert_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef', 'dataset_id': "
                        "'example-dataset.observations', 'catalog_sha256': "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'parquet_sha256': "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'content_sha256': "
                        "'3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293', "
                        "'collection': 'observations__0123456789ab', 'documents': 3, "
                        "'contract_version': 1, 'accepted_at': '2026-12-07T12:00:00+00:00'})"
                    ),
                    (
                        "client2['example_db']['dpl_publications'].find_one({'_id': "
                        "'example-dataset.observations@0123456789abcdef0123456789abcdef01234567"
                        "89abcdef0123456789abcdef'})"
                    ),
                    "client2.admin.command('buildInfo')",
                    "client2.admin.command('hello')",
                    "client3.close()",
                    "client2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"3e279c81174fb2617c241dae2b89acc8b03b6d8885d65439d977f68fbd7a6293",'
                    ),
                    '  "contract_version": 1,',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "documents": 3,',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "count": "passed",',
                    '    "ledger": "passed",',
                    '    "validator": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "mongodb-atlas",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "stop-non-essential",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 500000000.0,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "dbStats dataSize + indexSize over 1 listable '
                        'database(s)",'
                    ),
                    '        "metric": "storage",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.960008,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": 480004096',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed to database users on the Free tier",',
                    '        "metric": "operations-per-second",',
                    '        "period": "second",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-in",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "Atlas UI only (rolling 7 days)",',
                    '        "metric": "data-transfer-out",',
                    '        "period": "rolling-7-days",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": null,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 100,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "1 listable database(s)",',
                    '        "metric": "databases",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.01,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "databases",',
                    '        "used": 1',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 500,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "dbStats collections over 1 listable database(s)",',
                    '        "metric": "collections",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.002,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/reference/free-shared-limitations'
                        '/",'
                    ),
                    '        "unit": "collections",',
                    '        "used": 1',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "measured",',
                    '        "confirms_capacity": true,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "$listSearchIndexes over 1 listable database(s)",',
                    '        "metric": "search-indexes",',
                    '        "period": "instant",',
                    '        "provider": "mongodb-atlas",',
                    '        "ratio": 0.0,',
                    (
                        '        "source": '
                        '"https://www.mongodb.com/docs/atlas/atlas-search/limitations/",'
                    ),
                    '        "unit": "indexes",',
                    '        "used": 0',
                    "      }",
                    "    ],",
                    '    "essential": true,',
                    '    "large": false',
                    "  },",
                    '  "server": {',
                    '    "logical_session_timeout_minutes": 30,',
                    '    "max_wire_version": 25,',
                    '    "replica_set": true,',
                    '    "version": "8.0.4"',
                    "  },",
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "tier": {',
                    '    "backing_provider": "AWS",',
                    '    "cluster": "example-cluster",',
                    '    "evidence": "atlas-admin-api",',
                    '    "free_tier": true,',
                    '    "host_matches": true,',
                    '    "instance_size": "M0",',
                    '    "mongodb_version": "8.0.4",',
                    '    "paused": false,',
                    '    "provider": "TENANT",',
                    '    "region": "EXAMPLE_REGION_1",',
                    '    "state": "IDLE"',
                    "  },",
                    '  "written": 3',
                    "}",
                ],
            },
        ],
        "publish --apply, a large table": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
                "--essential",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (restrict-large).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish --apply, a write refused": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client2['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client2['example_db'].list_collection_names()",
                (
                    "client2['example_db'].create_collection('observations__0123456789ab', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'title': "
                    "'example-dataset.observations contract v1', 'required': ['_id', 'geo', "
                    "'year', 'value', 'observed'], 'additionalProperties': False, "
                    "'properties': {'_id': {'bsonType': 'string'}, 'geo': {'bsonType': "
                    "'string'}, 'year': {'bsonType': 'int'}, 'value': {'bsonType': ['double', "
                    "'null']}, 'observed': {'bsonType': ['date', 'null']}}}}, "
                    "validationLevel='strict', validationAction='error')"
                ),
                "client2['example_db']['observations__0123456789ab'].count_documents({})",
                (
                    "client2['example_db']['observations__0123456789ab'].bulk_write([ReplaceOne"
                    "({'_id': '[\"AAA\",2020]'}, {'_id': '[\"AAA\",2020]', 'geo': 'AAA', "
                    "'year': 2020, 'value': 1.5, 'observed': datetime.datetime(2020, 12, 31, "
                    "0, 0, tzinfo=datetime.timezone.utc)}, upsert=True), ReplaceOne({'_id': "
                    "'[\"AAA\",2021]'}, {'_id': '[\"AAA\",2021]', 'geo': 'AAA', 'year': 2021, "
                    "'value': None, 'observed': datetime.datetime(2021, 12, 31, 0, 0, "
                    "tzinfo=datetime.timezone.utc)}, upsert=True), ReplaceOne({'_id': "
                    "'[\"BBB\",2020]'}, {'_id': '[\"BBB\",2020]', 'geo': 'BBB', 'year': 2020, "
                    "'value': -0.25, 'observed': None}, upsert=True)], ordered=False)"
                ),
                "client2.close()",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 121, "error": "bulk upsert failed: a document failed '
                    'collection validation (MongoDB code 121).", "status": "failed"}'
                ),
            ],
        },
        "publish --apply, a collection without the validator": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1['example_db']['observations__0123456789ab'].list_search_indexes()",
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client2['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client2['example_db'].list_collection_names()",
                (
                    "client2['example_db'].list_collections(filter={'name': "
                    "'observations__0123456789ab'})"
                ),
                "client2.close()",
                "client1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "ensure collection failed: an existing '
                    'validator differs.", "status": "failed"}'
                ),
            ],
        },
        "publish --apply, batch size 0": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
                "--batch-size",
                "0",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client2['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client2['example_db'].list_collection_names()",
                (
                    "client2['example_db'].create_collection('observations__0123456789ab', "
                    "validator={'$jsonSchema': {'bsonType': 'object', 'title': "
                    "'example-dataset.observations contract v1', 'required': ['_id', 'geo', "
                    "'year', 'value', 'observed'], 'additionalProperties': False, "
                    "'properties': {'_id': {'bsonType': 'string'}, 'geo': {'bsonType': "
                    "'string'}, 'year': {'bsonType': 'int'}, 'value': {'bsonType': ['double', "
                    "'null']}, 'observed': {'bsonType': ['date', 'null']}}}}, "
                    "validationLevel='strict', validationAction='error')"
                ),
                "client2['example_db']['observations__0123456789ab'].count_documents({})",
                "client2.close()",
                "client1.close()",
            ],
            "exit": "raised ValueError: batch_size must be from 1 to 1000.",
            "stdout": [],
        },
        "publish --apply, provider not registered": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "transport('POST', 'https://cloud.mongodb.com/api/oauth/token', "
                    "{'Authorization': \"Basic base64('mdb_sa_id_example0001:<client "
                    "secret>')\", 'Accept': 'application/json', 'Content-Type': "
                    "'application/x-www-form-urlencoded'}, b'grant_type=client_credentials', "
                    "20.0)"
                ),
                (
                    "transport('GET', "
                    "'https://cloud.mongodb.com/api/atlas/v2/groups/a1b2c3d4e5f6a7b8c9d0e1f2/cl"
                    "usters/example-cluster', {'Authorization': 'Bearer <token>', 'Accept': "
                    "'application/vnd.atlas.2024-08-05+json'}, None, 20.0)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                "client1.admin.command('connectionStatus')",
                "client1.list_database_names()",
                "client1['example_db'].command('dbStats')",
                "client1.list_database_names()",
                "client1['example_db'].list_collection_names(filter={'type': 'collection'})",
                "client1['example_db']['example_things'].list_search_indexes()",
                "client1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'mongodb-atlas' in measurements.\"",
            "stdout": [],
        },
        "reconcile, nothing accepted": {
            "argv": [
                "reconcile",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client1['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client1.close()",
            ],
            "exit": 4,
            "stdout": [
                ('{"error": "No accepted publication exists for these pins.", "status": "failed"}'),
            ],
        },
        "reconcile, different content": {
            "argv": [
                "reconcile",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                (
                    "MongoClient('mongodb+srv://example_user:<password>@example-cluster.ab12cd."
                    "mongodb.net/', connectTimeoutMS=10000, serverSelectionTimeoutMS=10000, "
                    "socketTimeoutMS=30000, maxPoolSize=10, appname='example-cluster', "
                    "retryWrites=True, retryReads=True, w='majority')"
                ),
                (
                    "client1['example_db']['dpl_publications'].find_one({'_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef'})"
                ),
                "client1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The ledger records different content for these pins.", '
                    '"status": "failed"}'
                ),
            ],
        },
    },
}


CLI_MODULES = SimpleNamespace(
    support=connectors_cli_support,
    mongodb_cli=connectors_mongodb_cli,
    store=mongodb_store,
    atlas=mongodb_atlas,
    capabilities=connectors_capabilities,
    quota=connectors_quota,
    publication=document_publication,
    model=core_providers,
    tables=core_tables,
    errors=core_errors,
)
"""This package's modules, in the roles the scenarios give the lab's."""
CLI_CASES = [(scenario, case) for scenario, cases in CLI_FROZEN.items() for case in cases]
LAB_CACHE = Path.home() / ".cache/data-platform-lab/research"
"""The lab's research cache: what the lab's root sets ``DEFAULT_CACHE`` to."""
LAB_SEED = "dpl-mongodb"
"""The seed of the lab's probe vectors: what the lab's root sets ``VECTOR_SEED`` to."""
LAB_SETTINGS_CASES = {
    "an abbreviated option",
    "capabilities, a probe refused",
    "capabilities, local deployment",
    "capabilities, provider not registered",
    "capabilities, with search",
    "publish, preview with the default cache",
}
"""The cases whose calls change with this package's own ``DEFAULT_CACHE`` and ``VECTOR_SEED``."""
SETTINGS_CALLS = ("resolver(", f"client1[{DATABASE!r}]['dpl_probe_vectors'].")
"""The calls those settings change: the cache passed to the resolver and the probe vectors."""


def _scenarios(root: Path) -> dict[str, dict[str, Any]]:
    """Every scenario on this package's modules; the registry is restored afterwards.

    ``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does.
    """
    saved = provider_registry.REGISTRATIONS, provider_registry._registered

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    try:
        return {
            name: run(CLI_MODULES, root / name, register) for name, run in CLI_SCENARIOS.items()
        }
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved


@pytest.fixture(scope="module")
def cli_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once in lab mode: the lab's ``DEFAULT_CACHE`` and ``VECTOR_SEED``."""
    cache, seed = connectors_cli_support.DEFAULT_CACHE, connectors_capabilities.VECTOR_SEED
    connectors_cli_support.DEFAULT_CACHE = LAB_CACHE
    connectors_capabilities.VECTOR_SEED = LAB_SEED
    try:
        return _scenarios(tmp_path_factory.mktemp("lab-mode"))
    finally:
        connectors_cli_support.DEFAULT_CACHE = cache
        connectors_capabilities.VECTOR_SEED = seed


@pytest.fixture(scope="module")
def default_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once with this package's own defaults."""
    return _scenarios(tmp_path_factory.mktemp("default-mode"))


def _commands(report: Any) -> list[dict[str, Any]]:
    """The reports of the one command or the sequence of commands a case ran."""
    return list(report) if isinstance(report, list) else [report]


@pytest.mark.parametrize(("scenario", "case"), CLI_CASES)
def test_cli_calls_output_and_exit_codes_are_frozen(
    cli_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert cli_reports[scenario][case] == CLI_FROZEN[scenario][case]


def test_every_cli_case_is_frozen(cli_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: list(cases) for name, cases in cli_reports.items()} == {
        name: list(cases) for name, cases in CLI_FROZEN.items()
    }


def test_with_this_package_s_defaults_only_the_cache_and_the_vectors_change(
    default_reports: dict[str, dict[str, Any]],
) -> None:
    """Outside lab mode every output, exit status and file is still the lab's."""
    changed: set[str] = set()
    for scenario, cases in CLI_FROZEN.items():
        for case, frozen in cases.items():
            pairs = zip(_commands(default_reports[scenario][case]), _commands(frozen), strict=True)
            for found, expected in pairs:
                assert {key: value for key, value in found.items() if key != "calls"} == {
                    key: value for key, value in expected.items() if key != "calls"
                }, case
                calls = zip(found["calls"], expected["calls"], strict=True)
                differ = [line for line, lab in calls if line != lab]
                assert all(line.startswith(SETTINGS_CALLS) for line in differ), case
                if differ:
                    changed.add(case)
    assert changed == LAB_SETTINGS_CASES


def test_no_value_is_printed_and_no_secret_is_frozen() -> None:
    """The commands print no host, user, project or credential; no secret was logged at all."""
    text = repr(CLI_FROZEN)
    for value in (PASSWORD, CLIENT_SECRET, TOKEN, SERVER_TEXT):
        assert value not in text
    assert text.count("<password>") > 10 and "<client secret>" in text and "<token>" in text
    for cases in CLI_FROZEN.values():
        for case, report in cases.items():
            for command in _commands(report):
                files = [line for lines in command.get("files", {}).values() for line in lines]
                printed = "\n".join([*command["stdout"], *command.get("stderr", []), *files])
                for value in (HOST, HOST.upper(), USER, PROJECT, CLIENT_ID, "<password>"):
                    assert value not in printed, (case, value)


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
