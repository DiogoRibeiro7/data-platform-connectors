"""Byte-equality with data-platform-lab for the Google publication, capability and quota modules.

What these modules send and report must not change when the lab starts importing ``firestore``,
``publication``, ``capabilities`` and ``quota`` from here: every Firestore request (document IDs,
batched writes, creates, deletes, transactions, filtered and paged queries, aggregations, the
Admin API URL) and the adapter's own checks; the BigQuery load job and the Parquet it is built
from through pyarrow, the verification queries, the table's labels and JSON description, and the
publication plan, receipt and every refusal; the BigQuery and Firestore capability probes and the
reports over each registry of providers; the quota measurements from BigQuery metadata and from
Cloud Monitoring, with the storage estimate when Monitoring requires billing; and the gate's
decision over them with the documented profiles registered. Each scenario drives the modules
against recording stand-ins for google-cloud-firestore, google-cloud-bigquery, pyarrow, the REST
transport and the clocks, and logs, in order, every call made on them (arguments shown by
``repr``; a long one by its length, SHA-256 and first characters) and what each step returned or
raised. No Google library, network or credential is needed.

The same code was run against the lab's ``gcp/firestore.py``, ``gcp/publication.py``,
``gcp/capabilities.py`` and ``gcp/quota.py`` (with its ``gcp/bigquery.py``, ``config/gcp.py``,
``config/providers.py`` and ``tables.py``) at ``SOURCE_COMMIT``, a ``git archive`` export of
``python/src`` with DataExcept 1.2.0, on Python 3.11, 3.12, 3.13 and 3.14, which agreed; its
results are frozen in ``FROZEN``. Every identifier is a neutral example. An error a stand-in
raises that reaches a step unsanitised is logged by its class name only, never its message.
"""

from __future__ import annotations

import copy
import dataclasses
import hashlib
import io
import json
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import partial
from itertools import product
from pathlib import Path
from types import FunctionType, SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfoNotFoundError

import pytest
from data_platform_core import tables as core_tables
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.google import bigquery as google_bigquery
from data_platform_connectors.google import capabilities as google_capabilities
from data_platform_connectors.google import firestore as google_firestore
from data_platform_connectors.google import publication as google_publication
from data_platform_connectors.google import quota as google_quota
from data_platform_connectors.google import settings as google_settings
from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab at
# SOURCE_COMMIT. Each scenario takes ``modules``, the modules it drives in the roles the lab's
# play (``firestore``, ``publication``, ``capabilities``, ``quota``, ``bigquery`` for
# ``BigQueryAdapter``, ``settings`` for the settings classes, ``tables`` for ``SourceTable``,
# ``registry`` for ``assess``, and ``model``, the provider model with ``gate``), and
# ``register``, which makes a mapping of providers the registry that ``provider`` and ``assess``
# read. A scenario that reads the registry registers first.

PROJECT_ID = "example-project-1"
PROJECT_NUMBER = "123456789012"
DATASET = "example_dataset"
DATABASE = "(default)"
LOCATION = "nam5"
COLLECTION = "example_items"
SECRET = "internal detail that must never surface"
"""Carried by every raw error and error body below; no frozen output may contain it."""
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
CREATED = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
PARQUET = "46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481"
CATALOG = "c" * 64
LONG = 1500
"""A value whose ``repr`` is longer is logged as its length, SHA-256 and first characters."""
SANDBOX_DOCS = "https://docs.cloud.google.com/bigquery/docs/sandbox"
FIRESTORE_PRICING = "https://firebase.google.com/docs/firestore/pricing"
Plan = tuple[str, dict[str, Any]]
Register = Callable[[Any], None]


class Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def shown(value: Any) -> str:
    """``repr`` without memory addresses; a long one as its length, SHA-256 and start."""
    if isinstance(value, FunctionType):
        text = f"<function {value.__qualname__}>"
    elif isinstance(value, io.BytesIO):
        text = f"BytesIO({value.getvalue()!r}, position={value.tell()})"
    else:
        text = repr(value)
        if text == object.__repr__(value):
            text = f"<{type(value).__name__}>"
    if len(text) <= LONG:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"<{len(text)} characters, sha256 {digest}, from {text[:60]!r}>"


def _name(value: object) -> str | None:
    return None if value is None else type(value).__name__


def failure(error: BaseException) -> str:
    """The exception raised: type, message, fields, and what it chains or hides; a raw
    stand-in error is named, never quoted."""
    if isinstance(error, ApiError):
        return f"raised the raw {type(error).__name__}, unsanitised"
    text = f"raised {type(error).__name__}: {error}"
    describe = getattr(error, "describe", None)
    if callable(describe):
        text += f" {json.dumps(describe())}"
    for name in ("written", "total"):
        if hasattr(error, name):
            text += f" {name}={getattr(error, name)!r}"
    return (
        f"{text} [cause={_name(error.__cause__)}, context={_name(error.__context__)}, "
        f"suppressed={error.__suppress_context__}]"
    )


def kinds(error_class: type) -> list[str]:
    return [item.__name__ for item in error_class.__mro__]


class Log:
    """Every call made on the stand-ins and the outcome of every step, in order."""

    def __init__(self) -> None:
        self.lines: list[str] = []

    def record(self, name: str, /, *args: Any, **kwargs: Any) -> None:
        parts = [shown(item) for item in args] + [
            f"{key}={shown(item)}" for key, item in kwargs.items()
        ]
        self.lines.append(f"{name}({', '.join(parts)})")

    def step(
        self, label: str, function: Callable[[], Any], render: Callable[[Any], str] = shown
    ) -> Any:
        """Run ``function`` and log what it returned or raised; ``None`` if it raised."""
        try:
            result = function()
        except Exception as error:
            self.lines.append(f"{label}: {failure(error)}")
            return None
        self.lines.append(f"{label}: returned {render(result)}")
        return result

    def take(self) -> list[str]:
        lines, self.lines = self.lines, []
        return lines


class ApiError(Exception):
    """Shaped like a google.api_core exception: ``code``, ``errors`` and ``reason`` if given."""

    def __init__(self, message: str, attributes: Mapping[str, Any]) -> None:
        super().__init__(message)
        for name, value in attributes.items():
            setattr(self, name, value)


def api_error(name: str, attributes: Mapping[str, Any]) -> Exception:
    """An exception whose class name is a Google one; its message is ``SECRET`` unless given."""
    fields = dict(attributes)
    message = str(fields.pop("message", SECRET))
    error: Exception = type(name, (ApiError,), {})(message, fields)
    return error


FORBIDDEN: Plan = ("Forbidden", {"code": 403, "errors": [{"reason": "accessDenied"}]})
DENIED: Plan = ("PermissionDenied", {"code": 403, "reason": "IAM_PERMISSION_DENIED"})
EXHAUSTED: Plan = (
    "ResourceExhausted",
    {"code": 429, "message": f"Quota exceeded: free daily read quota. {SECRET}"},
)
UNAVAILABLE: Plan = ("ServiceUnavailable", {"code": 503})
BILLING: Plan = (
    "Forbidden",
    {"code": 403, "message": f"This API method requires billing to be enabled. {SECRET}"},
)
BYTES_BILLED: Plan = (
    "BadRequest",
    {"code": 400, "errors": [{"reason": "bytesBilledLimitExceeded", "message": SECRET}]},
)
FAILURE_PLANS: list[Plan] = [
    FORBIDDEN,
    DENIED,
    EXHAUSTED,
    UNAVAILABLE,
    BILLING,
    ("Unauthenticated", {"code": 401}),
    ("NotFound", {"code": 404}),
    ("AlreadyExists", {"code": 409}),
    ("InvalidArgument", {"code": 400, "reason": "invalid"}),
    ("DeadlineExceeded", {}),
    ("RetryError", {}),
    ("ValueError", {}),
]


class Failures:
    """Planned failures by operation: each call takes the next plan (``None`` succeeds);
    an ``always`` plan fails every call."""

    def __init__(
        self,
        plans: Mapping[str, list[Plan | None]] | None = None,
        always: Mapping[str, Plan] | None = None,
    ) -> None:
        self.plans = {key: list(value) for key, value in (plans or {}).items()}
        self.always = dict(always or {})

    def check(self, key: str) -> None:
        planned = self.always.get(key)
        queue = self.plans.get(key)
        if planned is None and queue:
            planned = queue.pop(0)
        if planned is not None:
            raise api_error(*planned)


@contextmanager
def patched(module: Any, name: str, replacement: Any) -> Iterator[None]:
    original = getattr(module, name)
    setattr(module, name, replacement)
    try:
        yield
    finally:
        setattr(module, name, original)


def importer(log: Log, provided: Mapping[str, Any] | None) -> Callable[..., Any]:
    """A module global ``import_module`` that records the call; ``None`` installs nothing."""

    def import_module(name: str, *args: Any) -> Any:
        log.record("import_module", name, *args)
        if provided is None or name not in provided:
            raise ModuleNotFoundError(f"No module named {name!r}")
        return provided[name]

    return import_module


class Time:
    """``time`` for the capability and Firestore modules: ``perf_counter`` steps 0.125 s."""

    def __init__(self) -> None:
        self.now = 1000.0

    def perf_counter(self) -> float:
        self.now += 0.125
        return self.now


class Stamps:
    """The ``clock`` given to ``publish``: recorded, one second apart."""

    def __init__(self, log: Log) -> None:
        self.log = log
        self.count = 0

    def __call__(self) -> str:
        self.log.record("clock")
        self.count += 1
        return (NOW + timedelta(seconds=self.count)).isoformat(timespec="seconds")


class Uuid:
    """``uuid`` for the capability module: ``uuid4`` is recorded and fixed."""

    def __init__(self, log: Log) -> None:
        self.log = log

    def uuid4(self) -> SimpleNamespace:
        self.log.record("uuid4")
        return SimpleNamespace(hex="0f1e2d3c4b5a69788796a5b4c3d2e1f0")


class Made:
    """What a stand-in constructor returned: its ``repr`` is the call."""

    def __init__(self, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        self.args = args
        self.kwargs = kwargs
        parts = [shown(item) for item in args] + [
            f"{key}={shown(item)}" for key, item in kwargs.items()
        ]
        self.text = f"{name}({', '.join(parts)})"

    def __repr__(self) -> str:
        return self.text


def project(modules: Any) -> Any:
    return modules.settings.GcpProject(PROJECT_ID, PROJECT_NUMBER, "adc", False)


def bigquery_settings(modules: Any, mode: str = "sandbox") -> Any:
    return modules.settings.BigQuerySettings(project(modules), DATASET, "US", mode, 10_485_760)


def firestore_settings(modules: Any, database: str = DATABASE, location: str = LOCATION) -> Any:
    return modules.settings.FirestoreSettings(project(modules), database, location)


# Firestore: recording stand-ins for the client library, its client and one database.

OPERATIONS: dict[str, Callable[[Any, Any], bool]] = {
    "==": lambda value, expected: bool(value == expected),
    "!=": lambda value, expected: bool(value != expected),
    "<": lambda value, expected: bool(value < expected),
    "<=": lambda value, expected: bool(value <= expected),
    ">": lambda value, expected: bool(value > expected),
    ">=": lambda value, expected: bool(value >= expected),
    "in": lambda value, expected: value in expected,
    "not-in": lambda value, expected: value not in expected,
    "array-contains": lambda value, expected: isinstance(value, list) and expected in value,
    "array-contains-any": lambda value, expected: (
        isinstance(value, list) and any(item in value for item in expected)
    ),
}


class FirestoreServer:
    """The documents of one database, shared by every client that opens it."""

    def __init__(self) -> None:
        self.collections: dict[str, dict[str, dict[str, Any]]] = {}
        self.aggregates: list[Any] = []

    def put(
        self, path: str, identifier: str, data: Mapping[str, Any], *, merge: bool = False
    ) -> None:
        stored = self.collections.setdefault(path, {})
        base = stored.get(identifier, {}) if merge else {}
        stored[identifier] = {**copy.deepcopy(base), **copy.deepcopy(dict(data))}

    def find(self, path: str, identifier: str) -> dict[str, Any] | None:
        found = self.collections.get(path, {}).get(identifier)
        return None if found is None else copy.deepcopy(found)


class FsSnapshot:
    def __init__(self, path: str, identifier: str, data: dict[str, Any] | None) -> None:
        self.path = path
        self.id = identifier
        self.exists = data is not None
        self._data = data

    def __repr__(self) -> str:
        return f"<snapshot {self.path}/{self.id}>"

    def to_dict(self) -> dict[str, Any] | None:
        return copy.deepcopy(self._data)


class FirestoreClient:
    """A recording stand-in for ``firestore.Client``; ``Failures`` keys name the calls."""

    def __init__(self, log: Log, server: FirestoreServer, name: str, failures: Failures) -> None:
        self.log = log
        self.server = server
        self.name = name
        self.failures = failures

    def act(self, key: str, label: str, *args: Any, **kwargs: Any) -> None:
        self.log.record(f"{self.name}.{label}", *args, **kwargs)
        self.failures.check(key)

    def collection(self, *args: Any) -> FsQuery:
        self.act("collection", "collection", *args)
        return FsQuery(self, args[0])

    def collections(self) -> list[SimpleNamespace]:
        self.act("collections", "collections")
        return [SimpleNamespace(id=path) for path in self.server.collections if "/" not in path]

    def batch(self) -> FsWrites:
        self.act("batch", "batch")
        return FsWrites(self, "batch")

    def transaction(self) -> FsWrites:
        self.act("transaction", "transaction")
        return FsWrites(self, "transaction")

    def close(self) -> None:
        self.act("close", "close")


class FsWrites:
    """A write batch or a transaction: ``set`` writes are held until the commit."""

    def __init__(self, client: FirestoreClient, kind: str) -> None:
        self.client = client
        self.kind = kind
        self.writes: list[tuple[Any, dict[str, Any], bool]] = []

    def __repr__(self) -> str:
        return f"<{self.kind}>"

    def set(self, *args: Any, **kwargs: Any) -> None:
        self.client.act(f"{self.kind}.set", f"{self.kind}.set", *args, **kwargs)
        reference, data = args
        self.writes.append((reference, copy.deepcopy(dict(data)), bool(kwargs.get("merge"))))

    def commit(self) -> None:
        self.client.act(f"{self.kind}.commit", f"{self.kind}.commit")
        for reference, data, merge in self.writes:
            self.client.server.put(reference.path, reference.id, data, merge=merge)
        self.writes = []


class FsDocument:
    def __init__(self, client: FirestoreClient, path: str, identifier: str) -> None:
        self.client = client
        self.path = path
        self.id = identifier

    def __repr__(self) -> str:
        return f"<document {self.path}/{self.id}>"

    def get(self, *args: Any, **kwargs: Any) -> FsSnapshot:
        self.client.act("document.get", f"{self.path}/{self.id}.get", *args, **kwargs)
        return FsSnapshot(self.path, self.id, self.client.server.find(self.path, self.id))

    def create(self, *args: Any) -> None:
        self.client.act("create", f"{self.path}/{self.id}.create", *args)
        if self.client.server.find(self.path, self.id) is not None:
            name = f"projects/{PROJECT_ID}/databases/{DATABASE}/documents/{self.path}/{self.id}"
            raise api_error(
                "AlreadyExists", {"code": 409, "message": f"Document already exists: {name}"}
            )
        self.client.server.put(self.path, self.id, args[0])

    def delete(self) -> None:
        self.client.act("delete", f"{self.path}/{self.id}.delete")
        self.client.server.collections.get(self.path, {}).pop(self.id, None)


class FsQuery:
    """A collection reference, or a query on one; every step is recorded."""

    def __init__(
        self,
        client: FirestoreClient,
        path: str,
        filters: tuple[tuple[Any, ...], ...] = (),
        order: tuple[str, str] | None = None,
        after: FsSnapshot | None = None,
        limit: int | None = None,
    ) -> None:
        self.client = client
        self.path = path
        self.filters = filters
        self.order = order
        self.after = after
        self.count_limit = limit

    def __repr__(self) -> str:
        return f"<query {self.path}>"

    def _with(self, **changes: Any) -> FsQuery:
        values: dict[str, Any] = {
            "filters": self.filters,
            "order": self.order,
            "after": self.after,
            "limit": self.count_limit,
            **changes,
        }
        return FsQuery(self.client, self.path, **values)

    def document(self, *args: Any) -> FsDocument:
        self.client.act("document", f"{self.path}.document", *args)
        return FsDocument(self.client, self.path, args[0])

    def where(self, *args: Any, **kwargs: Any) -> FsQuery:
        self.client.act("where", f"{self.path}.where", *args, **kwargs)
        return self._with(filters=(*self.filters, kwargs["filter"].args))

    def order_by(self, *args: Any, **kwargs: Any) -> FsQuery:
        self.client.act("order_by", f"{self.path}.order_by", *args, **kwargs)
        return self._with(order=(args[0], kwargs.get("direction", "ASCENDING")))

    def start_after(self, *args: Any) -> FsQuery:
        self.client.act("start_after", f"{self.path}.start_after", *args)
        return self._with(after=args[0])

    def limit(self, *args: Any) -> FsQuery:
        self.client.act("limit", f"{self.path}.limit", *args)
        return self._with(limit=args[0])

    def matching(self) -> list[tuple[str, dict[str, Any]]]:
        items = sorted(self.client.server.collections.get(self.path, {}).items())
        for field_path, operator, expected in self.filters:
            items = [
                (key, data)
                for key, data in items
                if field_path in data and OPERATIONS[operator](data[field_path], expected)
            ]
        if self.order is not None:
            name, direction = self.order
            items = sorted(
                ((key, data) for key, data in items if name in data),
                key=lambda item: (item[1][name], item[0]),
                reverse=direction == "DESCENDING",
            )
        if self.after is not None:
            names = [key for key, _ in items]
            if self.after.id in names:
                items = items[names.index(self.after.id) + 1 :]
        if self.count_limit is not None:
            items = items[: self.count_limit]
        return [(key, copy.deepcopy(data)) for key, data in items]

    def get(self) -> list[FsSnapshot]:
        self.client.act("query.get", f"{self.path}.get")
        return [FsSnapshot(self.path, key, data) for key, data in self.matching()]

    def count(self, *args: Any, **kwargs: Any) -> FsAggregation:
        self.client.act("count", f"{self.path}.count", *args, **kwargs)
        return FsAggregation(self, "count", None)

    def sum(self, *args: Any, **kwargs: Any) -> FsAggregation:
        self.client.act("sum", f"{self.path}.sum", *args, **kwargs)
        return FsAggregation(self, "sum", args[0])

    def avg(self, *args: Any, **kwargs: Any) -> FsAggregation:
        self.client.act("avg", f"{self.path}.avg", *args, **kwargs)
        return FsAggregation(self, "avg", args[0])


class FsAggregation:
    """An aggregation query: a planned value from the server, else computed."""

    def __init__(self, query: FsQuery, operation: str, field_path: str | None) -> None:
        self.query = query
        self.operation = operation
        self.field_path = field_path

    def get(self) -> list[list[SimpleNamespace]]:
        query = self.query
        query.client.act("aggregate.get", f"{query.path}.{self.operation}.get")
        value: Any
        if query.client.server.aggregates:
            value = query.client.server.aggregates.pop(0)
        else:
            documents = [data for _, data in query.matching()]
            numbers = [
                data[str(self.field_path)]
                for data in documents
                if isinstance(data.get(str(self.field_path)), int | float)
                and not isinstance(data.get(str(self.field_path)), bool)
            ]
            if self.operation == "count":
                value = len(documents)
            elif self.operation == "sum":
                value = sum(numbers)
            else:
                value = sum(numbers) / len(numbers) if numbers else None
        return [[SimpleNamespace(alias="value", value=value)]]


class FirestoreModule:
    """google.cloud.firestore as the adapter uses it; constructors and decorators recorded."""

    def __init__(self, log: Log) -> None:
        self.log = log
        self.Query = SimpleNamespace(ASCENDING="ASCENDING", DESCENDING="DESCENDING")

    def Client(self, *args: Any, **kwargs: Any) -> Shown:
        self.log.record("firestore.Client", *args, **kwargs)
        return Shown("<firestore client>")

    def FieldFilter(self, *args: Any, **kwargs: Any) -> Made:
        return Made("FieldFilter", args, kwargs)

    def transactional(self, function: Callable[[Any], Any]) -> Callable[[Any], Any]:
        self.log.record("firestore.transactional", function)

        def run(transaction: Any) -> Any:
            result = function(transaction)
            transaction.commit()
            return result

        return run


def firestore_adapter(
    modules: Any,
    log: Log,
    server: FirestoreServer,
    *,
    name: str = "firestore",
    failures: Mapping[str, list[Plan | None]] | None = None,
    always: Mapping[str, Plan] | None = None,
    transport: Any = None,
    database: str = DATABASE,
    location: str = LOCATION,
) -> Any:
    client = FirestoreClient(log, server, name, Failures(failures, always))

    def factory(settings: Any, adc: Any) -> Any:
        log.record(f"{name}.client_factory", settings.database, adc)
        return client

    return modules.firestore.FirestoreAdapter(
        firestore_settings(modules, database, location),
        client_factory=factory,
        module=FirestoreModule(log),
        transport=transport,
    )


class Transport:
    """A recording REST transport: answers by URL fragment, in order, the last one repeating;
    an answer that is a ``str`` raises that Google error."""

    def __init__(self, log: Log, answers: Mapping[str, list[Any]]) -> None:
        self.log = log
        self.answers = {key: list(value) for key, value in answers.items()}

    def __call__(self, method: str, url: str, body: object) -> Any:
        self.log.record("transport", method, url, body)
        for fragment, queue in self.answers.items():
            if fragment in url:
                answer = queue.pop(0) if len(queue) > 1 else queue[0]
                if isinstance(answer, str):
                    raise api_error(answer, {})
                return answer
        return 404, {"error": {"status": "NOT_FOUND", "message": SECRET}}


# BigQuery: recording stand-ins for the client library, its clients and one dataset.


class BigQueryModule:
    """google.cloud.bigquery's classes as the adapter uses them; they keep their arguments."""

    def ScalarQueryParameter(self, *args: Any, **kwargs: Any) -> Made:
        return Made("ScalarQueryParameter", args, kwargs)

    def QueryJobConfig(self, *args: Any, **kwargs: Any) -> Made:
        return Made("QueryJobConfig", args, kwargs)

    def LoadJobConfig(self, *args: Any, **kwargs: Any) -> Made:
        return Made("LoadJobConfig", args, kwargs)

    def SchemaField(self, *args: Any, **kwargs: Any) -> Made:
        return Made("SchemaField", args, kwargs)


class Row:
    def __init__(self, values: tuple[object, ...]) -> None:
        self._values = values

    def values(self) -> tuple[object, ...]:
        return self._values


class Rows:
    def __init__(self, columns: tuple[str, ...], rows: tuple[tuple[object, ...], ...]) -> None:
        self.schema = [SimpleNamespace(name=name) for name in columns]
        self._rows = [Row(row) for row in rows]

    def __iter__(self) -> Iterator[Row]:
        return iter(self._rows)


class ArrowTable:
    def __init__(self, num_rows: int, num_columns: int) -> None:
        self.num_rows = num_rows
        self.num_columns = num_columns

    def __repr__(self) -> str:
        return f"<arrow table {self.num_rows}x{self.num_columns}>"


class Job:
    """A query job; ``answer`` sets what the statement reports and how its result fails."""

    def __init__(
        self, log: Log, client: str, job_id: str, dry_run: bool, answer: Mapping[str, Any]
    ) -> None:
        self.log = log
        self.client = client
        self.job_id = job_id
        self.location = "US"
        self.state = "DONE"
        self.statement_type = answer.get("statement_type", "SELECT")
        self.total_bytes_processed = answer.get("bytes_processed", 0)
        self.total_bytes_billed = None if dry_run else answer.get("bytes_billed", 10_485_760)
        self.cache_hit = False
        self.slot_millis = None if dry_run else 42
        self.created = NOW
        self.ended = NOW + timedelta(milliseconds=1250)
        self.referenced_tables: list[Any] = []
        self.columns: tuple[str, ...] = answer.get("columns", ("f0_",))
        self.rows: tuple[tuple[object, ...], ...] = answer.get("rows", ((1,),))
        self.arrow = answer.get("arrow")
        self.failures = Failures(answer.get("failures"))

    def __repr__(self) -> str:
        return f"<job {self.job_id}>"

    def result(self, **kwargs: Any) -> Rows:
        self.log.record(f"{self.client}.{self.job_id}.result", **kwargs)
        self.failures.check("result")
        limit = kwargs.get("max_results")
        return Rows(self.columns, self.rows if limit is None else self.rows[:limit])

    def to_arrow(self, **kwargs: Any) -> Any:
        self.log.record(f"{self.client}.{self.job_id}.to_arrow", **kwargs)
        return self.arrow or ArrowTable(len(self.rows), len(self.columns))


class LoadJob:
    def __init__(self, log: Log, client: str, job_id: str, rows: int) -> None:
        self.log = log
        self.client = client
        self.job_id = job_id
        self.location = "US"
        self.state = "DONE"
        self.output_rows = rows
        self.created = NOW
        self.ended = NOW + timedelta(seconds=2)
        self.error_result = None

    def result(self, **kwargs: Any) -> LoadJob:
        self.log.record(f"{self.client}.{self.job_id}.result", **kwargs)
        return self


class Table:
    def __init__(self, table_id: str, **attributes: Any) -> None:
        self.table_id = table_id
        self.reference = f"{PROJECT_ID}.{DATASET}.{table_id}"
        self.table_type = "TABLE"
        self.num_rows: int | None = None
        self.num_bytes: object = None
        self.expires: datetime | None = None
        self.created: datetime | None = None
        self.labels: dict[str, str] = {}
        self.description: str | None = None
        self.schema: list[Any] = []
        self.rows: list[tuple[object, ...]] = []
        for name, value in attributes.items():
            setattr(self, name, value)

    def __repr__(self) -> str:
        return f"<table {self.table_id} labels={self.labels!r} description={self.description!r}>"


def field(name: str, field_type: str, mode: str | None) -> SimpleNamespace:
    return SimpleNamespace(name=name, field_type=field_type, mode=mode)


VERIFY_SQL = re.compile(
    r"SELECT COUNT\(\*\), COUNT\(DISTINCT TO_JSON_STRING\(STRUCT\((?P<keys>[^)]*)\)\)\), "
    r"(?P<nulls>.*) FROM `(?P<table>[^`]+)`"
)


class BigQueryServer:
    """One dataset's tables and jobs, shared by every client that opens it."""

    def __init__(self) -> None:
        self.location = "US"
        self.expiration_ms: object = 5_184_000_000
        self.tables: dict[str, Table] = {}
        self.answers: dict[str, dict[str, Any]] = {}
        self.dry_run_bytes = 0
        self.jobs: list[Any] = []
        self.numbers = 0
        self.load_rows: tuple[tuple[object, ...], ...] = ()
        self.load_bytes = 4096
        self.expiry: timedelta | None = timedelta(days=60)
        self.after_load: Callable[[dict[str, Table], Table], None] | None = None

    def answer(self, sql: str) -> dict[str, Any]:
        """The planned answer for a fragment of ``sql``; the verification query is computed."""
        for fragment, answer in self.answers.items():
            if fragment in sql:
                return {"bytes_processed": self.dry_run_bytes, **answer}
        match = VERIFY_SQL.fullmatch(sql)
        table = None if match is None else self.tables.get(match["table"].rsplit(".", 1)[-1])
        if match is None or table is None:
            return {"bytes_processed": self.dry_run_bytes}
        names = [item.name for item in table.schema]
        keys = [names.index(name) for name in re.findall(r"`([^`]+)`", match["keys"])]
        nulls = [
            names.index(name)
            for name in re.findall(r"COUNTIF\(`([^`]+)` IS NULL\)", match["nulls"])
        ]
        distinct = len({tuple(row[index] for index in keys) for row in table.rows})
        counts = [sum(1 for row in table.rows if row[index] is None) for index in nulls]
        return {
            "bytes_processed": self.dry_run_bytes,
            "columns": tuple(f"f{index}_" for index in range(2 + len(nulls))),
            "rows": ((len(table.rows), distinct, *counts),),
        }


class BigQueryClient:
    """A recording stand-in for ``bigquery.Client``; ``Failures`` keys name the calls."""

    def __init__(self, log: Log, server: BigQueryServer, name: str, failures: Failures) -> None:
        self.log = log
        self.server = server
        self.name = name
        self.failures = failures

    def act(self, key: str, label: str, *args: Any, **kwargs: Any) -> None:
        self.log.record(f"{self.name}.{label}", *args, **kwargs)
        self.failures.check(key)

    def query(self, *args: Any, **kwargs: Any) -> Job:
        self.act("query", "query", *args, **kwargs)
        dry_run = bool(kwargs["job_config"].kwargs["dry_run"])
        self.server.numbers += 1
        job_id = f"job-{self.server.numbers}"
        return Job(self.log, self.name, job_id, dry_run, self.server.answer(args[0]))

    def get_dataset(self, *args: Any) -> SimpleNamespace:
        self.act("get_dataset", "get_dataset", *args)
        return SimpleNamespace(
            location=self.server.location,
            default_table_expiration_ms=self.server.expiration_ms,
            created=CREATED - timedelta(days=30),
        )

    def list_tables(self, *args: Any) -> list[SimpleNamespace]:
        self.act("list_tables", "list_tables", *args)
        return [SimpleNamespace(reference=table.reference) for table in self.server.tables.values()]

    def get_table(self, *args: Any) -> Table:
        self.act("get_table", "get_table", *args)
        name = str(args[0]).rsplit(".", 1)[-1]
        if name not in self.server.tables:
            raise api_error("NotFound", {"code": 404, "message": f"Not found: Table {args[0]}"})
        return self.server.tables[name]

    def load_table_from_file(self, *args: Any, **kwargs: Any) -> LoadJob:
        self.act("load", "load_table_from_file", *args, **kwargs)
        name = str(args[1]).rsplit(".", 1)[-1]
        schema = kwargs["job_config"].kwargs["schema"]
        rows = list(self.server.load_rows)
        table = Table(
            name,
            schema=[field(item.args[0], item.args[1], item.kwargs.get("mode")) for item in schema],
            rows=rows,
            num_rows=len(rows),
            num_bytes=self.server.load_bytes,
            created=CREATED,
            expires=None if self.server.expiry is None else CREATED + self.server.expiry,
        )
        self.server.tables[name] = table
        if self.server.after_load is not None:
            self.server.after_load(self.server.tables, table)
        self.server.numbers += 1
        return LoadJob(self.log, self.name, f"load-{self.server.numbers}", len(rows))

    def list_rows(self, *args: Any, **kwargs: Any) -> list[Row]:
        self.act("list_rows", "list_rows", *args, **kwargs)
        table = args[0]
        names = [item.name for item in table.schema]
        indexes = [names.index(item.name) for item in kwargs["selected_fields"]]
        rows = table.rows[: kwargs["max_results"]]
        return [Row(tuple(row[index] for index in indexes)) for row in rows]

    def update_table(self, *args: Any) -> Any:
        self.act("update_table", "update_table", *args)
        return args[0]

    def list_jobs(self, **kwargs: Any) -> list[Any]:
        self.act("list_jobs", "list_jobs", **kwargs)
        return self.server.jobs[: kwargs["max_results"]]

    def close(self) -> None:
        self.act("close", "close")


def bigquery_adapter(
    modules: Any,
    log: Log,
    server: BigQueryServer,
    *,
    name: str = "bigquery",
    failures: Mapping[str, list[Plan | None]] | None = None,
    always: Mapping[str, Plan] | None = None,
    mode: str = "sandbox",
) -> Any:
    client = BigQueryClient(log, server, name, Failures(failures, always))

    def factory(settings: Any, adc: Any) -> Any:
        log.record(f"{name}.client_factory", settings.dataset_ref, adc)
        return client

    return modules.bigquery.BigQueryAdapter(
        bigquery_settings(modules, mode), client_factory=factory, module=BigQueryModule()
    )


class Arrow:
    """pyarrow as ``parquet_bytes`` uses it: type factories, arrays and tables, recorded."""

    def __init__(self, log: Log) -> None:
        self.log = log
        self.Table = SimpleNamespace(from_arrays=self.from_arrays)

    def _type(self, name: str, *args: Any) -> Shown:
        self.log.record(f"pa.{name}", *args)
        return Shown(f"pa.{name}({', '.join(repr(item) for item in args)})")

    def string(self) -> Shown:
        return self._type("string")

    def int64(self) -> Shown:
        return self._type("int64")

    def float64(self) -> Shown:
        return self._type("float64")

    def bool_(self) -> Shown:
        return self._type("bool_")

    def date32(self) -> Shown:
        return self._type("date32")

    def timestamp(self, *args: Any) -> Shown:
        return self._type("timestamp", *args)

    def array(self, *args: Any, **kwargs: Any) -> Shown:
        self.log.record("pa.array", *args, **kwargs)
        return Shown(f"<{kwargs['type']!r} array of {len(args[0])}>")

    def from_arrays(self, *args: Any, **kwargs: Any) -> Shown:
        self.log.record("pa.Table.from_arrays", *args, **kwargs)
        return Shown(f"<arrow table {kwargs['names']!r}>")


class Parquet:
    """pyarrow.parquet's ``write_table``: recorded, and writes fixed bytes."""

    def __init__(self, log: Log) -> None:
        self.log = log

    def write_table(self, *args: Any, **kwargs: Any) -> None:
        self.log.record("pq.write_table", *args, **kwargs)
        digest = hashlib.sha256(repr(args[0]).encode("utf-8")).hexdigest()[:16]
        args[1].write(f"PAR1 {digest} PAR1".encode())


def bigquery_provider(model: Any) -> Any:
    """A provider equal to the documented BigQuery Sandbox profile, in ``model``'s classes."""
    capability, evidence, quota = model.Capability, model.Evidence, model.Quota
    return model.Provider(
        provider_id="bigquery",
        supplier="Google Cloud",
        service="BigQuery",
        plan="BigQuery Sandbox",
        env_file=None,
        capabilities={
            capability.RELATIONAL_SQL: evidence.DOCUMENTED,
            capability.COLUMNAR_ANALYTICS: evidence.DOCUMENTED,
            capability.JSON_DOCUMENTS: evidence.DOCUMENTED,
            capability.FULL_TEXT_SEARCH: evidence.DOCUMENTED,
            capability.TRANSACTIONS: evidence.UNSUPPORTED,
            capability.ICEBERG_TABLES: evidence.UNSUPPORTED,
            capability.DOCUMENT_STORE: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "storage-lifetime",
                10 * model.GIB,
                "bytes",
                "lifetime",
                "project",
                SANDBOX_DOCS,
                "A lifetime Sandbox allowance: deleting or expiring data does not refund it.",
            ),
            quota(
                "query-bytes",
                1 << 40,
                "bytes",
                "month",
                "project",
                SANDBOX_DOCS,
                "1 TiB of processed query data per month; at least 10 MiB per table per query.",
            ),
        ),
        spending_guard="",
        docs=SANDBOX_DOCS,
        category="analytical",
        engine="bigquery",
        status=model.ProviderStatus.INACTIVE,
    )


def firestore_provider(model: Any) -> Any:
    """A provider equal to the documented Firestore free-quota profile, in ``model``'s classes."""
    capability, evidence, quota = model.Capability, model.Evidence, model.Quota
    daily = "Resets at midnight Pacific time."
    return model.Provider(
        provider_id="firestore",
        supplier="Google Cloud",
        service="Firestore Native database",
        plan="Free quota, Standard edition",
        env_file=None,
        capabilities={
            capability.DOCUMENT_STORE: evidence.DOCUMENTED,
            capability.JSON_DOCUMENTS: evidence.DOCUMENTED,
            capability.TRANSACTIONS: evidence.DOCUMENTED,
            capability.CHANGE_STREAMS: evidence.DOCUMENTED,
            capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
            capability.FULL_TEXT_SEARCH: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "storage",
                1 * model.GIB,
                "bytes",
                "instant",
                "database",
                FIRESTORE_PRICING,
                "Documents plus index entries.",
            ),
            quota(
                "document-reads",
                50_000,
                "operations",
                "day-pacific",
                "project",
                FIRESTORE_PRICING,
                "Resets at midnight Pacific time; every query costs at least one read.",
            ),
            quota(
                "document-writes",
                20_000,
                "operations",
                "day-pacific",
                "project",
                FIRESTORE_PRICING,
                daily,
            ),
            quota(
                "document-deletes",
                20_000,
                "operations",
                "day-pacific",
                "project",
                FIRESTORE_PRICING,
                daily,
            ),
            quota(
                "outbound-transfer", 10 * model.GIB, "bytes", "month", "project", FIRESTORE_PRICING
            ),
        ),
        spending_guard="",
        docs=FIRESTORE_PRICING,
        category="document",
        engine="firestore",
        status=model.ProviderStatus.INACTIVE,
    )


def deployed(model: Any, provider: Any, verified: tuple[Any, ...]) -> Any:
    """``provider`` as a deployment registers it: probes verified ``verified``; operational."""
    evidence = {**provider.capabilities, **dict.fromkeys(verified, model.Evidence.VERIFIED)}
    return dataclasses.replace(
        provider, capabilities=evidence, status=model.ProviderStatus.OPERATIONAL
    )


SCENARIOS: dict[str, Callable[[Any, Register], dict[str, Any]]] = {}


def scenario(
    function: Callable[[Any, Register], dict[str, Any]],
) -> Callable[[Any, Register], dict[str, Any]]:
    SCENARIOS[function.__name__] = function
    return function


# Firestore: document IDs, sizes, pages, clients, the database, reads, writes and failures.


def nest(depth: int) -> Any:
    value: Any = 1
    for _ in range(depth):
        value = [value]
    return value


IDENTIFIERS: list[Any] = [
    '["PRT",2020]',
    '["NY.GDP",2021]',
    "plain",
    "ünïcode/slash",
    7,
    None,
    ["PRT", 2020],
    ("PRT", 2020),
]
SIZED_VALUES: list[tuple[str, Any]] = [
    ("none", None),
    ("true", True),
    ("zero", 0),
    ("int64 max", (1 << 63) - 1),
    ("int64 min", -(1 << 63)),
    ("int64 overflow", 1 << 63),
    ("int64 underflow", -(1 << 63) - 1),
    ("float", 1.5),
    ("nan", float("nan")),
    ("infinity", float("-inf")),
    ("datetime", datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)),
    ("date", date(2026, 1, 2)),
    ("text", "abc"),
    ("unicode", "ünïcode"),
    ("empty text", ""),
    ("bytes", b"\x00\xff\x10"),
    ("map", {"a": 1, "bb": "x", "c": None, 4: True}),
    ("list", [1, "a", None]),
    ("tuple", (1.0, True)),
    ("nested 20", nest(20)),
    ("nested 21", nest(21)),
    ("map nested 21", {"a": nest(20)}),
    ("decimal", Decimal("1.5")),
    ("set", {1}),
]
SIZED_DOCUMENTS: list[tuple[str, dict[str, Any]]] = [
    ("a" * 64, {"_id": '["PRT",2020]', "value": 1.5, "tags": ["x"]}),
    ("b", {}),
    ("c", {"__name__": 1}),
    ("d", {"__": 1}),
    ("e", {"__partial": 1, "partial__": 2}),
    ("f", {"nested": {"__name__": 1}}),
]
STORED_DOCUMENTS: list[dict[str, Any]] = [
    {"_id": '["PRT",2020]', "country": "PRT", "year": 2020, "value": 1.25},
    {"_id": '["PRT",2021]', "country": "PRT", "year": 2021, "value": None},
    {"_id": '["ESP",2020]', "country": "ESP", "year": 2020, "nested": {"a": [1, 2]}},
]
PAGES: list[tuple[str, tuple[tuple[str, dict[str, Any]], ...], str | None]] = [
    ("empty", (), None),
    (
        "values",
        (
            (
                "a",
                {
                    "at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
                    "day": date(2026, 1, 2),
                    "raw": b"\x00\xff",
                    "map": {1: date(2026, 1, 3), "list": [b"\x01", (2, 3)]},
                    "plain": [1.5, None, True, "ü"],
                },
            ),
            ("b", {}),
        ),
        "b",
    ),
]


def page(firestore: Any, entries: Any, next_after: str | None) -> Any:
    return firestore.Page(entries, next_after).describe()


@scenario
def firestore_values(modules: Any, register: Register) -> dict[str, Any]:
    """Document IDs, Firestore's size rules, pages and the module's limits (no client)."""
    firestore = modules.firestore
    ids, sizes, documents, pages = Log(), Log(), Log(), Log()
    for identifier in IDENTIFIERS:
        ids.step(shown(identifier), partial(firestore.document_id, identifier))
    for label, value in SIZED_VALUES:
        sizes.step(label, partial(firestore.value_size, value))
    for identifier, data in SIZED_DOCUMENTS:
        size = partial(firestore.document_size, COLLECTION, identifier, data)
        documents.step(f"document_size {shown(data)}", size)
    documents.step("name_size", partial(firestore.name_size, COLLECTION, "a" * 64))
    documents.step("name_size unicode", partial(firestore.name_size, "ü", "é"))
    stored = partial(firestore.estimated_storage, COLLECTION, STORED_DOCUMENTS)
    documents.step("estimated_storage", stored)
    documents.step("estimated_storage none", partial(firestore.estimated_storage, COLLECTION, []))
    lacking = partial(firestore.estimated_storage, COLLECTION, [{"n": 1}])
    documents.step("estimated_storage without _id", lacking)
    for label, entries, next_after in PAGES:
        pages.step(label, partial(page, firestore, entries, next_after))
    cause = firestore.GcpError(
        "batch write", "permission denied", status=403, reason="accessDenied"
    )
    limits = {
        "CONTRACTS": firestore.CONTRACTS,
        "LEDGER": firestore.LEDGER,
        "MAX_BATCH": firestore.MAX_BATCH,
        "MAX_READ": firestore.MAX_READ,
        "MAX_DOCUMENT_BYTES": firestore.MAX_DOCUMENT_BYTES,
        "MAX_DEPTH": firestore.MAX_DEPTH,
        "DATABASE_URL": firestore.DATABASE_URL,
        "OPERATORS": sorted(firestore.OPERATORS),
        "AGGREGATIONS": sorted(firestore.AGGREGATIONS),
        "schema_enforcement": firestore.FirestoreAdapter.schema_enforcement,
    }
    return {
        "document ids": ids.lines,
        "value sizes": sizes.lines,
        "document sizes": documents.lines,
        "pages": pages.lines,
        "limits": [shown(limits)],
        "errors": [
            failure(firestore.PartialWriteError(2, 5, cause)),
            failure(firestore.PartialWriteError(0, 1, firestore.GcpError("batch write", "x"))),
            shown(kinds(firestore.PartialWriteError)),
            shown(kinds(firestore.DocumentRejectedError)),
        ],
    }


FACTORY_FAILURES: list[Plan] = [
    ("DefaultCredentialsError", {}),
    ("RefreshError", {}),
    ("TransportError", {}),
    ("ValueError", {}),
]


def failing_factory(log: Log, plan: Plan) -> Callable[[Any, Any], Any]:
    def factory(settings: Any, adc: Any) -> Any:
        log.record("client_factory", settings.database, adc)
        raise api_error(*plan)

    return factory


def closed_on_exit(modules: Any, log: Log) -> str:
    with firestore_adapter(modules, log, FirestoreServer(), name="managed") as adapter:
        assert adapter.client is not None
    return "closed on exit"


@scenario
def firestore_clients(modules: Any, register: Register) -> dict[str, Any]:
    """The library imported on first use, the client built by default, and closing it."""
    firestore = modules.firestore
    result: dict[str, Any] = {}
    log = Log()
    library = {"google.cloud.firestore": FirestoreModule(log)}
    adc = SimpleNamespace(credentials=Shown("<adc credentials>"))
    with patched(firestore, "import_module", importer(log, library)):
        log.step(
            "default_client", partial(firestore.default_client, firestore_settings(modules), None)
        )
        named = firestore_settings(modules, "example-db", "nam7")
        log.step("default_client with ADC", partial(firestore.default_client, named, adc))
        adapter = firestore.FirestoreAdapter(firestore_settings(modules), adc=adc)
        log.step("module", partial(getattr, adapter, "module"))
        log.step("module again", partial(getattr, adapter, "module"))
        log.step("client", partial(getattr, adapter, "client"))
        log.step("close", adapter.close)
    result["installed"] = log.take()
    with patched(firestore, "import_module", importer(log, None)):
        log.step(
            "default_client", partial(firestore.default_client, firestore_settings(modules), None)
        )
        adapter = firestore.FirestoreAdapter(firestore_settings(modules))
        log.step("module", partial(getattr, adapter, "module"))
        log.step("client", partial(getattr, adapter, "client"))
    result["not installed"] = log.take()
    for plan in FACTORY_FAILURES:
        adapter = firestore.FirestoreAdapter(
            firestore_settings(modules), client_factory=failing_factory(log, plan)
        )
        log.step(plan[0], partial(getattr, adapter, "client"))
    result["client factory failures"] = log.take()
    adapter = firestore_adapter(modules, log, FirestoreServer())
    log.step("close before use", adapter.close)
    log.step("open", partial(getattr, adapter, "client"))
    log.step("close", adapter.close)
    log.step("close again", adapter.close)
    failing = firestore_adapter(
        modules, log, FirestoreServer(), name="failing", failures={"close": [UNAVAILABLE]}
    )
    log.step("open failing", partial(getattr, failing, "client"))
    log.step("close failing", failing.close)
    log.step("close failing again", failing.close)
    log.step("context manager", partial(closed_on_exit, modules, log))
    plain = firestore.FirestoreAdapter(
        firestore_settings(modules), client_factory=lambda settings, adc: Shown("<no close>")
    )
    log.step("open a client without close", partial(getattr, plain, "client"))
    log.step("close a client without close", plain.close)
    result["close"] = log.take()
    return result


NATIVE = (
    200,
    {
        "name": f"projects/{PROJECT_ID}/databases/{DATABASE}",
        "uid": "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0",
        "locationId": LOCATION,
        "type": "FIRESTORE_NATIVE",
        "concurrencyMode": "PESSIMISTIC",
        "databaseEdition": "STANDARD",
        "freeTier": True,
        "deleteProtectionState": "DELETE_PROTECTION_DISABLED",
        "pointInTimeRecoveryEnablement": "POINT_IN_TIME_RECOVERY_DISABLED",
    },
)
DATABASE_ANSWERS: dict[str, Any] = {
    "native": NATIVE,
    "point-in-time recovery": (
        200,
        {**NATIVE[1], "pointInTimeRecoveryEnablement": "POINT_IN_TIME_RECOVERY_ENABLED"},
    ),
    "minimal": (200, {"type": "FIRESTORE_NATIVE", "locationId": LOCATION}),
    "datastore mode": (200, {"type": "DATASTORE_MODE", "locationId": LOCATION}),
    "other location": (200, {"type": "FIRESTORE_NATIVE", "locationId": "nam7"}),
    "no type": (200, {"locationId": LOCATION}),
    "permission denied": (
        403,
        {
            "error": {
                "code": 403,
                "status": "PERMISSION_DENIED",
                "message": f"Missing permission datastore.databases.getMetadata. {SECRET}",
                "details": [{"reason": "IAM_PERMISSION_DENIED"}],
            }
        },
    ),
    "api disabled": (
        403,
        {
            "error": {
                "status": "PERMISSION_DENIED",
                "message": f"Cloud Firestore API has not been used in project {PROJECT_NUMBER} "
                f"before or it is disabled. {SECRET}",
                "details": [{"reason": "SERVICE_DISABLED"}],
            }
        },
    ),
    "not found": (404, {"error": {"status": "NOT_FOUND", "message": SECRET}}),
    "server error": (500, {}),
    "transport failure": "TransportError",
}


@scenario
def firestore_database(modules: Any, register: Register) -> dict[str, Any]:
    """The database's metadata through the Admin API: the URL, the checks, the report."""
    result: dict[str, Any] = {}
    for case, answer in DATABASE_ANSWERS.items():
        log = Log()
        transport = Transport(log, {"databases/": [answer]})
        adapter = firestore_adapter(modules, log, FirestoreServer(), transport=transport)
        log.step("database", adapter.database)
        result[case] = log.lines
    log = Log()
    for database in ("example-db", "example/db", "example db"):
        transport = Transport(log, {"databases/": [NATIVE]})
        adapter = firestore_adapter(
            modules, log, FirestoreServer(), transport=transport, database=database
        )
        log.step(database, adapter.database)
    adapter = firestore_adapter(modules, log, FirestoreServer())
    log.step("no transport", adapter.database)
    result["databases"] = log.lines
    return result


def stock(server: FirestoreServer) -> None:
    for index, name in enumerate(["a", "b", "c", "d", "e"]):
        server.put(
            COLLECTION,
            name,
            {
                "n": index,
                "tags": ["x", "y"] if index % 2 else ["y"],
                "nested": {"k": index, "list": [index, {"deep": True}]},
                "label": f"item {index}",
            },
        )


def page_text(found: Any) -> str:
    return shown(found.describe())


QUERIES: list[tuple[str, dict[str, Any]]] = [
    ("everything", {}),
    ("first page", {"limit": 2}),
    ("last page", {"limit": 5}),
    ("descending", {"filters": [("n", ">=", 2)], "order_by": "n", "descending": True, "limit": 2}),
    ("ascending", {"order_by": "label"}),
    ("after a cursor", {"order_by": "n", "limit": 2, "after": "b"}),
    ("after a missing cursor", {"after": "zz"}),
    ("unsupported operator", {"filters": [("n", "=~", 1)]}),
    ("limit 0", {"limit": 0}),
    ("limit 1000", {"limit": 1000}),
    ("limit 1001", {"limit": 1001}),
    ("==", {"filters": [("n", "==", 2)]}),
    ("!=", {"filters": [("n", "!=", 2)]}),
    ("<", {"filters": [("n", "<", 2)]}),
    ("<=", {"filters": [("n", "<=", 2)]}),
    (">", {"filters": [("n", ">", 2)]}),
    ("in", {"filters": [("n", "in", [1, 3])]}),
    ("not-in", {"filters": [("n", "not-in", [1, 3])]}),
    ("array-contains", {"filters": [("tags", "array-contains", "x")]}),
    ("array-contains-any", {"filters": [("tags", "array-contains-any", ["x", "z"])]}),
    ("two filters", {"filters": [("n", ">", 0), ("n", "<", 4)], "order_by": "n"}),
]
AGGREGATES: list[tuple[str, str, str | None, list[tuple[str, str, object]]]] = [
    ("count", "count", None, []),
    ("count filtered", "count", None, [("n", ">", 2)]),
    ("sum", "sum", "n", []),
    ("avg", "avg", "n", []),
    ("avg filtered", "avg", "n", [("tags", "array-contains", "x")]),
    ("avg of nothing", "avg", "n", [("n", ">", 10)]),
    ("sum of a missing field", "sum", "missing", []),
    ("sum without a field", "sum", None, []),
    ("avg with an empty field", "avg", "", []),
    ("max", "max", "n", []),
    ("count with a bad operator", "count", None, [("n", "like", 1)]),
]


@scenario
def firestore_reads(modules: Any, register: Register) -> dict[str, Any]:
    """Bounded reads: health, collections, documents, queries, aggregations and contracts."""
    firestore = modules.firestore
    result: dict[str, Any] = {}
    log = Log()
    server = FirestoreServer()
    stock(server)
    adapter = firestore_adapter(modules, log, server)
    with patched(firestore, "time", Time()):
        log.step("health, empty ledger", adapter.health)
        server.put(firestore.LEDGER, "entry", {"_id": "entry", "dataset_id": "example.episodes"})
        log.step("health", adapter.health)
    result["health"] = log.take()
    server.put("dpl_probes/run/items", "item-0", {"n": 0})
    log.step("collection_names", adapter.collection_names)
    result["collections"] = log.take()
    log.step("get", partial(adapter.get, COLLECTION, "b"))
    log.step("get missing", partial(adapter.get, COLLECTION, "zz"))
    server.put(COLLECTION, "empty", {})
    log.step("get empty", partial(adapter.get, COLLECTION, "empty"))
    server.collections[COLLECTION].pop("empty")
    result["get"] = log.take()
    for label, options in QUERIES:
        log.step(label, partial(adapter.query, COLLECTION, **options), render=page_text)
    result["queries"] = log.take()
    for label, operation, field_path, filters in AGGREGATES:
        aggregate = partial(adapter.aggregate, COLLECTION, operation, field_path, filters=filters)
        log.step(label, aggregate)
    result["aggregations"] = log.take()
    for value in (5, 0.0, 3.0, 2.5, -1, True, "3", None):
        server.aggregates.append(value)
        log.step(f"count {value!r}", partial(adapter.count, COLLECTION))
    result["counts"] = log.take()
    for document in STORED_DOCUMENTS:
        server.put("example_published", firestore.document_id(document["_id"]), document)
    log.step("documents", partial(adapter.documents, COLLECTION))
    log.step("documents limit 2", partial(adapter.documents, COLLECTION, 2))
    log.step("documents limit 0", partial(adapter.documents, COLLECTION, 0))
    log.step("documents limit 1001", partial(adapter.documents, COLLECTION, 1001))
    log.step("read_all", partial(adapter.read_all, "example_published", 10))
    log.step("read_all limit 1", partial(adapter.read_all, "example_published", 1))
    log.step("read_all mismatched", partial(adapter.read_all, COLLECTION, 10))
    log.step("ledger", adapter.ledger)
    log.step("ledger limit 1", partial(adapter.ledger, 1))
    log.step("ledger_get", partial(adapter.ledger_get, "entry"))
    log.step("ledger_get missing", partial(adapter.ledger_get, "missing"))
    result["documents"] = log.take()
    contracts = firestore.CONTRACTS
    server.put(contracts, "mapping", {"schema_json": '{"type": "object", "required": ["_id"]}'})
    server.put(contracts, "null", {"schema_json": "null"})
    server.put(contracts, "list", {"schema_json": "[1, 2]"})
    server.put(contracts, "absent", {"collection": "absent"})
    log.step("collection_exists", partial(adapter.collection_exists, COLLECTION))
    log.step("collection_exists empty", partial(adapter.collection_exists, "example_empty"))
    for name in ("mapping", "null", "list", "absent", "missing"):
        log.step(f"validator {name}", partial(adapter.validator, name))
    server.put(contracts, "broken", {"schema_json": "{not json"})
    log.step("validator broken", partial(adapter.validator, "broken"))
    result["contracts"] = log.take()
    return result


SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["_id", "country", "year"],
    "properties": {"year": {"type": "integer"}, "_id": {"type": "string"}},
}
YEARS: list[dict[str, Any]] = [
    {"_id": f'["PRT",{year}]', "country": "PRT", "year": year, "value": year / 8}
    for year in range(2020, 2025)
]

BATCH_FAILURES: list[tuple[str, list[Plan | None]]] = [
    ("second batch fails", [None, FORBIDDEN]),
    ("first batch fails", [EXHAUSTED]),
    ("last batch fails", [None, None, UNAVAILABLE]),
]
TRANSACTION_FAILURES: list[tuple[str, dict[str, list[Plan | None]]]] = [
    ("commit fails", {"transaction.commit": [UNAVAILABLE]}),
    ("read fails", {"document.get": [DENIED]}),
    ("transaction refused", {"transaction": [FORBIDDEN]}),
]


@scenario
def firestore_writes(modules: Any, register: Register) -> dict[str, Any]:
    """Contracts, document checks, batched upserts, creates, the ledger and transactions."""
    firestore = modules.firestore
    result: dict[str, Any] = {}
    log = Log()
    server = FirestoreServer()
    adapter = firestore_adapter(modules, log, server)
    log.step("ensure_collection new", partial(adapter.ensure_collection, COLLECTION, SCHEMA))
    log.step("ensure_collection same", partial(adapter.ensure_collection, COLLECTION, dict(SCHEMA)))
    changed = {**SCHEMA, "required": ["_id"]}
    log.step("ensure_collection changed", partial(adapter.ensure_collection, COLLECTION, changed))
    log.step("validator", partial(adapter.validator, COLLECTION))
    result["contracts"] = [*log.take(), shown(server.collections)]
    log.step("check_document", partial(adapter.check_document, COLLECTION, YEARS[0]))
    log.step("check_document without _id", partial(adapter.check_document, COLLECTION, {"n": 1}))
    large = {"_id": "large", "blob": "a" * firestore.MAX_DOCUMENT_BYTES}
    log.step("check_document too large", partial(adapter.check_document, COLLECTION, large))
    limit = {"_id": "x", "blob": "a" * (firestore.MAX_DOCUMENT_BYTES - 200)}
    log.step("check_document near the limit", partial(adapter.check_document, COLLECTION, limit))
    result["documents"] = log.take()
    server = FirestoreServer()
    adapter = firestore_adapter(modules, log, server)
    log.step("upsert batch size 0", partial(adapter.upsert, COLLECTION, YEARS, 0))
    log.step("upsert batch size 501", partial(adapter.upsert, COLLECTION, YEARS, 501))
    log.step("upsert batches of 2", partial(adapter.upsert, COLLECTION, YEARS, 2))
    log.step("upsert again", partial(adapter.upsert, COLLECTION, YEARS, 500))
    log.step("upsert nothing", partial(adapter.upsert, COLLECTION, [], 1))
    lacking = [*YEARS, {"year": 1}]
    log.step("upsert a document without _id", partial(adapter.upsert, COLLECTION, lacking, 2))
    result["upserts"] = [*log.take(), shown(server.collections)]
    for label, plans in BATCH_FAILURES:
        failing = firestore_adapter(
            modules, log, FirestoreServer(), failures={"batch.commit": list(plans)}
        )
        log.step(label, partial(failing.upsert, COLLECTION, YEARS, 2))
    result["partial writes"] = log.take()
    server = FirestoreServer()
    adapter = firestore_adapter(modules, log, server)
    log.step("create", partial(adapter.create, COLLECTION, "doc-1", {"n": 1}))
    log.step("create again", partial(adapter.create, COLLECTION, "doc-1", {"n": 2}))
    log.step("create with a slash", partial(adapter.create, COLLECTION, "a/b", {"n": 1}))
    log.step("create without an ID", partial(adapter.create, COLLECTION, "", {"n": 1}))
    log.step(
        "create too large", partial(adapter.create, COLLECTION, "big", {"blob": large["blob"]})
    )
    log.step("create reserved", partial(adapter.create, COLLECTION, "r", {"__name__": 1}))
    log.step("create nested", partial(adapter.create, "dpl_probes/run/items", "x", {"n": 1}))
    entry = {"_id": f"example.episodes@{PARQUET}", "dataset_id": "example.episodes", "rows": 3}
    log.step("ledger_insert", partial(adapter.ledger_insert, entry))
    log.step("ledger_insert again", partial(adapter.ledger_insert, entry))
    log.step("ledger_insert numeric _id", partial(adapter.ledger_insert, {"_id": 7, "n": 1}))
    log.step("delete", partial(adapter.delete, COLLECTION, "doc-1"))
    log.step("delete missing", partial(adapter.delete, COLLECTION, "doc-1"))
    result["creates and deletes"] = [*log.take(), shown(server.collections)]
    server = FirestoreServer()
    server.put(COLLECTION, "counted", {"counter": 5, "other": "kept"})
    server.put(COLLECTION, "plain", {"other": "kept"})
    adapter = firestore_adapter(modules, log, server)
    increment = partial(adapter.increment_in_transaction, COLLECTION)
    log.step("increment new", partial(increment, "new", "counter"))
    log.step("increment new again", partial(increment, "new", "counter"))
    log.step("increment counted", partial(increment, "counted", "counter"))
    log.step("increment plain", partial(increment, "plain", "counter"))
    result["transactions"] = [*log.take(), shown(server.collections)]
    for label, planned in TRANSACTION_FAILURES:
        failing = firestore_adapter(modules, log, FirestoreServer(), failures=planned)
        log.step(label, partial(failing.increment_in_transaction, COLLECTION, "x", "counter"))
    result["transaction failures"] = log.take()
    return result


FAILING_OPERATIONS: list[tuple[str, Callable[[Any], Any]]] = [
    ("health", lambda adapter: adapter.health()),
    ("collection_names", lambda adapter: adapter.collection_names()),
    ("get", lambda adapter: adapter.get(COLLECTION, "a")),
    ("query", lambda adapter: adapter.query(COLLECTION, filters=[("n", ">", 1)], limit=1)),
    ("query after", lambda adapter: adapter.query(COLLECTION, after="a")),
    ("count", lambda adapter: adapter.count(COLLECTION)),
    ("collection_exists", lambda adapter: adapter.collection_exists(COLLECTION)),
    ("documents", lambda adapter: adapter.documents(COLLECTION)),
    ("ensure_collection", lambda adapter: adapter.ensure_collection(COLLECTION, SCHEMA)),
    ("upsert", lambda adapter: adapter.upsert(COLLECTION, YEARS[:1], 1)),
    ("create", lambda adapter: adapter.create(COLLECTION, "new", {"n": 1})),
    ("ledger_insert", lambda adapter: adapter.ledger_insert({"_id": "entry"})),
    ("delete", lambda adapter: adapter.delete(COLLECTION, "a")),
    ("increment", lambda adapter: adapter.increment_in_transaction(COLLECTION, "a", "n")),
    ("close", lambda adapter: (adapter.client, adapter.close())),
]
FIRESTORE_CALLS = (
    "document.get",
    "query.get",
    "aggregate.get",
    "collections",
    "batch.commit",
    "transaction.commit",
    "create",
    "delete",
    "close",
)


@scenario
def firestore_failures(modules: Any, register: Register) -> dict[str, Any]:
    """Every guarded operation failing with each kind of Google error: the sanitised text."""
    result: dict[str, Any] = {}
    for index, plan in enumerate(FAILURE_PLANS):
        lines: list[str] = []
        operations = [
            (label, operation)
            for label, operation in FAILING_OPERATIONS
            if index == 0 or label in ("get", "upsert", "increment")
        ]
        for label, operation in operations:
            log = Log()
            server = FirestoreServer()
            stock(server)
            always = dict.fromkeys(FIRESTORE_CALLS, plan)
            adapter = firestore_adapter(modules, log, server, always=always)
            with patched(modules.firestore, "time", Time()):
                log.step(label, partial(operation, adapter))
            lines.append(log.lines[-1])
        result[f"{plan[0]} ({', '.join(plan[1])})"] = lines
    return result


# Publication: plans, Parquet, publishing, verification, re-verification and the ledger.

COLUMNS = (
    ("indicator_id", "VARCHAR"),
    ("date", "INTEGER"),
    ("value", "DOUBLE"),
    ("observed", "DATE"),
    ("final", "BOOLEAN"),
    ("note", "VARCHAR"),
)
ROWS: tuple[tuple[object, ...], ...] = (
    ("NY.GDP", 2020, 1.25, date(2020, 12, 31), True, None),
    ("NY.GDP", 2021, None, date(2021, 12, 31), False, "revised"),
    ("SP.POP", 2020, 10_298_252.0, None, None, "ünïcode"),
)
WIDE_COLUMNS = (
    ("id", "bigint"),
    ("small", "smallint"),
    ("at", "timestamp"),
    ("ok", "boolean"),
    ("name", "varchar"),
)
WIDE_ROWS: tuple[tuple[object, ...], ...] = (
    (1, 2, datetime(2026, 1, 2, 3, 4, 5, 6), True, "a"),
    (2, None, None, False, None),
)


def source(
    modules: Any,
    *,
    rows: tuple[tuple[object, ...], ...] = ROWS,
    columns: tuple[tuple[str, str], ...] = COLUMNS,
    keys: tuple[str, ...] = ("indicator_id", "date"),
    dataset_id: str = "example-dataset.indicators",
    name: str = "indicators",
    parquet: str = PARQUET,
) -> Any:
    return modules.tables.SourceTable(
        dataset_id=dataset_id,
        name=name,
        columns=columns,
        keys=keys,
        catalog_sha256=CATALOG,
        parquet_sha256=parquet,
        rows=rows,
    )


def plan_text(plan: Any) -> str:
    return json.dumps(
        {
            "table": plan.table,
            "qualified": plan.qualified,
            "ledger_id": plan.ledger_id,
            "schema": plan.schema,
            "labels": plan.labels,
            "null_counts": plan.null_counts(),
            "logical_bytes": plan.logical_bytes(),
            "content_sha256": plan.content_sha256,
            "description": plan.description(),
        }
    )


def describe_text(value: Any) -> str:
    return json.dumps(value.describe())


def build(modules: Any, settings: Any, **changes: Any) -> Any:
    return modules.publication.TablePlan.build(source(modules, **changes), settings)


LABELLED = [
    "example-dataset.indicators",
    "Example-Dataset.Indicators_2026",
    "example.UPPER.Case",
    "example_" + "x" * 70 + ".table",
]
REFUSED_SOURCES: list[tuple[str, dict[str, Any]]] = [
    ("an unmapped type", {"columns": (*COLUMNS[:5], ("note", "BLOB"))}),
    ("a struct type", {"columns": (*COLUMNS[:5], ("note", "STRUCT<a INT64>"))}),
    ("duplicate keys", {"rows": (ROWS[0], ROWS[0])}),
    ("a NULL key", {"rows": ((None, 2020, 1.0, None, None, None),)}),
    ("an over-long key", {"rows": (("x" * 1021, 2020, 1.0, None, None, None),)}),
    ("no rows", {"rows": ()}),
    ("an invalid name", {"name": "bad name"}),
    ("an invalid dataset", {"dataset_id": "bad dataset"}),
    ("keys outside the columns", {"keys": ("missing",)}),
    ("no keys", {"keys": ()}),
    ("an invalid pin", {"parquet": "not-a-digest"}),
]


@scenario
def publication_plans(modules: Any, register: Register) -> dict[str, Any]:
    """Plans built without a connection: table, labels, description, describe and Parquet."""
    publication = modules.publication
    sandbox, standard = bigquery_settings(modules), bigquery_settings(modules, "standard")
    result: dict[str, Any] = {}
    log = Log()
    plan = log.step("sandbox", partial(build, modules, sandbox), render=plan_text)
    log.step("describe", plan.describe, render=json.dumps)
    other = log.step("standard", partial(build, modules, standard), render=plan_text)
    log.step("describe", other.describe, render=json.dumps)
    wide = partial(build, modules, sandbox, columns=WIDE_COLUMNS, rows=WIDE_ROWS, keys=("id",))
    wide_plan = log.step("wide", wide, render=plan_text)
    log.step("describe", wide_plan.describe, render=json.dumps)
    result["plans"] = log.take()
    for dataset_id in LABELLED:
        labelled = partial(build, modules, sandbox, dataset_id=dataset_id)
        log.step(dataset_id, labelled, render=lambda found: json.dumps(found.labels))
    result["labels"] = log.take()
    for label, changes in REFUSED_SOURCES:
        log.step(label, partial(build, modules, sandbox, **changes), render=plan_text)
    result["refusals"] = log.take()
    arrow = {"pyarrow": Arrow(log), "pyarrow.parquet": Parquet(log)}
    with patched(publication, "import_module", importer(log, arrow)):
        log.step("parquet_bytes", plan.parquet_bytes)
        log.step("parquet_bytes wide", wide_plan.parquet_bytes)
    with patched(publication, "import_module", importer(log, None)):
        log.step("parquet_bytes without pyarrow", plan.parquet_bytes)
    with patched(publication, "import_module", importer(log, {"pyarrow": Arrow(log)})):
        log.step("parquet_bytes without pyarrow.parquet", plan.parquet_bytes)
    result["parquet"] = log.take()
    result["names"] = [
        shown(publication.LEDGER_COLLECTION),
        shown(publication.SANDBOX_EXPIRY_DAYS),
        shown(kinds(publication.ExpiredPublicationError)),
    ]
    return result


class PublicationWorld:
    """A dataset and a Firestore database, each opened by a writing and a reading client."""

    def __init__(
        self,
        modules: Any,
        *,
        mode: str = "sandbox",
        writer: Mapping[str, list[Plan | None]] | None = None,
        reader: Mapping[str, list[Plan | None]] | None = None,
        ledger_writer: Mapping[str, list[Plan | None]] | None = None,
        ledger_reader: Mapping[str, list[Plan | None]] | None = None,
        separate_ledger: bool = False,
    ) -> None:
        self.modules = modules
        self.log = Log()
        self.bigquery = BigQueryServer()
        self.bigquery.load_rows = ROWS
        self.firestore = FirestoreServer()
        log, bigquery, firestore = self.log, self.bigquery, self.firestore
        self.writer = bigquery_adapter(
            modules, log, bigquery, name="writer", failures=writer, mode=mode
        )
        self.reader = bigquery_adapter(
            modules, log, bigquery, name="reader", failures=reader, mode=mode
        )
        self.ledger_writer = firestore_adapter(
            modules, log, firestore, name="ledger-writer", failures=ledger_writer
        )
        self.ledger_reader = firestore_adapter(
            modules,
            log,
            FirestoreServer() if separate_ledger else firestore,
            name="ledger-reader",
            failures=ledger_reader,
        )
        self.plan = build(modules, bigquery_settings(modules, mode))
        self.clock = Stamps(log)
        self.arrow = {"pyarrow": Arrow(log), "pyarrow.parquet": Parquet(log)}

    def publish(self) -> Any:
        publication = self.modules.publication
        with patched(publication, "import_module", importer(self.log, self.arrow)):
            return publication.publish(
                self.plan,
                self.writer,
                self.reader,
                self.ledger_writer,
                self.ledger_reader,
                clock=self.clock,
            )

    def step(self, label: str = "publish", *, brief: bool = False) -> list[str]:
        """Publish, and return every call (or, ``brief``, how many), the outcome, and what
        both services hold."""
        self.log.step(label, self.publish, render=describe_text)
        lines = self.log.take()
        if brief:
            lines = [f"{len(lines) - 1} calls", lines[-1]]
        tables = [
            f"{table!r} rows={table.num_rows} expires={table.expires}"
            for table in self.bigquery.tables.values()
        ]
        ledger = self.firestore.collections.get(self.modules.publication.LEDGER_COLLECTION, {})
        return [*lines, f"tables: {tables}", f"ledger: {shown(ledger)}"]

    def entry(self, **changes: Any) -> None:
        """A ledger entry for the plan, as an earlier publication recorded it."""
        plan = self.plan
        recorded = {
            "_id": plan.ledger_id,
            "content_sha256": plan.content_sha256,
            "table": plan.table,
            "expires": "2027-02-04T12:00:00+00:00",
            "accepted_at": "2026-12-06T12:00:00+00:00",
            **changes,
        }
        collection = self.modules.publication.LEDGER_COLLECTION
        self.firestore.put(collection, plan.ledger_id, recorded)


@scenario
def publication_publish(modules: Any, register: Register) -> dict[str, Any]:
    """``publish``: published, reused, recovered, refused, expired, and failing services."""
    result: dict[str, Any] = {}
    world = PublicationWorld(modules)
    result["published"] = world.step()
    result["reused"] = world.step()
    world = PublicationWorld(modules, ledger_writer={"create": [UNAVAILABLE]})
    result["acceptance fails"] = world.step()
    result["recovered"] = world.step()
    result["standard mode"] = PublicationWorld(modules, mode="standard").step()
    world = PublicationWorld(modules)
    world.entry(content_sha256="0" * 64)
    result["ledger records other content"] = world.step(brief=True)
    world = PublicationWorld(modules)
    world.entry(table="indicators__000000000000")
    result["ledger records another table"] = world.step(brief=True)
    world = PublicationWorld(modules)
    world.entry()
    result["expired"] = world.step(brief=True)
    world = PublicationWorld(modules)
    world.entry(expires=None)
    result["expired without expiry"] = world.step(brief=True)
    invisible = PublicationWorld(modules, separate_ledger=True)
    result["acceptance not visible"] = invisible.step(brief=True)
    refused = PublicationWorld(modules, writer={"load": [BILLING]})
    result["load refused"] = refused.step(brief=True)
    world = PublicationWorld(modules)
    world.bigquery.dry_run_bytes = 20_000_000
    result["verification above the ceiling"] = world.step(brief=True)
    world = PublicationWorld(modules, reader={"query": [None, FORBIDDEN]})
    result["verification query denied"] = world.step(brief=True)
    world = PublicationWorld(modules, ledger_reader={"document.get": [DENIED]})
    result["ledger unreadable"] = world.step(brief=True)
    world = PublicationWorld(modules, writer={"update_table": [UNAVAILABLE]})
    result["labelling fails"] = world.step(brief=True)
    return result


def vanish(tables: dict[str, Table], table: Table) -> None:
    tables.pop(table.table_id)


def require_value(tables: dict[str, Table], table: Table) -> None:
    table.schema = [
        field(item.name, item.field_type, "REQUIRED" if item.name == "value" else item.mode)
        for item in table.schema
    ]


def float_date(tables: dict[str, Table], table: Table) -> None:
    table.schema = [
        field(item.name, "FLOAT" if item.name == "date" else item.field_type, item.mode)
        for item in table.schema
    ]


def standard_names(tables: dict[str, Table], table: Table) -> None:
    names = {"STRING": "string", "INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN"}
    table.schema = [
        field(item.name, names.get(item.field_type, item.field_type), None)
        if item.mode == "NULLABLE"
        else field(item.name, names.get(item.field_type, item.field_type), item.mode)
        for item in table.schema
    ]


def one_more_row(tables: dict[str, Table], table: Table) -> None:
    table.num_rows = len(table.rows) + 1


def row_lost(tables: dict[str, Table], table: Table) -> None:
    table.rows = table.rows[:-1]


def duplicate_key(tables: dict[str, Table], table: Table) -> None:
    first, second, third = table.rows
    table.rows = [first, (*first[:2], *second[2:]), third]


def null_filled(tables: dict[str, Table], table: Table) -> None:
    first, *rest = table.rows
    table.rows = [(*first[:5], "filled"), *rest]


def value_changed(tables: dict[str, Table], table: Table) -> None:
    first, *rest = table.rows
    table.rows = [(*first[:2], 1.5, *first[3:]), *rest]


def rows_reordered(tables: dict[str, Table], table: Table) -> None:
    table.rows = list(reversed(table.rows))


AFTER_LOAD: list[tuple[str, Callable[[dict[str, Table], Table], None]]] = [
    ("the table vanished", vanish),
    ("a mode differs", require_value),
    ("a type differs", float_date),
    ("legacy type names", standard_names),
    ("metadata reports another count", one_more_row),
    ("a row was lost", row_lost),
    ("duplicate keys", duplicate_key),
    ("a NULL was filled", null_filled),
    ("a value changed", value_changed),
    ("rows in another order", rows_reordered),
]


@scenario
def publication_verification(modules: Any, register: Register) -> dict[str, Any]:
    """Every verification gate against a table that differs from the source after its load."""
    result: dict[str, Any] = {}
    for label, change in AFTER_LOAD:
        world = PublicationWorld(modules)
        world.bigquery.after_load = change
        result[label] = world.step(brief=True)
    world = PublicationWorld(modules)
    world.bigquery.expiry = None
    result["no expiry in the Sandbox"] = world.step(brief=True)
    world = PublicationWorld(modules, mode="standard")
    world.bigquery.expiry = None
    result["no expiry in standard mode"] = world.step(brief=True)
    return result


@scenario
def publication_ledger(modules: Any, register: Register) -> dict[str, Any]:
    """``reverify`` before, after and past a publication, and ``ledger_entries``."""
    publication = modules.publication
    result: dict[str, Any] = {}
    world = PublicationWorld(modules)
    log = world.log
    reverify = partial(publication.reverify, world.plan, world.reader, world.ledger_reader)
    log.step("before publication", reverify, render=json.dumps)
    world.publish()
    log.take()
    log.step("verified", reverify, render=json.dumps)
    world.bigquery.tables[world.plan.table].rows = []
    log.step("emptied", reverify, render=json.dumps)
    world.bigquery.tables.clear()
    log.step("expired", reverify, render=json.dumps)
    world.entry(content_sha256="0" * 64)
    log.step("other content", reverify, render=json.dumps)
    world.entry(table="indicators__000000000000")
    log.step("another table", reverify, render=json.dumps)
    result["reverify"] = log.take()
    server = FirestoreServer()
    for identifier, accepted_at in (
        ("b", "2026-12-07T12:00:02+00:00"),
        ("c", None),
        ("a", "2026-12-06"),
    ):
        entry: dict[str, Any] = {"_id": identifier, "table": f"t_{identifier}"}
        if accepted_at is not None:
            entry["accepted_at"] = accepted_at
        server.put(publication.LEDGER_COLLECTION, identifier, entry)
    adapter = firestore_adapter(modules, log, server)
    log.step("ledger_entries", partial(publication.ledger_entries, adapter))
    log.step(
        "ledger_entries empty",
        partial(publication.ledger_entries, firestore_adapter(modules, log, FirestoreServer())),
    )
    failing = firestore_adapter(modules, log, server, always={"query.get": DENIED})
    log.step("ledger_entries denied", partial(publication.ledger_entries, failing))
    result["ledger entries"] = log.take()
    return result


# Capabilities: the BigQuery and Firestore probes, and the reports over a registry.

PROBE_ANSWERS: dict[str, dict[str, Any]] = {
    "SELECT 1 AS health_check": {"columns": ("health_check",), "rows": ((1,),)},
    "SELECT @n + 1": {"rows": ((42,),)},
    "SELECT CONCAT(": {"rows": (("a-b",),)},
    "UNNEST([1, 2, 3])": {},
    "INFORMATION_SCHEMA.TABLES": {"bytes_processed": 10_485_760},
    "GENERATE_ARRAY(1, 1000)": {"columns": ("x", "square"), "arrow": ArrowTable(1000, 2)},
    "JSON_VALUE(": {"rows": (("7",),)},
    "SEARCH(": {"rows": ((True,),)},
}
BIGQUERY_PROBE_CASES: list[tuple[str, dict[str, dict[str, Any]], dict[str, Any]]] = [
    ("sandbox", {}, {}),
    (
        "ceiling refused by BigQuery",
        {"INFORMATION_SCHEMA.TABLES": {"failures": {"result": [BYTES_BILLED]}}},
        {},
    ),
    ("ceiling not enforced", {"INFORMATION_SCHEMA.TABLES": {}}, {}),
    (
        "ceiling query denied",
        {"INFORMATION_SCHEMA.TABLES": {"failures": {"result": [FORBIDDEN]}}},
        {},
    ),
    (
        "unexpected answers",
        {
            "SELECT 1 AS health_check": {"rows": ((2,),)},
            "SELECT @n + 1": {"rows": ((41,),)},
            "UNNEST([1, 2, 3])": {"statement_type": "SCRIPT"},
            "GENERATE_ARRAY(1, 1000)": {"arrow": ArrowTable(999, 2)},
            "JSON_VALUE(": {"rows": ((7,),)},
            "SEARCH(": {"rows": ((1,),)},
        },
        {},
    ),
    (
        "more than one value",
        {
            "SELECT 1 AS health_check": {"rows": ((1,), (1,))},
            "SELECT CONCAT(": {"rows": (("a", "b"),)},
            "SEARCH(": {"rows": ()},
        },
        {},
    ),
    ("a DML dry run", {"UNNEST([1, 2, 3])": {"statement_type": "UPDATE"}}, {}),
    ("standard mode", {}, {"mode": "standard"}),
    ("dataset elsewhere", {}, {"location": "EU"}),
    ("no default expiration", {}, {"expiration_ms": None}),
    ("everything denied", {}, {"always": {"query": FORBIDDEN, "get_dataset": FORBIDDEN}}),
    ("billing required", {}, {"always": {"query": BILLING, "get_dataset": BILLING}}),
]


FULL_PROBE_LOGS = ("sandbox", "standard mode")
"""Cases logged call by call; the others log how many calls they made."""


def bigquery_probe_adapter(
    modules: Any,
    log: Log,
    changes: Mapping[str, dict[str, Any]],
    *,
    mode: str = "sandbox",
    location: str = "US",
    expiration_ms: object = 5_184_000_000,
    always: Mapping[str, Plan] | None = None,
) -> Any:
    server = BigQueryServer()
    server.answers = {**PROBE_ANSWERS, **changes}
    server.location = location
    server.expiration_ms = expiration_ms
    return bigquery_adapter(modules, log, server, always=always, mode=mode)


def counted(found: Any) -> str:
    return str(len(found))


def probe_lines(results: Any) -> list[str]:
    return [json.dumps(item.describe()) for item in results]


@scenario
def capability_bigquery(modules: Any, register: Register) -> dict[str, Any]:
    """``bigquery_probes``: every query and metadata call, and each probe's result."""
    capabilities = modules.capabilities
    result: dict[str, Any] = {}
    for case, changes, options in BIGQUERY_PROBE_CASES:
        log = Log()
        adapter = bigquery_probe_adapter(modules, log, changes, **options)
        with patched(capabilities, "time", Time()):
            results = capabilities.bigquery_probes(adapter)
        calls = log.lines if case in FULL_PROBE_LOGS else [f"{len(log.lines)} calls"]
        result[case] = [*calls, *probe_lines(results)]
    return result


NATIVE_ANSWERS = {"databases/": [NATIVE]}
FIRESTORE_PROBE_CASES: list[tuple[str, bool, dict[str, Any]]] = [
    ("read-only", False, {}),
    ("write probes", True, {}),
    ("write probes, batch refused", True, {"failures": {"batch.commit": [EXHAUSTED]}}),
    ("write probes, cleanup fails", True, {"failures": {"delete": [None, FORBIDDEN]}}),
    (
        "write probes, transaction fails",
        True,
        {"failures": {"transaction.commit": [None, UNAVAILABLE]}},
    ),
    (
        "write probes, reads denied",
        True,
        {"always": {"document.get": DENIED, "query.get": DENIED, "aggregate.get": DENIED}},
    ),
    ("datastore mode", False, {"answers": {"databases/": [DATABASE_ANSWERS["datastore mode"]]}}),
    (
        "database denied",
        False,
        {"answers": {"databases/": [DATABASE_ANSWERS["permission denied"]]}},
    ),
    ("no transport", False, {"answers": None}),
    ("count as a float", False, {"aggregates": [0.0]}),
    ("count not a number", False, {"aggregates": ["many"]}),
    ("quota exhausted", True, {"always": dict.fromkeys(FIRESTORE_CALLS, EXHAUSTED)}),
]


def firestore_probe_adapter(
    modules: Any,
    log: Log,
    server: FirestoreServer,
    *,
    answers: Mapping[str, list[Any]] | None = NATIVE_ANSWERS,
    failures: Mapping[str, list[Plan | None]] | None = None,
    always: Mapping[str, Plan] | None = None,
    aggregates: tuple[Any, ...] | list[Any] = (),
) -> Any:
    server.aggregates = list(aggregates)
    transport = None if answers is None else Transport(log, answers)
    return firestore_adapter(
        modules, log, server, failures=failures, always=always, transport=transport
    )


def firestore_probes(modules: Any, log: Log, adapter: Any, write_probes: bool) -> Any:
    clock = Time()
    with (
        patched(modules.capabilities, "time", clock),
        patched(modules.firestore, "time", clock),
        patched(modules.capabilities, "uuid", Uuid(log)),
    ):
        return modules.capabilities.firestore_probes(adapter, write_probes=write_probes)


@scenario
def capability_firestore(modules: Any, register: Register) -> dict[str, Any]:
    """``firestore_probes``: read-only and with write probes, cleanup, and failures."""
    result: dict[str, Any] = {}
    for case, write_probes, options in FIRESTORE_PROBE_CASES:
        log = Log()
        server = FirestoreServer()
        server.put(modules.firestore.LEDGER, "entry", {"_id": "entry"})
        adapter = firestore_probe_adapter(modules, log, server, **options)
        probes = partial(firestore_probes, modules, log, adapter, write_probes)
        results = log.step("firestore_probes", probes, render=counted) or []
        result[case] = [*log.lines, *probe_lines(results), f"left: {shown(server.collections)}"]
    return result


def report_text(report: Any) -> str:
    return json.dumps(report.describe())


@scenario
def capability_reports(modules: Any, register: Register) -> dict[str, Any]:
    """``CapabilityReport``: outcomes, and the report over each registry of providers."""
    capabilities, model = modules.capabilities, modules.model
    capability = model.Capability
    bigquery = bigquery_probe_adapter(modules, Log(), {})
    with patched(capabilities, "time", Time()):
        found = list(capabilities.bigquery_probes(bigquery))
    firestore = firestore_probe_adapter(modules, Log(), FirestoreServer())
    found += firestore_probes(modules, Log(), firestore, True)
    report = capabilities.CapabilityReport(tuple(found))
    documented = {"bigquery": bigquery_provider(model), "firestore": firestore_provider(model)}
    verified_bigquery = (
        capability.RELATIONAL_SQL,
        capability.COLUMNAR_ANALYTICS,
        capability.JSON_DOCUMENTS,
        capability.FULL_TEXT_SEARCH,
    )
    verified_firestore = (
        capability.DOCUMENT_STORE,
        capability.JSON_DOCUMENTS,
        capability.TRANSACTIONS,
    )
    registries = {
        "documented profiles": documented,
        "deployment evidence": {
            "bigquery": deployed(model, documented["bigquery"], verified_bigquery),
            "firestore": deployed(model, documented["firestore"], verified_firestore),
        },
        "bigquery only": {"bigquery": documented["bigquery"]},
        "firestore only": {"firestore": documented["firestore"]},
        "nothing registered": {},
    }
    result: dict[str, Any] = {}
    for label, registered in registries.items():
        register(registered)
        log = Log()
        log.step("describe", report.describe, render=json.dumps)
        result[label] = log.lines
    read_only = firestore_probes(
        modules, Log(), firestore_probe_adapter(modules, Log(), FirestoreServer()), False
    )
    register(documented)
    log = Log()
    log.step(
        "read-only firestore",
        capabilities.CapabilityReport(tuple(read_only)).describe,
        render=json.dumps,
    )
    log.step("no results", capabilities.CapabilityReport(()).describe, render=json.dumps)
    result["partial reports"] = log.lines
    probe = capabilities.ProbeResult
    constructed = capabilities.CapabilityReport(
        (
            probe("bigquery", capability.RELATIONAL_SQL, "a", "verified", "ok", 1.0),
            probe("bigquery", capability.RELATIONAL_SQL, "b", "failed", "no", 2.0),
            probe("bigquery", capability.JSON_DOCUMENTS, "c", "skipped", "later"),
            probe("bigquery", capability.FULL_TEXT_SEARCH, "d", "refused", "refused"),
            probe("bigquery", capability.FULL_TEXT_SEARCH, "e", "skipped", "later"),
            probe("bigquery", capability.COLUMNAR_ANALYTICS, "f", "verified", "ok", 0.04),
            probe("bigquery", capability.COLUMNAR_ANALYTICS, "g", "skipped", "ok"),
            probe("bigquery", capability.TRANSACTIONS, "h", "refused", "refused", 1.26),
            probe("bigquery", capability.TRANSACTIONS, "i", "refused", "refused", 0.05),
            probe("bigquery", None, "j", "failed", "no", 1.25),
            probe("firestore", capability.DOCUMENT_STORE, "k", "verified", "ok", 3.35),
        )
    )
    outcomes = [
        f"{service} {item.value}: {constructed.outcome(service, item)}"
        for service in ("bigquery", "firestore", "other")
        for item in capability
    ]
    log = Log()
    log.step("describe", constructed.describe, render=json.dumps)
    result["constructed"] = [*outcomes, *log.lines]
    return result


# Quota: BigQuery and Firestore measurements, dates, projections, and the gate over them.


def measured(item: Any) -> str:
    fields = {entry.name: getattr(item, entry.name) for entry in dataclasses.fields(item)}
    return shown(
        {key: value.value if isinstance(value, Enum) else value for key, value in fields.items()}
    )


def measure(log: Log, label: str, function: Callable[[], Any]) -> Any:
    """Log the measurements and observations ``function`` returned, one per line."""
    found = log.step(label, function, render=lambda found: f"observations {shown(found[1])}")
    if found is not None:
        log.lines.extend(measured(item) for item in found[0])
        return found[0]
    return None


def quota_tables() -> dict[str, Table]:
    return {
        "a": Table("a", num_rows=3, num_bytes=1000, expires=CREATED + timedelta(days=60)),
        "b": Table("b", num_rows=None, num_bytes=None),
        "c": Table("c", table_type="VIEW", num_bytes=2048),
        "d": Table("d", num_bytes=True),
        "e": Table("e", num_bytes="4096"),
    }


QUOTA_JOBS = [
    SimpleNamespace(total_bytes_billed=10_485_760),
    SimpleNamespace(total_bytes_billed=None),
    SimpleNamespace(),
    SimpleNamespace(total_bytes_billed="20971520"),
    SimpleNamespace(total_bytes_billed=0),
]


def bigquery_quota(
    modules: Any,
    log: Log,
    *,
    tables: dict[str, Table] | None = None,
    jobs: list[Any] | None = None,
    always: Mapping[str, Plan] | None = None,
    now: datetime = NOW,
) -> Any:
    server = BigQueryServer()
    server.tables = quota_tables() if tables is None else tables
    server.jobs = QUOTA_JOBS if jobs is None else jobs
    adapter = bigquery_adapter(modules, log, server, always=always)
    return measure(
        log, "bigquery_measurements", partial(modules.quota.bigquery_measurements, adapter, now=now)
    )


@scenario
def quota_bigquery(modules: Any, register: Register) -> dict[str, Any]:
    """``bigquery_measurements``: lifetime storage and query bytes, each a lower bound."""
    result: dict[str, Any] = {}
    cases: list[tuple[str, dict[str, Any]]] = [
        ("measured", {}),
        ("empty dataset", {"tables": {}, "jobs": []}),
        ("truncated listing", {"jobs": [SimpleNamespace(total_bytes_billed=1)] * 10_001}),
        ("at the limit", {"jobs": [SimpleNamespace(total_bytes_billed=1)] * 10_000}),
        ("listing denied", {"always": {"list_tables": FORBIDDEN, "list_jobs": DENIED}}),
        ("a table unreadable", {"always": {"get_table": UNAVAILABLE}}),
        ("jobs unavailable", {"always": {"list_jobs": ("TransportError", {})}}),
        (
            "another time zone",
            {"now": datetime(2026, 12, 1, 0, 30, tzinfo=timezone(timedelta(hours=2)))},
        ),
        ("first instant of a month", {"now": datetime(2027, 1, 1, tzinfo=UTC)}),
    ]
    for case, options in cases:
        log = Log()
        bigquery_quota(modules, log, **options)
        result[case] = log.lines
    return result


def points(*values: Any) -> list[dict[str, Any]]:
    return [{"interval": {"endTime": "2026-12-07T11:55:00Z"}, "value": value} for value in values]


def series(database: str | None, *values: Any) -> dict[str, Any]:
    labels = {"project_id": PROJECT_ID}
    if database is not None:
        labels["database_id"] = database
    return {"resource": {"type": "firestore_instance", "labels": labels}, "points": points(*values)}


BILLING_BODY = (
    403,
    {
        "error": {
            "code": 403,
            "status": "PERMISSION_DENIED",
            "message": f"This API method requires billing to be enabled. Please enable billing "
            f"on project #{PROJECT_NUMBER}. {SECRET}",
            "details": [{"reason": "BILLING_DISABLED"}],
        }
    },
)
MONITORING: dict[str, list[Any]] = {
    "read_ops_count": [
        (
            200,
            {
                "timeSeries": [
                    series(DATABASE, {"int64Value": "120"}, {"int64Value": "30"}),
                    series("example-other", {"int64Value": "999"}),
                ],
                "nextPageToken": "page-2",
            },
        ),
        (
            200,
            {
                "timeSeries": [
                    series(None, {"doubleValue": 2.5}, {}),
                    {"resource": {"labels": "none"}, "points": points({"int64Value": "1"})},
                    {"resource": None, "points": points({"other": 5})},
                    "not a series",
                ],
                "nextPageToken": "",
            },
        ),
    ],
    "write_ops_count": [(200, {"timeSeries": [series(DATABASE, {"int64Value": "40"})]})],
    "delete_ops_count": [(200, {})],
    "data_and_index_storage_bytes": [
        (
            200,
            {
                "timeSeries": [
                    series(DATABASE, {"int64Value": "524288"}, {"int64Value": "1"}),
                    series("example-other", {"int64Value": "7"}),
                    {"resource": {"labels": {"database_id": DATABASE}}, "points": []},
                ]
            },
        )
    ],
}


def platform_store(modules: Any, server: FirestoreServer, *, entries: int = 0) -> None:
    """The platform's ledgers and contracts, with publications' recorded storage estimates."""
    firestore = modules.firestore
    ledger = firestore.LEDGER
    server.put(
        ledger, "p1", {"_id": "p1", "dataset_id": "example.a", "estimated_storage_bytes": 4096}
    )
    server.put(
        ledger, "p2", {"_id": "p2", "dataset_id": "example.b", "estimated_storage_bytes": "512"}
    )
    server.put(ledger, "p3", {"dataset_id": "example.c"})
    for index in range(entries):
        server.put(ledger, f"bulk-{index:04d}", {"_id": f"bulk-{index:04d}"})
    server.put(
        firestore.CONTRACTS,
        "example_items",
        {"collection": "example_items", "schema_json": '{"type":"object"}', "enforced_by": "x"},
    )
    server.put(
        "dpl_bigquery_publications",
        "example.a@p",
        {"_id": "example.a@p", "table": "a__46017fc30089", "rows": 3, "bytes": 4096},
    )


def firestore_quota(
    modules: Any,
    log: Log,
    answers: Mapping[str, list[Any]],
    *,
    store: str | None = None,
    entries: int = 0,
    now: datetime = NOW,
) -> Any:
    """``firestore_measurements`` over ``answers``; ``store`` is ``"readable"``, ``"denied"``
    or ``None`` (no store)."""
    transport = Transport(log, answers)
    adapter = None
    if store is not None:
        server = FirestoreServer()
        platform_store(modules, server, entries=entries)
        always = {"query.get": DENIED} if store == "denied" else None
        adapter = firestore_adapter(modules, log, server, name="store", always=always)
    measurements = partial(
        modules.quota.firestore_measurements,
        transport,
        firestore_settings(modules),
        now=now,
        store=adapter,
    )
    return measure(log, "firestore_measurements", measurements)


ENDLESS = (200, {"timeSeries": [series(DATABASE, {"int64Value": "1"})], "nextPageToken": "again"})


def missing_zone(key: str) -> Any:
    raise ZoneInfoNotFoundError(f"No time zone found with key {key}")


INSTANTS = [
    NOW,
    datetime(2026, 3, 8, 9, 59, tzinfo=UTC),
    datetime(2026, 3, 8, 10, 0, tzinfo=UTC),
    datetime(2026, 7, 1, 6, 59, tzinfo=UTC),
    datetime(2026, 11, 1, 8, 30, tzinfo=UTC),
    datetime(2026, 11, 1, 9, 30, tzinfo=UTC),
    datetime(2027, 1, 1, 7, 59, tzinfo=UTC),
    datetime(2027, 1, 1, 8, 0, tzinfo=timezone(timedelta(hours=-8))),
]


@scenario
def quota_firestore(modules: Any, register: Register) -> dict[str, Any]:
    """``firestore_measurements``: Monitoring pages and series, the billing refusal, the
    estimated storage, missing time-zone data; the dates; ``projected``."""
    quota = modules.quota
    billing = {"timeSeries": [BILLING_BODY]}
    cases: list[tuple[str, Mapping[str, list[Any]], dict[str, Any]]] = [
        ("measured", MONITORING, {}),
        ("measured with a store", MONITORING, {"store": "readable"}),
        ("billing required, estimated", billing, {"store": "readable"}),
        ("billing required, no store", billing, {}),
        ("billing required, store denied", billing, {"store": "denied"}),
        ("billing required, store too large", billing, {"store": "readable", "entries": 997}),
        ("billing required, store at its bound", billing, {"store": "readable", "entries": 996}),
        (
            "no storage sample",
            {
                **MONITORING,
                "data_and_index_storage_bytes": [(200, {"timeSeries": [series(DATABASE)]})],
            },
            {},
        ),
        ("too many pages", {**MONITORING, "read_ops_count": [ENDLESS]}, {}),
        ("transport failure", {"timeSeries": ["TransportError"]}, {"store": "readable"}),
        (
            "malformed answers",
            {"timeSeries": [(200, {"timeSeries": {"a": 1}, "nextPageToken": None})]},
            {},
        ),
        ("server error", {"timeSeries": [(500, {})]}, {}),
        ("accepted", {"timeSeries": [(204, {})]}, {}),
        ("a day boundary", MONITORING, {"now": datetime(2026, 3, 8, 10, 0, tzinfo=UTC)}),
    ]
    result: dict[str, Any] = {}
    for case, answers, options in cases:
        log = Log()
        firestore_quota(modules, log, answers, **options)
        result[case] = log.lines
    log = Log()
    with patched(quota, "ZoneInfo", missing_zone):
        firestore_quota(modules, log, MONITORING)
        log.step("pacific_midnight", partial(quota.pacific_midnight, NOW))
    result["no time-zone data"] = log.lines
    result["dates"] = [
        f"{moment.isoformat()}: month {quota.month_start(moment).isoformat()}, "
        f"pacific {quota.pacific_midnight(moment).isoformat()}"
        for moment in INSTANTS
    ]
    measurement, basis = quota.Measurement, quota.Basis
    figures = [
        measurement("firestore", "storage", 100.0, "bytes", "sampled", "t", basis.LOWER_BOUND),
        measurement("firestore", "document-reads", None, "operations", "unknown", "t"),
        measurement("bigquery", "storage-lifetime", 5.0, "bytes", "listed", "t", basis.MEASURED),
        measurement("firestore", "storage", 7.0, "bytes", "again", None, basis.ESTIMATED),
    ]
    projections = [
        ("firestore", "storage", 1024.0, "the planned publication"),
        ("firestore", "document-reads", 3.0, "the planned reads"),
        ("bigquery", "storage-lifetime", 0.5, "half a byte"),
        ("other", "storage", 1.0, "nothing"),
    ]
    lines: list[str] = []
    for provider_id, metric, extra, why in projections:
        lines.append(f"projected {provider_id} {metric} +{extra} ({why}):")
        projected = quota.projected(figures, provider_id, metric, extra, why)
        lines.extend(measured(item) for item in projected)
    result["projected"] = lines
    result["names"] = [
        shown(quota.MONITORING_URL),
        shown(quota.METRICS),
        shown(quota.STORAGE_METRIC),
        shown(quota.MAX_PAGES),
    ]
    return result


GATES = list(product((False, True), (False, True)))


def assessed(modules: Any, log: Log, measurements: list[Any]) -> None:
    """The assessments of ``measurements`` and the gate's action for each kind of publication."""
    found = log.step("assess", partial(modules.registry.assess, measurements), render=counted)
    if found is None:
        return
    log.lines.extend(json.dumps(item.describe()) for item in found)
    for essential, large in GATES:
        action = modules.model.gate(found, essential=essential, large=large)
        log.lines.append(f"gate essential={essential} large={large}: {action.value}")


@scenario
def quota_gate(modules: Any, register: Register) -> dict[str, Any]:
    """``assess`` and ``gate`` over the measured figures, with the documented profiles."""
    quota, model = modules.quota, modules.model
    gib = model.GIB
    documented = {"bigquery": bigquery_provider(model), "firestore": firestore_provider(model)}
    result: dict[str, Any] = {}
    billing = {"timeSeries": [BILLING_BODY]}
    nearly_full = {"a": Table("a", num_bytes=int(9.6 * gib))}
    restricting = {"a": Table("a", num_bytes=int(8.9 * gib))}
    informing = {"a": Table("a", num_bytes=int(7.5 * gib))}
    busy = {
        **MONITORING,
        "read_ops_count": [(200, {"timeSeries": [series(DATABASE, {"int64Value": "46000"})]})],
        "data_and_index_storage_bytes": [
            (200, {"timeSeries": [series(DATABASE, {"int64Value": str(int(0.9 * gib))})]})
        ],
    }
    cases: list[tuple[str, dict[str, Any], Mapping[str, list[Any]], dict[str, Any]]] = [
        ("monitoring needs billing", {}, billing, {"store": "readable"}),
        ("measured and small", {}, MONITORING, {}),
        ("lifetime storage nearly used", {"tables": nearly_full}, billing, {"store": "readable"}),
        ("lifetime storage restricting", {"tables": restricting}, MONITORING, {}),
        ("lifetime storage informing", {"tables": informing}, MONITORING, {}),
        ("Firestore busy", {}, busy, {}),
        (
            "nothing readable",
            {"always": {"list_tables": FORBIDDEN, "list_jobs": FORBIDDEN}},
            {"timeSeries": ["TransportError"]},
            {},
        ),
    ]
    for case, bigquery_options, answers, firestore_options in cases:
        log = Log()
        figures = bigquery_quota(modules, log, **bigquery_options) or []
        figures += firestore_quota(modules, log, answers, **firestore_options) or []
        register(documented)
        log.take()
        assessed(modules, log, figures)
        result[case] = log.lines
    log = Log()
    base = bigquery_quota(modules, Log(), tables={"a": Table("a", num_bytes=int(9 * gib))}) or []
    planned = quota.projected(base, "bigquery", "storage-lifetime", float(gib // 2), "the plan")
    register(documented)
    assessed(modules, log, planned)
    result["a planned publication"] = log.lines
    measurement, basis = quota.Measurement, quota.Basis
    errors: list[tuple[str, dict[str, Any], list[Any]]] = [
        ("nothing registered", {}, planned),
        (
            "firestore not registered",
            {"bigquery": documented["bigquery"]},
            [measurement("firestore", "storage", 1.0, "bytes", "m")],
        ),
        ("an unknown metric", documented, [measurement("bigquery", "rows", 1.0, "rows", "m")]),
        ("another unit", documented, [measurement("firestore", "storage", 1.0, "operations", "m")]),
        (
            "a negative figure",
            documented,
            [measurement("firestore", "storage", -1.0, "bytes", "m")],
        ),
        ("a duplicate", documented, [*planned, *planned[:1]]),
        (
            "measured basis",
            documented,
            [measurement("firestore", "storage", 1.0, "bytes", "m", "t", basis.MEASURED)],
        ),
        (
            "exactly at 95%",
            documented,
            [measurement("firestore", "storage", 0.95 * gib, "bytes", "m", "t", basis.MEASURED)],
        ),
        (
            "exactly at 85%",
            documented,
            [measurement("firestore", "storage", 0.85 * gib, "bytes", "m", "t", basis.MEASURED)],
        ),
        (
            "exactly at 70%",
            documented,
            [measurement("firestore", "storage", 0.70 * gib, "bytes", "m", "t", basis.MEASURED)],
        ),
    ]
    for case, registered, figures in errors:
        log = Log()
        register(registered)
        assessed(modules, log, figures)
        result[case] = log.lines
    return result


# Frozen from the lab: {name: run(modules, register) for name, run in SCENARIOS.items()}.
FROZEN: dict[str, dict[str, Any]] = {
    "firestore_values": {
        "document ids": [
            (
                "'[\"PRT\",2020]': returned "
                "'b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17'"
            ),
            (
                "'[\"NY.GDP\",2021]': returned "
                "'a8e41b582aa2456220a9be37d58d0dfcd1bcd0b5f3c647654d1a11148a5759ca'"
            ),
            (
                "'plain': returned "
                "'a116c9ed46d6207734a43317d30fd88f52ac8634c37d904bbf4e41d865f90475'"
            ),
            (
                "'ünïcode/slash': returned "
                "'f923f03f1ffc9a3c1839fc9bb4b9e6e7fb08373e2f410ac41726c8c6e1a360c6'"
            ),
            "7: returned '7902699be42c8a8e46fbbb4501726517e86b22c56a189f7625a6da49081b2451'",
            "None: returned 'dc937b59892604f5a86ac96936cd7ff09e25f18ae6b758e8014a24c7fa039e91'",
            (
                "['PRT', 2020]: returned "
                "'b0eeabc77457a1dd81d420a2bdd9bdef25f81f4ecd0da6ff196b5810e5f4d51d'"
            ),
            (
                "('PRT', 2020): returned "
                "'2edc511123bd79e00a4aa15370df162cdb6de2ba08edec4868142ee9f7ee4c94'"
            ),
        ],
        "value sizes": [
            "none: returned 1",
            "true: returned 1",
            "zero: returned 8",
            "int64 max: returned 8",
            "int64 min: returned 8",
            (
                "int64 overflow: raised DocumentRejectedError: Integers must fit in 64 bits. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "int64 underflow: raised DocumentRejectedError: Integers must fit in 64 bits. "
                "[cause=None, context=None, suppressed=False]"
            ),
            "float: returned 8",
            (
                "nan: raised DocumentRejectedError: Non-finite numbers are not published. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "infinity: raised DocumentRejectedError: Non-finite numbers are not published. "
                "[cause=None, context=None, suppressed=False]"
            ),
            "datetime: returned 8",
            "date: returned 8",
            "text: returned 4",
            "unicode: returned 10",
            "empty text: returned 1",
            "bytes: returned 3",
            "map: returned 21",
            "list: returned 11",
            "tuple: returned 9",
            "nested 20: returned 8",
            (
                "nested 21: raised DocumentRejectedError: Values may nest at most 20 levels deep. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "map nested 21: raised DocumentRejectedError: Values may nest at most 20 levels "
                "deep. [cause=None, context=None, suppressed=False]"
            ),
            (
                "decimal: raised DocumentRejectedError: Unsupported Firestore value type Decimal. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "set: raised DocumentRejectedError: Unsupported Firestore value type set. "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "document sizes": [
            ("document_size {'_id': '[\"PRT\",2020]', 'value': 1.5, 'tags': ['x']}: returned 165"),
            "document_size {}: returned 64",
            (
                "document_size {'__name__': 1}: raised DocumentRejectedError: Field names "
                "matching __*__ are reserved by Firestore. [cause=None, context=None, "
                "suppressed=False]"
            ),
            (
                "document_size {'__': 1}: raised DocumentRejectedError: Field names matching "
                "__*__ are reserved by Firestore. [cause=None, context=None, suppressed=False]"
            ),
            "document_size {'__partial': 1, 'partial__': 2}: returned 100",
            "document_size {'nested': {'__name__': 1}}: returned 88",
            "name_size: returned 95",
            "name_size unicode: returned 22",
            "estimated_storage: returned 4281",
            "estimated_storage none: returned 0",
            (
                "estimated_storage without _id: raised KeyError: '_id' [cause=None, context=None, "
                "suppressed=False]"
            ),
        ],
        "pages": [
            "empty: returned {'documents': [], 'returned': 0, 'next_after': None}",
            (
                "values: returned {'documents': [{'id': 'a', 'data': {'at': "
                "'2026-01-02T03:04:05+00:00', 'day': '2026-01-02', 'raw': '00ff', 'map': {'1': "
                "'2026-01-03', 'list': ['01', [2, 3]]}, 'plain': [1.5, None, True, 'ü']}}, {'id': "
                "'b', 'data': {}}], 'returned': 2, 'next_after': 'b'}"
            ),
        ],
        "limits": [
            (
                "{'CONTRACTS': 'dpl_contracts', 'LEDGER': 'dpl_publications', 'MAX_BATCH': 500, "
                "'MAX_READ': 1000, 'MAX_DOCUMENT_BYTES': 1048576, 'MAX_DEPTH': 20, "
                "'DATABASE_URL': "
                "'https://firestore.googleapis.com/v1/projects/{project}/databases/{database}', "
                "'OPERATORS': ['!=', '<', '<=', '==', '>', '>=', 'array-contains', "
                "'array-contains-any', 'in', 'not-in'], 'AGGREGATIONS': ['avg', 'count', 'sum'], "
                "'schema_enforcement': 'client'}"
            ),
        ],
        "errors": [
            (
                "raised PartialWriteError: batch write failed: permission denied; 2 of 5 "
                "documents were committed before the failure (each batch is atomic, the "
                "publication is not; replay to converge) (HTTP 403, reason accessDenied). "
                '{"error": "batch write failed: permission denied; 2 of 5 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge) (HTTP 403, reason accessDenied).", "operation": "batch '
                'write", "category": "permission denied; 2 of 5 documents were committed '
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge)", "http_status": 403, "reason": "accessDenied"} written=2 '
                "total=5 [cause=None, context=None, suppressed=False]"
            ),
            (
                "raised PartialWriteError: batch write failed: x; 0 of 1 documents were committed "
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge). {"error": "batch write failed: x; 0 of 1 documents were committed '
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge).", "operation": "batch write", "category": "x; 0 of 1 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge)", "http_status": null, "reason": '
                "null} written=0 total=1 [cause=None, context=None, suppressed=False]"
            ),
            (
                "['PartialWriteError', 'GcpError', 'RuntimeError', 'Exception', 'BaseException', "
                "'object']"
            ),
            (
                "['DocumentRejectedError', 'GcpPolicyError', 'RuntimeError', 'Exception', "
                "'BaseException', 'object']"
            ),
        ],
    },
    "firestore_clients": {
        "installed": [
            "import_module('google.cloud.firestore')",
            (
                "firestore.Client(project='example-project-1', database='(default)', "
                "credentials=None)"
            ),
            "default_client: returned <firestore client>",
            "import_module('google.cloud.firestore')",
            (
                "firestore.Client(project='example-project-1', database='example-db', "
                "credentials=<adc credentials>)"
            ),
            "default_client with ADC: returned <firestore client>",
            "import_module('google.cloud.firestore')",
            "module: returned <FirestoreModule>",
            "module again: returned <FirestoreModule>",
            "import_module('google.cloud.firestore')",
            (
                "firestore.Client(project='example-project-1', database='(default)', "
                "credentials=<adc credentials>)"
            ),
            "client: returned <firestore client>",
            "close: returned None",
        ],
        "not installed": [
            "import_module('google.cloud.firestore')",
            (
                "default_client: raised GcpError: connect failed: google-cloud-firestore is not "
                'installed (poetry install --extras firestore). {"error": "connect failed: '
                'google-cloud-firestore is not installed (poetry install --extras firestore).", '
                '"operation": "connect", "category": "google-cloud-firestore is not '
                'installed (poetry install --extras firestore)", "http_status": null, '
                '"reason": null} [cause=None, context=ModuleNotFoundError, suppressed=True]'
            ),
            "import_module('google.cloud.firestore')",
            (
                "module: raised GcpError: connect failed: google-cloud-firestore is not installed "
                '(poetry install --extras firestore). {"error": "connect failed: '
                'google-cloud-firestore is not installed (poetry install --extras firestore).", '
                '"operation": "connect", "category": "google-cloud-firestore is not '
                'installed (poetry install --extras firestore)", "http_status": null, '
                '"reason": null} [cause=None, context=ModuleNotFoundError, suppressed=True]'
            ),
            "import_module('google.cloud.firestore')",
            (
                "client: raised GcpError: connect failed: google-cloud-firestore is not installed "
                '(poetry install --extras firestore). {"error": "connect failed: '
                'google-cloud-firestore is not installed (poetry install --extras firestore).", '
                '"operation": "connect", "category": "google-cloud-firestore is not '
                'installed (poetry install --extras firestore)", "http_status": null, '
                '"reason": null} [cause=None, context=ModuleNotFoundError, suppressed=True]'
            ),
        ],
        "client factory failures": [
            "client_factory('(default)', None)",
            (
                "DefaultCredentialsError: raised GcpError: connect to Firestore failed: "
                "Application Default Credentials were not found (run: gcloud auth "
                'application-default login). {"error": "connect to Firestore failed: '
                "Application Default Credentials were not found (run: gcloud auth "
                'application-default login).", "operation": "connect to Firestore", '
                '"category": "Application Default Credentials were not found (run: gcloud auth '
                'application-default login)", "http_status": null, "reason": null} '
                "[cause=None, context=DefaultCredentialsError, suppressed=True]"
            ),
            "client_factory('(default)', None)",
            (
                "RefreshError: raised GcpError: connect to Firestore failed: the credentials "
                'could not be refreshed (sign in again). {"error": "connect to Firestore '
                'failed: the credentials could not be refreshed (sign in again).", '
                '"operation": "connect to Firestore", "category": "the credentials could '
                'not be refreshed (sign in again)", "http_status": null, "reason": null} '
                "[cause=None, context=RefreshError, suppressed=True]"
            ),
            "client_factory('(default)', None)",
            (
                "TransportError: raised GcpError: connect to Firestore failed: the network "
                'request to Google failed. {"error": "connect to Firestore failed: the network '
                'request to Google failed.", "operation": "connect to Firestore", '
                '"category": "the network request to Google failed", "http_status": null, '
                '"reason": null} [cause=None, context=TransportError, suppressed=True]'
            ),
            "client_factory('(default)', None)",
            (
                "ValueError: raised GcpError: connect to Firestore failed: unexpected ValueError. "
                '{"error": "connect to Firestore failed: unexpected ValueError.", '
                '"operation": "connect to Firestore", "category": "unexpected '
                'ValueError", "http_status": null, "reason": null} [cause=None, '
                "context=ValueError, suppressed=True]"
            ),
        ],
        "close": [
            "close before use: returned None",
            "firestore.client_factory('(default)', None)",
            "open: returned <FirestoreClient>",
            "firestore.close()",
            "close: returned None",
            "close again: returned None",
            "failing.client_factory('(default)', None)",
            "open failing: returned <FirestoreClient>",
            "failing.close()",
            (
                "close failing: raised GcpError: close Firestore client failed: the service is "
                'unavailable (HTTP 503). {"error": "close Firestore client failed: the service '
                'is unavailable (HTTP 503).", "operation": "close Firestore client", '
                '"category": "the service is unavailable", "http_status": 503, "reason": '
                "null} [cause=None, context=ServiceUnavailable, suppressed=True]"
            ),
            "failing.close()",
            "close failing again: returned None",
            "managed.client_factory('(default)', None)",
            "managed.close()",
            "context manager: returned 'closed on exit'",
            "open a client without close: returned <no close>",
            "close a client without close: returned None",
        ],
    },
    "firestore_database": {
        "native": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: returned {'database': '(default)', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': 'STANDARD', 'free_tier': True, "
                "'delete_protection': 'DELETE_PROTECTION_DISABLED', 'point_in_time_recovery': "
                "'POINT_IN_TIME_RECOVERY_DISABLED', 'warnings': []}"
            ),
        ],
        "point-in-time recovery": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: returned {'database': '(default)', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': 'STANDARD', 'free_tier': True, "
                "'delete_protection': 'DELETE_PROTECTION_DISABLED', 'point_in_time_recovery': "
                "'POINT_IN_TIME_RECOVERY_ENABLED', 'warnings': ['point-in-time recovery is "
                "enabled (a paid feature); disable it']}"
            ),
        ],
        "minimal": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: returned {'database': '(default)', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': None, 'free_tier': None, 'delete_protection': "
                "None, 'point_in_time_recovery': None, 'warnings': []}"
            ),
        ],
        "datastore mode": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpPolicyError: The database is not in Firestore Native mode. "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "other location": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpPolicyError: The database's actual location differs from "
                "FIRESTORE_LOCATION; refusing an ambiguous target. [cause=None, context=None, "
                "suppressed=False]"
            ),
        ],
        "no type": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpPolicyError: The database is not in Firestore Native mode. "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "permission denied": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpError: read database failed: permission denied (HTTP 403, "
                'reason IAM_PERMISSION_DENIED). {"error": "read database failed: permission '
                'denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": "read '
                'database", "category": "permission denied", "http_status": 403, '
                '"reason": "IAM_PERMISSION_DENIED"} [cause=None, context=None, '
                "suppressed=False]"
            ),
        ],
        "api disabled": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpError: read database failed: the API is not enabled in the "
                'project (HTTP 403, reason SERVICE_DISABLED). {"error": "read database failed: '
                'the API is not enabled in the project (HTTP 403, reason SERVICE_DISABLED).", '
                '"operation": "read database", "category": "the API is not enabled in the '
                'project", "http_status": 403, "reason": "SERVICE_DISABLED"} [cause=None, '
                "context=None, suppressed=False]"
            ),
        ],
        "not found": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpError: read database failed: not found (HTTP 404). "
                '{"error": "read database failed: not found (HTTP 404).", "operation": '
                '"read database", "category": "not found", "http_status": 404, '
                '"reason": null} [cause=None, context=None, suppressed=False]'
            ),
        ],
        "server error": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpError: read database failed: a transient backend error (HTTP "
                '500). {"error": "read database failed: a transient backend error (HTTP '
                '500).", "operation": "read database", "category": "a transient backend '
                'error", "http_status": 500, "reason": null} [cause=None, context=None, '
                "suppressed=False]"
            ),
        ],
        "transport failure": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            (
                "database: raised GcpError: read database failed: the network request to Google "
                'failed. {"error": "read database failed: the network request to Google '
                'failed.", "operation": "read database", "category": "the network request '
                'to Google failed", "http_status": null, "reason": null} [cause=None, '
                "context=TransportError, suppressed=True]"
            ),
        ],
        "databases": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/example"
                "-db', None)"
            ),
            (
                "example-db: returned {'database': 'example-db', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': 'STANDARD', 'free_tier': True, "
                "'delete_protection': 'DELETE_PROTECTION_DISABLED', 'point_in_time_recovery': "
                "'POINT_IN_TIME_RECOVERY_DISABLED', 'warnings': []}"
            ),
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/example"
                "%2Fdb', None)"
            ),
            (
                "example/db: returned {'database': 'example/db', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': 'STANDARD', 'free_tier': True, "
                "'delete_protection': 'DELETE_PROTECTION_DISABLED', 'point_in_time_recovery': "
                "'POINT_IN_TIME_RECOVERY_DISABLED', 'warnings': []}"
            ),
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/example"
                "%20db', None)"
            ),
            (
                "example db: returned {'database': 'example db', 'location': 'nam5', 'type': "
                "'FIRESTORE_NATIVE', 'edition': 'STANDARD', 'free_tier': True, "
                "'delete_protection': 'DELETE_PROTECTION_DISABLED', 'point_in_time_recovery': "
                "'POINT_IN_TIME_RECOVERY_DISABLED', 'warnings': []}"
            ),
            (
                "no transport: raised GcpError: read database failed: no authorised transport was "
                'provided. {"error": "read database failed: no authorised transport was '
                'provided.", "operation": "read database", "category": "no authorised '
                'transport was provided", "http_status": null, "reason": null} [cause=None, '
                "context=None, suppressed=False]"
            ),
        ],
    },
    "firestore_reads": {
        "health": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            (
                "health, empty ledger: returned {'status': 'healthy', 'round_trip_ms': 125.0, "
                "'documents_read': 0, 'read_cost_note': 'a query that returns nothing is still "
                "billed one read'}"
            ),
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            (
                "health: returned {'status': 'healthy', 'round_trip_ms': 125.0, 'documents_read': "
                "1, 'read_cost_note': 'a query that returns nothing is still billed one read'}"
            ),
        ],
        "collections": [
            "firestore.collections()",
            "collection_names: returned ['dpl_publications', 'example_items']",
        ],
        "get": [
            "firestore.collection('example_items')",
            "firestore.example_items.document('b')",
            "firestore.example_items/b.get()",
            (
                "get: returned {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.document('zz')",
            "firestore.example_items/zz.get()",
            "get missing: returned None",
            "firestore.collection('example_items')",
            "firestore.example_items.document('empty')",
            "firestore.example_items/empty.get()",
            "get empty: returned {}",
        ],
        "queries": [
            "firestore.collection('example_items')",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "everything: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}, "
                "{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}, {'id': 'e', 'data': {'n': 4, 'tags': "
                "['y'], 'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}], "
                "'returned': 5, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.limit(2)",
            "firestore.example_items.get()",
            (
                "first page: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}], 'returned': 2, 'next_after': 'b'}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.limit(5)",
            "firestore.example_items.get()",
            (
                "last page: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}, "
                "{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}, {'id': 'e', 'data': {'n': 4, 'tags': "
                "['y'], 'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}], "
                "'returned': 5, 'next_after': 'e'}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '>=', 2))",
            "firestore.example_items.order_by('n', direction='DESCENDING')",
            "firestore.example_items.limit(2)",
            "firestore.example_items.get()",
            (
                "descending: returned {'documents': [{'id': 'e', 'data': {'n': 4, 'tags': ['y'], "
                "'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}, {'id': "
                "'d', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}], 'returned': 2, 'next_after': 'd'}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.order_by('label', direction='ASCENDING')",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "ascending: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}, "
                "{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}, {'id': 'e', 'data': {'n': 4, 'tags': "
                "['y'], 'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}], "
                "'returned': 5, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.order_by('n', direction='ASCENDING')",
            "firestore.collection('example_items')",
            "firestore.example_items.document('b')",
            "firestore.example_items/b.get()",
            "firestore.example_items.start_after(<snapshot example_items/b>)",
            "firestore.example_items.limit(2)",
            "firestore.example_items.get()",
            (
                "after a cursor: returned {'documents': [{'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}, "
                "{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}], 'returned': 2, 'next_after': 'd'}"
            ),
            "firestore.collection('example_items')",
            "firestore.collection('example_items')",
            "firestore.example_items.document('zz')",
            "firestore.example_items/zz.get()",
            (
                "after a missing cursor: raised GcpPolicyError: The pagination cursor names no "
                "document. [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            (
                "unsupported operator: raised ValueError: Unsupported Firestore operator '=~'. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "limit 0: raised ValueError: limit must be from 1 to 1000. [cause=None, "
                "context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.limit(1000)",
            "firestore.example_items.get()",
            (
                "limit 1000: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}, "
                "{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}, {'id': 'e', 'data': {'n': 4, 'tags': "
                "['y'], 'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}], "
                "'returned': 5, 'next_after': None}"
            ),
            (
                "limit 1001: raised ValueError: limit must be from 1 to 1000. [cause=None, "
                "context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '==', 2))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "==: returned {'documents': [{'id': 'c', 'data': {'n': 2, 'tags': ['y'], "
                "'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}], "
                "'returned': 1, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '!=', 2))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "!=: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'd', 'data': {'n': 3, 'tags': "
                "['x', 'y'], 'nested': {'k': 3, 'list': [3, {'deep': True}]}, 'label': 'item "
                "3'}}, {'id': 'e', 'data': {'n': 4, 'tags': ['y'], 'nested': {'k': 4, 'list': [4, "
                "{'deep': True}]}, 'label': 'item 4'}}], 'returned': 4, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '<', 2))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "<: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], 'nested': "
                "{'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': 'b', 'data': "
                "{'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, {'deep': True}]}, "
                "'label': 'item 1'}}], 'returned': 2, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '<=', 2))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "<=: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'b', 'data': {'n': 1, 'tags': ['x', 'y'], 'nested': {'k': 1, 'list': [1, "
                "{'deep': True}]}, 'label': 'item 1'}}, {'id': 'c', 'data': {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}}], "
                "'returned': 3, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '>', 2))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                ">: returned {'documents': [{'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], "
                "'nested': {'k': 3, 'list': [3, {'deep': True}]}, 'label': 'item 3'}}, {'id': "
                "'e', 'data': {'n': 4, 'tags': ['y'], 'nested': {'k': 4, 'list': [4, {'deep': "
                "True}]}, 'label': 'item 4'}}], 'returned': 2, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', 'in', [1, 3]))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "in: returned {'documents': [{'id': 'b', 'data': {'n': 1, 'tags': ['x', 'y'], "
                "'nested': {'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item 1'}}, {'id': "
                "'d', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, "
                "{'deep': True}]}, 'label': 'item 3'}}], 'returned': 2, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', 'not-in', [1, 3]))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "not-in: returned {'documents': [{'id': 'a', 'data': {'n': 0, 'tags': ['y'], "
                "'nested': {'k': 0, 'list': [0, {'deep': True}]}, 'label': 'item 0'}}, {'id': "
                "'c', 'data': {'n': 2, 'tags': ['y'], 'nested': {'k': 2, 'list': [2, {'deep': "
                "True}]}, 'label': 'item 2'}}, {'id': 'e', 'data': {'n': 4, 'tags': ['y'], "
                "'nested': {'k': 4, 'list': [4, {'deep': True}]}, 'label': 'item 4'}}], "
                "'returned': 3, 'next_after': None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('tags', 'array-contains', 'x'))",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "array-contains: returned {'documents': [{'id': 'b', 'data': {'n': 1, 'tags': "
                "['x', 'y'], 'nested': {'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item "
                "1'}}, {'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, "
                "'list': [3, {'deep': True}]}, 'label': 'item 3'}}], 'returned': 2, 'next_after': "
                "None}"
            ),
            "firestore.collection('example_items')",
            (
                "firestore.example_items.where(filter=FieldFilter('tags', 'array-contains-any', "
                "['x', 'z']))"
            ),
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "array-contains-any: returned {'documents': [{'id': 'b', 'data': {'n': 1, 'tags': "
                "['x', 'y'], 'nested': {'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item "
                "1'}}, {'id': 'd', 'data': {'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, "
                "'list': [3, {'deep': True}]}, 'label': 'item 3'}}], 'returned': 2, 'next_after': "
                "None}"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '>', 0))",
            "firestore.example_items.where(filter=FieldFilter('n', '<', 4))",
            "firestore.example_items.order_by('n', direction='ASCENDING')",
            "firestore.example_items.limit(100)",
            "firestore.example_items.get()",
            (
                "two filters: returned {'documents': [{'id': 'b', 'data': {'n': 1, 'tags': ['x', "
                "'y'], 'nested': {'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item 1'}}, "
                "{'id': 'c', 'data': {'n': 2, 'tags': ['y'], 'nested': {'k': 2, 'list': [2, "
                "{'deep': True}]}, 'label': 'item 2'}}, {'id': 'd', 'data': {'n': 3, 'tags': "
                "['x', 'y'], 'nested': {'k': 3, 'list': [3, {'deep': True}]}, 'label': 'item "
                "3'}}], 'returned': 3, 'next_after': None}"
            ),
        ],
        "aggregations": [
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            "count: returned 5",
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '>', 2))",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            "count filtered: returned 2",
            "firestore.collection('example_items')",
            "firestore.example_items.sum('n', alias='value')",
            "firestore.example_items.sum.get()",
            "sum: returned 10",
            "firestore.collection('example_items')",
            "firestore.example_items.avg('n', alias='value')",
            "firestore.example_items.avg.get()",
            "avg: returned 2.0",
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('tags', 'array-contains', 'x'))",
            "firestore.example_items.avg('n', alias='value')",
            "firestore.example_items.avg.get()",
            "avg filtered: returned 2.0",
            "firestore.collection('example_items')",
            "firestore.example_items.where(filter=FieldFilter('n', '>', 10))",
            "firestore.example_items.avg('n', alias='value')",
            "firestore.example_items.avg.get()",
            "avg of nothing: returned None",
            "firestore.collection('example_items')",
            "firestore.example_items.sum('missing', alias='value')",
            "firestore.example_items.sum.get()",
            "sum of a missing field: returned 0",
            (
                "sum without a field: raised ValueError: sum needs a field. [cause=None, "
                "context=None, suppressed=False]"
            ),
            (
                "avg with an empty field: raised ValueError: avg needs a field. [cause=None, "
                "context=None, suppressed=False]"
            ),
            (
                "max: raised ValueError: Unsupported aggregation 'max'. [cause=None, "
                "context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            (
                "count with a bad operator: raised ValueError: Unsupported Firestore operator "
                "'like'. [cause=None, context=None, suppressed=False]"
            ),
        ],
        "counts": [
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            "count 5: returned 5",
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            "count 0.0: returned 0",
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            "count 3.0: returned 3",
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            (
                "count 2.5: raised GcpError: count aggregation failed: the count was not a "
                'non-negative integer. {"error": "count aggregation failed: the count was not '
                'a non-negative integer.", "operation": "count aggregation", "category": '
                '"the count was not a non-negative integer", "http_status": null, "reason": '
                "null} [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            (
                "count -1: raised GcpError: count aggregation failed: the count was not a "
                'non-negative integer. {"error": "count aggregation failed: the count was not '
                'a non-negative integer.", "operation": "count aggregation", "category": '
                '"the count was not a non-negative integer", "http_status": null, "reason": '
                "null} [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            (
                "count True: raised GcpError: count aggregation failed: the count was not a "
                'non-negative integer. {"error": "count aggregation failed: the count was not '
                'a non-negative integer.", "operation": "count aggregation", "category": '
                '"the count was not a non-negative integer", "http_status": null, "reason": '
                "null} [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            (
                "count '3': raised GcpError: count aggregation failed: the count was not a "
                'non-negative integer. {"error": "count aggregation failed: the count was not '
                'a non-negative integer.", "operation": "count aggregation", "category": '
                '"the count was not a non-negative integer", "http_status": null, "reason": '
                "null} [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.count(alias='value')",
            "firestore.example_items.count.get()",
            (
                "count None: raised GcpError: count aggregation failed: the count was not a "
                'non-negative integer. {"error": "count aggregation failed: the count was not '
                'a non-negative integer.", "operation": "count aggregation", "category": '
                '"the count was not a non-negative integer", "http_status": null, "reason": '
                "null} [cause=None, context=None, suppressed=False]"
            ),
        ],
        "documents": [
            "firestore.collection('example_items')",
            "firestore.example_items.limit(1000)",
            "firestore.example_items.get()",
            (
                "documents: returned [{'n': 0, 'tags': ['y'], 'nested': {'k': 0, 'list': [0, "
                "{'deep': True}]}, 'label': 'item 0'}, {'n': 1, 'tags': ['x', 'y'], 'nested': "
                "{'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item 1'}, {'n': 2, 'tags': "
                "['y'], 'nested': {'k': 2, 'list': [2, {'deep': True}]}, 'label': 'item 2'}, "
                "{'n': 3, 'tags': ['x', 'y'], 'nested': {'k': 3, 'list': [3, {'deep': True}]}, "
                "'label': 'item 3'}, {'n': 4, 'tags': ['y'], 'nested': {'k': 4, 'list': [4, "
                "{'deep': True}]}, 'label': 'item 4'}]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.limit(2)",
            "firestore.example_items.get()",
            (
                "documents limit 2: returned [{'n': 0, 'tags': ['y'], 'nested': {'k': 0, 'list': "
                "[0, {'deep': True}]}, 'label': 'item 0'}, {'n': 1, 'tags': ['x', 'y'], 'nested': "
                "{'k': 1, 'list': [1, {'deep': True}]}, 'label': 'item 1'}]"
            ),
            (
                "documents limit 0: raised ValueError: limit must be from 1 to 1000. [cause=None, "
                "context=None, suppressed=False]"
            ),
            (
                "documents limit 1001: raised ValueError: limit must be from 1 to 1000. "
                "[cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('example_published')",
            "firestore.example_published.limit(10)",
            "firestore.example_published.get()",
            (
                "read_all: returned [{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, "
                "'value': None}, {'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, "
                "'value': 1.25}, {'_id': '[\"ESP\",2020]', 'country': 'ESP', 'year': 2020, "
                "'nested': {'a': [1, 2]}}]"
            ),
            "firestore.collection('example_published')",
            "firestore.example_published.limit(1)",
            "firestore.example_published.get()",
            (
                "read_all limit 1: returned [{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': "
                "2021, 'value': None}]"
            ),
            "firestore.collection('example_items')",
            "firestore.example_items.limit(10)",
            "firestore.example_items.get()",
            (
                "read_all mismatched: raised DocumentRejectedError: A document's ID does not "
                "match its _id field. [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1000)",
            "firestore.dpl_publications.get()",
            "ledger: returned [{'_id': 'entry', 'dataset_id': 'example.episodes'}]",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "ledger limit 1: returned [{'_id': 'entry', 'dataset_id': 'example.episodes'}]",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.document('entry')",
            "firestore.dpl_publications/entry.get()",
            "ledger_get: returned {'_id': 'entry', 'dataset_id': 'example.episodes'}",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.document('missing')",
            "firestore.dpl_publications/missing.get()",
            "ledger_get missing: returned None",
        ],
        "contracts": [
            "firestore.collection('example_items')",
            "firestore.example_items.limit(1)",
            "firestore.example_items.get()",
            "collection_exists: returned True",
            "firestore.collection('example_empty')",
            "firestore.example_empty.limit(1)",
            "firestore.example_empty.get()",
            "collection_exists empty: returned False",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('mapping')",
            "firestore.dpl_contracts/mapping.get()",
            "validator mapping: returned {'type': 'object', 'required': ['_id']}",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('null')",
            "firestore.dpl_contracts/null.get()",
            "validator null: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('list')",
            "firestore.dpl_contracts/list.get()",
            "validator list: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('absent')",
            "firestore.dpl_contracts/absent.get()",
            "validator absent: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('missing')",
            "firestore.dpl_contracts/missing.get()",
            "validator missing: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('broken')",
            "firestore.dpl_contracts/broken.get()",
            (
                "validator broken: raised JSONDecodeError: Expecting property name enclosed in "
                "double quotes: line 1 column 2 (char 1) [cause=None, context=None, "
                "suppressed=False]"
            ),
        ],
    },
    "firestore_writes": {
        "contracts": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('example_items')",
            "firestore.dpl_contracts/example_items.get()",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('example_items')",
            (
                "firestore.dpl_contracts/example_items.create({'collection': 'example_items', "
                "'schema_json': "
                '\'{"properties":{"_id":{"type":"string"},"year":{"type":"integer"}},'
                '"required":["_id","country","year"],"type":"object"}\', '
                "'enforced_by': 'data-platform-lab'})"
            ),
            "ensure_collection new: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('example_items')",
            "firestore.dpl_contracts/example_items.get()",
            "ensure_collection same: returned None",
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('example_items')",
            "firestore.dpl_contracts/example_items.get()",
            (
                "ensure_collection changed: raised DocumentRejectedError: The recorded contract "
                "of this collection differs. [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('dpl_contracts')",
            "firestore.dpl_contracts.document('example_items')",
            "firestore.dpl_contracts/example_items.get()",
            (
                "validator: returned {'properties': {'_id': {'type': 'string'}, 'year': {'type': "
                "'integer'}}, 'required': ['_id', 'country', 'year'], 'type': 'object'}"
            ),
            (
                "{'dpl_contracts': {'example_items': {'collection': 'example_items', "
                "'schema_json': "
                '\'{"properties":{"_id":{"type":"string"},"year":{"type":"integer"}},'
                '"required":["_id","country","year"],"type":"object"}\', '
                "'enforced_by': 'data-platform-lab'}}}"
            ),
        ],
        "documents": [
            (
                "check_document: returned "
                "'b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17'"
            ),
            (
                "check_document without _id: raised DocumentRejectedError: A document lacks its "
                "key-derived _id. [cause=None, context=None, suppressed=False]"
            ),
            (
                "check_document too large: raised DocumentRejectedError: A document exceeds "
                "Firestore's 1 MiB limit. [cause=None, context=None, suppressed=False]"
            ),
            (
                "check_document near the limit: returned "
                "'2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881'"
            ),
        ],
        "upserts": [
            (
                "upsert batch size 0: raised ValueError: batch_size must be from 1 to 500. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "upsert batch size 501: raised ValueError: batch_size must be from 1 to 500. "
                "[cause=None, context=None, suppressed=False]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.batch()",
            (
                "firestore.example_items.document('b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f"
                "01e5638ae06a3dd17')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17>, "
                "{'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5})"
            ),
            (
                "firestore.example_items.document('b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe"
                "3ad3ebda26655a67d')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d>, "
                "{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625})"
            ),
            "firestore.batch.commit()",
            "firestore.batch()",
            (
                "firestore.example_items.document('92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d"
                "69ef5ce7b818e4a0b')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d69ef5ce7b818e4a0b>, "
                "{'_id': '[\"PRT\",2022]', 'country': 'PRT', 'year': 2022, 'value': 252.75})"
            ),
            (
                "firestore.example_items.document('c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62"
                "c8a2b68a2a342cdd5')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62c8a2b68a2a342cdd5>, "
                "{'_id': '[\"PRT\",2023]', 'country': 'PRT', 'year': 2023, 'value': 252.875})"
            ),
            "firestore.batch.commit()",
            "firestore.batch()",
            (
                "firestore.example_items.document('cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e"
                "6e2261e7c3faff917')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e6e2261e7c3faff917>, "
                "{'_id': '[\"PRT\",2024]', 'country': 'PRT', 'year': 2024, 'value': 253.0})"
            ),
            "firestore.batch.commit()",
            "upsert batches of 2: returned 5",
            "firestore.collection('example_items')",
            "firestore.batch()",
            (
                "firestore.example_items.document('b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f"
                "01e5638ae06a3dd17')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17>, "
                "{'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5})"
            ),
            (
                "firestore.example_items.document('b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe"
                "3ad3ebda26655a67d')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d>, "
                "{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625})"
            ),
            (
                "firestore.example_items.document('92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d"
                "69ef5ce7b818e4a0b')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d69ef5ce7b818e4a0b>, "
                "{'_id': '[\"PRT\",2022]', 'country': 'PRT', 'year': 2022, 'value': 252.75})"
            ),
            (
                "firestore.example_items.document('c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62"
                "c8a2b68a2a342cdd5')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62c8a2b68a2a342cdd5>, "
                "{'_id': '[\"PRT\",2023]', 'country': 'PRT', 'year': 2023, 'value': 252.875})"
            ),
            (
                "firestore.example_items.document('cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e"
                "6e2261e7c3faff917')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e6e2261e7c3faff917>, "
                "{'_id': '[\"PRT\",2024]', 'country': 'PRT', 'year': 2024, 'value': 253.0})"
            ),
            "firestore.batch.commit()",
            "upsert again: returned 5",
            "firestore.collection('example_items')",
            "upsert nothing: returned 0",
            (
                "upsert a document without _id: raised DocumentRejectedError: A document lacks "
                "its key-derived _id. [cause=None, context=None, suppressed=False]"
            ),
            (
                "{'example_items': "
                "{'b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17': {'_id': "
                "'[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5}, "
                "'b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d': {'_id': "
                "'[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625}, "
                "'92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d69ef5ce7b818e4a0b': {'_id': "
                "'[\"PRT\",2022]', 'country': 'PRT', 'year': 2022, 'value': 252.75}, "
                "'c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62c8a2b68a2a342cdd5': {'_id': "
                "'[\"PRT\",2023]', 'country': 'PRT', 'year': 2023, 'value': 252.875}, "
                "'cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e6e2261e7c3faff917': {'_id': "
                "'[\"PRT\",2024]', 'country': 'PRT', 'year': 2024, 'value': 253.0}}}"
            ),
        ],
        "partial writes": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.batch()",
            (
                "firestore.example_items.document('b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f"
                "01e5638ae06a3dd17')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17>, "
                "{'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5})"
            ),
            (
                "firestore.example_items.document('b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe"
                "3ad3ebda26655a67d')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d>, "
                "{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625})"
            ),
            "firestore.batch.commit()",
            "firestore.batch()",
            (
                "firestore.example_items.document('92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d"
                "69ef5ce7b818e4a0b')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d69ef5ce7b818e4a0b>, "
                "{'_id': '[\"PRT\",2022]', 'country': 'PRT', 'year': 2022, 'value': 252.75})"
            ),
            (
                "firestore.example_items.document('c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62"
                "c8a2b68a2a342cdd5')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62c8a2b68a2a342cdd5>, "
                "{'_id': '[\"PRT\",2023]', 'country': 'PRT', 'year': 2023, 'value': 252.875})"
            ),
            "firestore.batch.commit()",
            (
                "second batch fails: raised PartialWriteError: batch write failed: permission "
                "denied; 2 of 5 documents were committed before the failure (each batch is "
                "atomic, the publication is not; replay to converge) (HTTP 403, reason "
                'accessDenied). {"error": "batch write failed: permission denied; 2 of 5 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge) (HTTP 403, reason accessDenied).", '
                '"operation": "batch write", "category": "permission denied; 2 of 5 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge)", "http_status": 403, "reason": '
                '"accessDenied"} written=2 total=5 [cause=None, context=GcpError, '
                "suppressed=True]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.batch()",
            (
                "firestore.example_items.document('b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f"
                "01e5638ae06a3dd17')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17>, "
                "{'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5})"
            ),
            (
                "firestore.example_items.document('b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe"
                "3ad3ebda26655a67d')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d>, "
                "{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625})"
            ),
            "firestore.batch.commit()",
            (
                "first batch fails: raised PartialWriteError: batch write failed: the Firestore "
                "free daily quota is exhausted; 0 of 5 documents were committed before the "
                "failure (each batch is atomic, the publication is not; replay to converge) (HTTP "
                '429). {"error": "batch write failed: the Firestore free daily quota is '
                "exhausted; 0 of 5 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge) (HTTP 429).", '
                '"operation": "batch write", "category": "the Firestore free daily quota '
                "is exhausted; 0 of 5 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge)", "http_status": 429, '
                '"reason": null} written=0 total=5 [cause=None, context=GcpError, '
                "suppressed=True]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.batch()",
            (
                "firestore.example_items.document('b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f"
                "01e5638ae06a3dd17')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b875453bf1a1572bd6cdc51111df8c4940d12a384cf239f01e5638ae06a3dd17>, "
                "{'_id': '[\"PRT\",2020]', 'country': 'PRT', 'year': 2020, 'value': 252.5})"
            ),
            (
                "firestore.example_items.document('b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe"
                "3ad3ebda26655a67d')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/b54cc4eda5ef05d9f45862b384de12de105edf1ccc05dbe3ad3ebda26655a67d>, "
                "{'_id': '[\"PRT\",2021]', 'country': 'PRT', 'year': 2021, 'value': 252.625})"
            ),
            "firestore.batch.commit()",
            "firestore.batch()",
            (
                "firestore.example_items.document('92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d"
                "69ef5ce7b818e4a0b')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/92fdf6e25b72cd7f9e08c5c7f92570fd76ea5ed0eee810d69ef5ce7b818e4a0b>, "
                "{'_id': '[\"PRT\",2022]', 'country': 'PRT', 'year': 2022, 'value': 252.75})"
            ),
            (
                "firestore.example_items.document('c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62"
                "c8a2b68a2a342cdd5')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/c60d432f33341a1b27a0c9de252dcf55bc400be75c30e62c8a2b68a2a342cdd5>, "
                "{'_id': '[\"PRT\",2023]', 'country': 'PRT', 'year': 2023, 'value': 252.875})"
            ),
            "firestore.batch.commit()",
            "firestore.batch()",
            (
                "firestore.example_items.document('cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e"
                "6e2261e7c3faff917')"
            ),
            (
                "firestore.batch.set(<document "
                "example_items/cc9fed8cc19dc946f670d85e902caf6e192eef77550c22e6e2261e7c3faff917>, "
                "{'_id': '[\"PRT\",2024]', 'country': 'PRT', 'year': 2024, 'value': 253.0})"
            ),
            "firestore.batch.commit()",
            (
                "last batch fails: raised PartialWriteError: batch write failed: the service is "
                "unavailable; 4 of 5 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge) (HTTP 503). {"error": '
                '"batch write failed: the service is unavailable; 4 of 5 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge) (HTTP 503).", "operation": "batch write", "category": '
                '"the service is unavailable; 4 of 5 documents were committed before the failure '
                '(each batch is atomic, the publication is not; replay to converge)", '
                '"http_status": 503, "reason": null} written=4 total=5 [cause=None, '
                "context=GcpError, suppressed=True]"
            ),
        ],
        "creates and deletes": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.example_items.document('doc-1')",
            "firestore.example_items/doc-1.create({'n': 1})",
            "create: returned None",
            "firestore.collection('example_items')",
            "firestore.example_items.document('doc-1')",
            "firestore.example_items/doc-1.create({'n': 2})",
            (
                "create again: raised GcpError: create document failed: already exists (HTTP "
                '409). {"error": "create document failed: already exists (HTTP 409).", '
                '"operation": "create document", "category": "already exists", '
                '"http_status": 409, "reason": null} [cause=None, context=AlreadyExists, '
                "suppressed=True]"
            ),
            (
                "create with a slash: raised DocumentRejectedError: Document IDs may not be empty "
                "or contain '/'. [cause=None, context=None, suppressed=False]"
            ),
            (
                "create without an ID: raised DocumentRejectedError: Document IDs may not be "
                "empty or contain '/'. [cause=None, context=None, suppressed=False]"
            ),
            (
                "create too large: raised DocumentRejectedError: A document exceeds Firestore's 1 "
                "MiB limit. [cause=None, context=None, suppressed=False]"
            ),
            (
                "create reserved: raised DocumentRejectedError: Field names matching __*__ are "
                "reserved by Firestore. [cause=None, context=None, suppressed=False]"
            ),
            "firestore.collection('dpl_probes/run/items')",
            "firestore.dpl_probes/run/items.document('x')",
            "firestore.dpl_probes/run/items/x.create({'n': 1})",
            "create nested: returned None",
            "firestore.collection('dpl_publications')",
            (
                "firestore.dpl_publications.document('example.episodes@46017fc300895d866218b54ccb4"
                "88f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "firestore.dpl_publications/example.episodes@46017fc300895d866218b54ccb488f940d0ba"
                "95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example.episodes@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b48"
                "1', 'dataset_id': 'example.episodes', 'rows': 3})"
            ),
            "ledger_insert: returned None",
            "firestore.collection('dpl_publications')",
            (
                "firestore.dpl_publications.document('example.episodes@46017fc300895d866218b54ccb4"
                "88f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "firestore.dpl_publications/example.episodes@46017fc300895d866218b54ccb488f940d0ba"
                "95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example.episodes@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b48"
                "1', 'dataset_id': 'example.episodes', 'rows': 3})"
            ),
            (
                "ledger_insert again: raised GcpError: record acceptance failed: already exists "
                '(HTTP 409). {"error": "record acceptance failed: already exists (HTTP '
                '409).", "operation": "record acceptance", "category": "already exists", '
                '"http_status": 409, "reason": null} [cause=None, context=AlreadyExists, '
                "suppressed=True]"
            ),
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.document('7')",
            "firestore.dpl_publications/7.create({'_id': 7, 'n': 1})",
            "ledger_insert numeric _id: returned None",
            "firestore.collection('example_items')",
            "firestore.example_items.document('doc-1')",
            "firestore.example_items/doc-1.delete()",
            "delete: returned None",
            "firestore.collection('example_items')",
            "firestore.example_items.document('doc-1')",
            "firestore.example_items/doc-1.delete()",
            "delete missing: returned None",
            (
                "{'example_items': {}, 'dpl_probes/run/items': {'x': {'n': 1}}, "
                "'dpl_publications': "
                "{'example.episodes@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b4"
                "81': {'_id': "
                "'example.episodes@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b48"
                "1', 'dataset_id': 'example.episodes', 'rows': 3}, '7': {'_id': 7, 'n': 1}}}"
            ),
        ],
        "transactions": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.example_items.document('new')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/new.get(transaction=<transaction>)",
            ("firestore.transaction.set(<document example_items/new>, {'counter': 1}, merge=True)"),
            "firestore.transaction.commit()",
            "increment new: returned 1",
            "firestore.collection('example_items')",
            "firestore.example_items.document('new')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/new.get(transaction=<transaction>)",
            ("firestore.transaction.set(<document example_items/new>, {'counter': 2}, merge=True)"),
            "firestore.transaction.commit()",
            "increment new again: returned 2",
            "firestore.collection('example_items')",
            "firestore.example_items.document('counted')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/counted.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document example_items/counted>, {'counter': 6}, "
                "merge=True)"
            ),
            "firestore.transaction.commit()",
            "increment counted: returned 6",
            "firestore.collection('example_items')",
            "firestore.example_items.document('plain')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/plain.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document example_items/plain>, {'counter': 1}, "
                "merge=True)"
            ),
            "firestore.transaction.commit()",
            "increment plain: returned 1",
            (
                "{'example_items': {'counted': {'counter': 6, 'other': 'kept'}, 'plain': "
                "{'other': 'kept', 'counter': 1}, 'new': {'counter': 2}}}"
            ),
        ],
        "transaction failures": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.example_items.document('x')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/x.get(transaction=<transaction>)",
            "firestore.transaction.set(<document example_items/x>, {'counter': 1}, merge=True)",
            "firestore.transaction.commit()",
            (
                "commit fails: raised GcpError: transaction failed: the service is unavailable "
                '(HTTP 503). {"error": "transaction failed: the service is unavailable (HTTP '
                '503).", "operation": "transaction", "category": "the service is '
                'unavailable", "http_status": 503, "reason": null} [cause=None, '
                "context=ServiceUnavailable, suppressed=True]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.example_items.document('x')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.example_items/x.get(transaction=<transaction>)",
            (
                "read fails: raised GcpError: transaction failed: permission denied (HTTP 403, "
                'reason IAM_PERMISSION_DENIED). {"error": "transaction failed: permission '
                'denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": '
                '"transaction", "category": "permission denied", "http_status": 403, '
                '"reason": "IAM_PERMISSION_DENIED"} [cause=None, context=PermissionDenied, '
                "suppressed=True]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('example_items')",
            "firestore.example_items.document('x')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            (
                "transaction refused: raised GcpError: transaction failed: permission denied "
                '(HTTP 403, reason accessDenied). {"error": "transaction failed: permission '
                'denied (HTTP 403, reason accessDenied).", "operation": "transaction", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
        ],
    },
    "firestore_failures": {
        "Forbidden (code, errors)": [
            (
                "health: raised GcpError: health read failed: permission denied (HTTP 403, reason "
                'accessDenied). {"error": "health read failed: permission denied (HTTP 403, '
                'reason accessDenied).", "operation": "health read", "category": '
                '"permission denied", "http_status": 403, "reason": "accessDenied"} '
                "[cause=None, context=Forbidden, suppressed=True]"
            ),
            (
                "collection_names: raised GcpError: list collections failed: permission denied "
                '(HTTP 403, reason accessDenied). {"error": "list collections failed: '
                'permission denied (HTTP 403, reason accessDenied).", "operation": "list '
                'collections", "category": "permission denied", "http_status": 403, '
                '"reason": "accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "get: raised GcpError: read document failed: permission denied (HTTP 403, reason "
                'accessDenied). {"error": "read document failed: permission denied (HTTP 403, '
                'reason accessDenied).", "operation": "read document", "category": '
                '"permission denied", "http_status": 403, "reason": "accessDenied"} '
                "[cause=None, context=Forbidden, suppressed=True]"
            ),
            (
                "query: raised GcpError: query failed: permission denied (HTTP 403, reason "
                'accessDenied). {"error": "query failed: permission denied (HTTP 403, reason '
                'accessDenied).", "operation": "query", "category": "permission denied", '
                '"http_status": 403, "reason": "accessDenied"} [cause=None, '
                "context=Forbidden, suppressed=True]"
            ),
            (
                "query after: raised GcpError: read cursor failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "read cursor failed: permission denied (HTTP '
                '403, reason accessDenied).", "operation": "read cursor", "category": '
                '"permission denied", "http_status": 403, "reason": "accessDenied"} '
                "[cause=None, context=Forbidden, suppressed=True]"
            ),
            (
                "count: raised GcpError: count aggregation failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "count aggregation failed: permission denied '
                '(HTTP 403, reason accessDenied).", "operation": "count aggregation", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "collection_exists: raised GcpError: check collection failed: permission denied "
                '(HTTP 403, reason accessDenied). {"error": "check collection failed: '
                'permission denied (HTTP 403, reason accessDenied).", "operation": "check '
                'collection", "category": "permission denied", "http_status": 403, '
                '"reason": "accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "documents: raised GcpError: read documents failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "read documents failed: permission denied '
                '(HTTP 403, reason accessDenied).", "operation": "read documents", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "ensure_collection: raised GcpError: read document failed: permission denied "
                '(HTTP 403, reason accessDenied). {"error": "read document failed: permission '
                'denied (HTTP 403, reason accessDenied).", "operation": "read document", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: permission denied; 0 of 1 "
                "documents were committed before the failure (each batch is atomic, the "
                "publication is not; replay to converge) (HTTP 403, reason accessDenied). "
                '{"error": "batch write failed: permission denied; 0 of 1 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge) (HTTP 403, reason accessDenied).", "operation": "batch '
                'write", "category": "permission denied; 0 of 1 documents were committed '
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge)", "http_status": 403, "reason": "accessDenied"} written=0 '
                "total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "create: raised GcpError: create document failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "create document failed: permission denied '
                '(HTTP 403, reason accessDenied).", "operation": "create document", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "ledger_insert: raised GcpError: record acceptance failed: permission denied "
                '(HTTP 403, reason accessDenied). {"error": "record acceptance failed: '
                'permission denied (HTTP 403, reason accessDenied).", "operation": "record '
                'acceptance", "category": "permission denied", "http_status": 403, '
                '"reason": "accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "delete: raised GcpError: delete document failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "delete document failed: permission denied '
                '(HTTP 403, reason accessDenied).", "operation": "delete document", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "increment: raised GcpError: transaction failed: permission denied (HTTP 403, "
                'reason accessDenied). {"error": "transaction failed: permission denied (HTTP '
                '403, reason accessDenied).", "operation": "transaction", "category": '
                '"permission denied", "http_status": 403, "reason": "accessDenied"} '
                "[cause=None, context=Forbidden, suppressed=True]"
            ),
            (
                "close: raised GcpError: close Firestore client failed: permission denied (HTTP "
                '403, reason accessDenied). {"error": "close Firestore client failed: '
                'permission denied (HTTP 403, reason accessDenied).", "operation": "close '
                'Firestore client", "category": "permission denied", "http_status": 403, '
                '"reason": "accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
        ],
        "PermissionDenied (code, reason)": [
            (
                "get: raised GcpError: read document failed: permission denied (HTTP 403, reason "
                'IAM_PERMISSION_DENIED). {"error": "read document failed: permission denied '
                '(HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": "read document", '
                '"category": "permission denied", "http_status": 403, "reason": '
                '"IAM_PERMISSION_DENIED"} [cause=None, context=PermissionDenied, '
                "suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: permission denied; 0 of 1 "
                "documents were committed before the failure (each batch is atomic, the "
                "publication is not; replay to converge) (HTTP 403, reason "
                'IAM_PERMISSION_DENIED). {"error": "batch write failed: permission denied; 0 '
                "of 1 documents were committed before the failure (each batch is atomic, the "
                "publication is not; replay to converge) (HTTP 403, reason "
                'IAM_PERMISSION_DENIED).", "operation": "batch write", "category": '
                '"permission denied; 0 of 1 documents were committed before the failure (each '
                'batch is atomic, the publication is not; replay to converge)", "http_status": '
                '403, "reason": "IAM_PERMISSION_DENIED"} written=0 total=1 [cause=None, '
                "context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: permission denied (HTTP 403, "
                'reason IAM_PERMISSION_DENIED). {"error": "transaction failed: permission '
                'denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": '
                '"transaction", "category": "permission denied", "http_status": 403, '
                '"reason": "IAM_PERMISSION_DENIED"} [cause=None, context=PermissionDenied, '
                "suppressed=True]"
            ),
        ],
        "ResourceExhausted (code, message)": [
            (
                "get: raised GcpError: read document failed: the Firestore free daily quota is "
                'exhausted (HTTP 429). {"error": "read document failed: the Firestore free '
                'daily quota is exhausted (HTTP 429).", "operation": "read document", '
                '"category": "the Firestore free daily quota is exhausted", "http_status": '
                '429, "reason": null} [cause=None, context=ResourceExhausted, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the Firestore free daily "
                "quota is exhausted; 0 of 1 documents were committed before the failure (each "
                "batch is atomic, the publication is not; replay to converge) (HTTP 429). "
                '{"error": "batch write failed: the Firestore free daily quota is exhausted; 0 '
                "of 1 documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge) (HTTP 429).", "operation": "batch '
                'write", "category": "the Firestore free daily quota is exhausted; 0 of 1 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge)", "http_status": 429, "reason": '
                "null} written=0 total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the Firestore free daily quota "
                'is exhausted (HTTP 429). {"error": "transaction failed: the Firestore free '
                'daily quota is exhausted (HTTP 429).", "operation": "transaction", '
                '"category": "the Firestore free daily quota is exhausted", "http_status": '
                '429, "reason": null} [cause=None, context=ResourceExhausted, suppressed=True]'
            ),
        ],
        "ServiceUnavailable (code)": [
            (
                "get: raised GcpError: read document failed: the service is unavailable (HTTP "
                '503). {"error": "read document failed: the service is unavailable (HTTP '
                '503).", "operation": "read document", "category": "the service is '
                'unavailable", "http_status": 503, "reason": null} [cause=None, '
                "context=ServiceUnavailable, suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the service is "
                "unavailable; 0 of 1 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge) (HTTP 503). {"error": '
                '"batch write failed: the service is unavailable; 0 of 1 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge) (HTTP 503).", "operation": "batch write", "category": '
                '"the service is unavailable; 0 of 1 documents were committed before the failure '
                '(each batch is atomic, the publication is not; replay to converge)", '
                '"http_status": 503, "reason": null} written=0 total=1 [cause=None, '
                "context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the service is unavailable (HTTP "
                '503). {"error": "transaction failed: the service is unavailable (HTTP '
                '503).", "operation": "transaction", "category": "the service is '
                'unavailable", "http_status": 503, "reason": null} [cause=None, '
                "context=ServiceUnavailable, suppressed=True]"
            ),
        ],
        "Forbidden (code, message)": [
            (
                "get: raised GcpError: read document failed: the operation requires billing, "
                'which is disabled (blocked by policy) (HTTP 403). {"error": "read document '
                "failed: the operation requires billing, which is disabled (blocked by policy) "
                '(HTTP 403).", "operation": "read document", "category": "the operation '
                'requires billing, which is disabled (blocked by policy)", "http_status": 403, '
                '"reason": null} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the operation requires "
                "billing, which is disabled (blocked by policy); 0 of 1 documents were committed "
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge) (HTTP 403). {"error": "batch write failed: the operation requires '
                "billing, which is disabled (blocked by policy); 0 of 1 documents were committed "
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge) (HTTP 403).", "operation": "batch write", "category": "the '
                "operation requires billing, which is disabled (blocked by policy); 0 of 1 "
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge)", "http_status": 403, "reason": '
                "null} written=0 total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the operation requires billing, "
                'which is disabled (blocked by policy) (HTTP 403). {"error": "transaction '
                "failed: the operation requires billing, which is disabled (blocked by policy) "
                '(HTTP 403).", "operation": "transaction", "category": "the operation '
                'requires billing, which is disabled (blocked by policy)", "http_status": 403, '
                '"reason": null} [cause=None, context=Forbidden, suppressed=True]'
            ),
        ],
        "Unauthenticated (code)": [
            (
                "get: raised GcpError: read document failed: authentication failed (credentials "
                'missing, expired or revoked) (HTTP 401). {"error": "read document failed: '
                'authentication failed (credentials missing, expired or revoked) (HTTP 401).", '
                '"operation": "read document", "category": "authentication failed '
                '(credentials missing, expired or revoked)", "http_status": 401, "reason": '
                "null} [cause=None, context=Unauthenticated, suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: authentication failed "
                "(credentials missing, expired or revoked); 0 of 1 documents were committed "
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge) (HTTP 401). {"error": "batch write failed: authentication failed '
                "(credentials missing, expired or revoked); 0 of 1 documents were committed "
                "before the failure (each batch is atomic, the publication is not; replay to "
                'converge) (HTTP 401).", "operation": "batch write", "category": '
                '"authentication failed (credentials missing, expired or revoked); 0 of 1 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge)", "http_status": 401, "reason": '
                "null} written=0 total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: authentication failed "
                '(credentials missing, expired or revoked) (HTTP 401). {"error": "transaction '
                "failed: authentication failed (credentials missing, expired or revoked) (HTTP "
                '401).", "operation": "transaction", "category": "authentication failed '
                '(credentials missing, expired or revoked)", "http_status": 401, "reason": '
                "null} [cause=None, context=Unauthenticated, suppressed=True]"
            ),
        ],
        "NotFound (code)": [
            (
                'get: raised GcpError: read document failed: not found (HTTP 404). {"error": '
                '"read document failed: not found (HTTP 404).", "operation": "read '
                'document", "category": "not found", "http_status": 404, "reason": null} '
                "[cause=None, context=NotFound, suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: not found; 0 of 1 "
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge) (HTTP 404). {"error": "batch write '
                "failed: not found; 0 of 1 documents were committed before the failure (each "
                'batch is atomic, the publication is not; replay to converge) (HTTP 404).", '
                '"operation": "batch write", "category": "not found; 0 of 1 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge)", "http_status": 404, "reason": null} written=0 total=1 '
                "[cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: not found (HTTP 404). "
                '{"error": "transaction failed: not found (HTTP 404).", "operation": '
                '"transaction", "category": "not found", "http_status": 404, "reason": '
                "null} [cause=None, context=NotFound, suppressed=True]"
            ),
        ],
        "AlreadyExists (code)": [
            (
                "get: raised GcpError: read document failed: already exists (HTTP 409). "
                '{"error": "read document failed: already exists (HTTP 409).", "operation": '
                '"read document", "category": "already exists", "http_status": 409, '
                '"reason": null} [cause=None, context=AlreadyExists, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: already exists; 0 of 1 "
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge) (HTTP 409). {"error": "batch write '
                "failed: already exists; 0 of 1 documents were committed before the failure (each "
                'batch is atomic, the publication is not; replay to converge) (HTTP 409).", '
                '"operation": "batch write", "category": "already exists; 0 of 1 documents '
                "were committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge)", "http_status": 409, "reason": null} written=0 total=1 '
                "[cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: already exists (HTTP 409). "
                '{"error": "transaction failed: already exists (HTTP 409).", "operation": '
                '"transaction", "category": "already exists", "http_status": 409, '
                '"reason": null} [cause=None, context=AlreadyExists, suppressed=True]'
            ),
        ],
        "InvalidArgument (code, reason)": [
            (
                "get: raised GcpError: read document failed: the request was rejected as invalid "
                '(HTTP 400, reason invalid). {"error": "read document failed: the request was '
                'rejected as invalid (HTTP 400, reason invalid).", "operation": "read '
                'document", "category": "the request was rejected as invalid", '
                '"http_status": 400, "reason": "invalid"} [cause=None, '
                "context=InvalidArgument, suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the request was rejected "
                "as invalid; 0 of 1 documents were committed before the failure (each batch is "
                "atomic, the publication is not; replay to converge) (HTTP 400, reason invalid). "
                '{"error": "batch write failed: the request was rejected as invalid; 0 of 1 '
                "documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge) (HTTP 400, reason invalid).", '
                '"operation": "batch write", "category": "the request was rejected as '
                "invalid; 0 of 1 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge)", "http_status": 400, '
                '"reason": "invalid"} written=0 total=1 [cause=None, context=GcpError, '
                "suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the request was rejected as "
                'invalid (HTTP 400, reason invalid). {"error": "transaction failed: the '
                'request was rejected as invalid (HTTP 400, reason invalid).", "operation": '
                '"transaction", "category": "the request was rejected as invalid", '
                '"http_status": 400, "reason": "invalid"} [cause=None, '
                "context=InvalidArgument, suppressed=True]"
            ),
        ],
        "DeadlineExceeded ()": [
            (
                'get: raised GcpError: read document failed: the request timed out. {"error": '
                '"read document failed: the request timed out.", "operation": "read '
                'document", "category": "the request timed out", "http_status": null, '
                '"reason": null} [cause=None, context=DeadlineExceeded, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the request timed out; 0 "
                "of 1 documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge). {"error": "batch write failed: the '
                "request timed out; 0 of 1 documents were committed before the failure (each "
                'batch is atomic, the publication is not; replay to converge).", "operation": '
                '"batch write", "category": "the request timed out; 0 of 1 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge)", "http_status": null, "reason": null} written=0 '
                "total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the request timed out. "
                '{"error": "transaction failed: the request timed out.", "operation": '
                '"transaction", "category": "the request timed out", "http_status": null, '
                '"reason": null} [cause=None, context=DeadlineExceeded, suppressed=True]'
            ),
        ],
        "RetryError ()": [
            (
                "get: raised GcpError: read document failed: the request kept failing and its "
                'retries were exhausted. {"error": "read document failed: the request kept '
                'failing and its retries were exhausted.", "operation": "read document", '
                '"category": "the request kept failing and its retries were exhausted", '
                '"http_status": null, "reason": null} [cause=None, context=RetryError, '
                "suppressed=True]"
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: the request kept failing "
                "and its retries were exhausted; 0 of 1 documents were committed before the "
                "failure (each batch is atomic, the publication is not; replay to converge). "
                '{"error": "batch write failed: the request kept failing and its retries were '
                "exhausted; 0 of 1 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge).", "operation": "batch '
                'write", "category": "the request kept failing and its retries were '
                "exhausted; 0 of 1 documents were committed before the failure (each batch is "
                'atomic, the publication is not; replay to converge)", "http_status": null, '
                '"reason": null} written=0 total=1 [cause=None, context=GcpError, '
                "suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: the request kept failing and its "
                'retries were exhausted. {"error": "transaction failed: the request kept '
                'failing and its retries were exhausted.", "operation": "transaction", '
                '"category": "the request kept failing and its retries were exhausted", '
                '"http_status": null, "reason": null} [cause=None, context=RetryError, '
                "suppressed=True]"
            ),
        ],
        "ValueError ()": [
            (
                'get: raised GcpError: read document failed: unexpected ValueError. {"error": '
                '"read document failed: unexpected ValueError.", "operation": "read '
                'document", "category": "unexpected ValueError", "http_status": null, '
                '"reason": null} [cause=None, context=ValueError, suppressed=True]'
            ),
            (
                "upsert: raised PartialWriteError: batch write failed: unexpected ValueError; 0 "
                "of 1 documents were committed before the failure (each batch is atomic, the "
                'publication is not; replay to converge). {"error": "batch write failed: '
                "unexpected ValueError; 0 of 1 documents were committed before the failure (each "
                'batch is atomic, the publication is not; replay to converge).", "operation": '
                '"batch write", "category": "unexpected ValueError; 0 of 1 documents were '
                "committed before the failure (each batch is atomic, the publication is not; "
                'replay to converge)", "http_status": null, "reason": null} written=0 '
                "total=1 [cause=None, context=GcpError, suppressed=True]"
            ),
            (
                "increment: raised GcpError: transaction failed: unexpected ValueError. "
                '{"error": "transaction failed: unexpected ValueError.", "operation": '
                '"transaction", "category": "unexpected ValueError", "http_status": null, '
                '"reason": null} [cause=None, context=ValueError, suppressed=True]'
            ),
        ],
    },
    "publication_plans": {
        "plans": [
            (
                'sandbox: returned {"table": "indicators__46017fc30089", "qualified": '
                '"example-project-1.example_dataset.indicators__46017fc30089", "ledger_id": '
                '"example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d'
                'a0fa8db9b481", "schema": [["indicator_id", "STRING", "REQUIRED"], '
                '["date", "INT64", "REQUIRED"], ["value", "FLOAT64", "NULLABLE"], '
                '["observed", "DATE", "NULLABLE"], ["final", "BOOL", "NULLABLE"], '
                '["note", "STRING", "NULLABLE"]], "labels": {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089"}, '
                '"null_counts": [0, 0, 1, 1, 1, 1], "logical_bytes": 102, "content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"description": "{\\"catalog_sha256\\": '
                '\\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\\", '
                '\\"content_sha256\\": '
                '\\"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987\\", '
                '\\"dataset_id\\": \\"example-dataset.indicators\\", \\"key\\": '
                '[\\"indicator_id\\", \\"date\\"], \\"parquet_sha256\\": '
                '\\"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481\\", '
                '\\"publisher\\": \\"data-platform-lab\\"}"}'
            ),
            (
                'describe: returned {"dataset_id": "example-dataset.indicators", '
                '"catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481"}'
            ),
            (
                'standard: returned {"table": "indicators__46017fc30089", "qualified": '
                '"example-project-1.example_dataset.indicators__46017fc30089", "ledger_id": '
                '"example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d'
                'a0fa8db9b481", "schema": [["indicator_id", "STRING", "REQUIRED"], '
                '["date", "INT64", "REQUIRED"], ["value", "FLOAT64", "NULLABLE"], '
                '["observed", "DATE", "NULLABLE"], ["final", "BOOL", "NULLABLE"], '
                '["note", "STRING", "NULLABLE"]], "labels": {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089"}, '
                '"null_counts": [0, 0, 1, 1, 1, 1], "logical_bytes": 102, "content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"description": "{\\"catalog_sha256\\": '
                '\\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\\", '
                '\\"content_sha256\\": '
                '\\"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987\\", '
                '\\"dataset_id\\": \\"example-dataset.indicators\\", \\"key\\": '
                '[\\"indicator_id\\", \\"date\\"], \\"parquet_sha256\\": '
                '\\"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481\\", '
                '\\"publisher\\": \\"data-platform-lab\\"}"}'
            ),
            (
                'describe: returned {"dataset_id": "example-dataset.indicators", '
                '"catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "the dataset\'s default table expiration", "storage_note": '
                '"counts against the 10 GiB lifetime Sandbox allowance; deleting or expiring the '
                'table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481"}'
            ),
            (
                'wide: returned {"table": "indicators__46017fc30089", "qualified": '
                '"example-project-1.example_dataset.indicators__46017fc30089", "ledger_id": '
                '"example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d'
                'a0fa8db9b481", "schema": [["id", "INT64", "REQUIRED"], ["small", '
                '"INT64", "NULLABLE"], ["at", "DATETIME", "NULLABLE"], ["ok", '
                '"BOOL", "NULLABLE"], ["name", "STRING", "NULLABLE"]], "labels": '
                '{"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089"}, "null_counts": [0, 1, 1, 0, 1], "logical_bytes": 37, '
                '"content_sha256": '
                '"53d32cfb41ba8f388ea5756fb57e47db777a4ad89a1e98c585bb1c09f8434684", '
                '"description": "{\\"catalog_sha256\\": '
                '\\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\\", '
                '\\"content_sha256\\": '
                '\\"53d32cfb41ba8f388ea5756fb57e47db777a4ad89a1e98c585bb1c09f8434684\\", '
                '\\"dataset_id\\": \\"example-dataset.indicators\\", \\"key\\": '
                '[\\"id\\"], \\"parquet_sha256\\": '
                '\\"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481\\", '
                '\\"publisher\\": \\"data-platform-lab\\"}"}'
            ),
            (
                'describe: returned {"dataset_id": "example-dataset.indicators", '
                '"catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"53d32cfb41ba8f388ea5756fb57e47db777a4ad89a1e98c585bb1c09f8434684", "rows": '
                '2, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["id"], "columns": ["id INT64 REQUIRED", "small INT64 NULLABLE", "at '
                'DATETIME NULLABLE", "ok BOOL NULLABLE", "name STRING NULLABLE"], "write": '
                '"one load job from Parquet, WRITE_EMPTY (no DML)", '
                '"estimated_logical_bytes": 37, "expiry": "60 days after creation (Sandbox); '
                'never recreated automatically", "storage_note": "counts against the 10 GiB '
                "lifetime Sandbox allowance; deleting or expiring the table does not restore "
                'it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481"}'
            ),
        ],
        "labels": [
            (
                'example-dataset.indicators: returned {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089"}'
            ),
            (
                "Example-Dataset.Indicators_2026: raised PublicationError: Invalid dataset "
                "identifier or table name. [cause=None, context=None, suppressed=False]"
            ),
            (
                "example.UPPER.Case: raised PublicationError: Invalid dataset identifier or table "
                "name. [cause=None, context=None, suppressed=False]"
            ),
            (
                "example_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx.ta"
                'ble: returned {"dpl-dataset": '
                '"example_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", '
                '"dpl-parquet": "46017fc30089"}'
            ),
        ],
        "refusals": [
            (
                "an unmapped type: raised PublicationError: No BigQuery mapping for column note "
                "(BLOB). [cause=None, context=None, suppressed=False]"
            ),
            (
                "a struct type: raised PublicationError: No BigQuery mapping for column note "
                "(STRUCT<a INT64>). [cause=None, context=None, suppressed=False]"
            ),
            (
                "duplicate keys: raised PublicationError: The source has duplicate keys. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "a NULL key: raised PublicationError: A key column holds NULL. [cause=None, "
                "context=None, suppressed=False]"
            ),
            (
                "an over-long key: raised PublicationError: A key value is too long for its "
                "index. [cause=None, context=None, suppressed=False]"
            ),
            (
                'no rows: returned {"table": "indicators__46017fc30089", "qualified": '
                '"example-project-1.example_dataset.indicators__46017fc30089", "ledger_id": '
                '"example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d'
                'a0fa8db9b481", "schema": [["indicator_id", "STRING", "REQUIRED"], '
                '["date", "INT64", "REQUIRED"], ["value", "FLOAT64", "NULLABLE"], '
                '["observed", "DATE", "NULLABLE"], ["final", "BOOL", "NULLABLE"], '
                '["note", "STRING", "NULLABLE"]], "labels": {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089"}, '
                '"null_counts": [0, 0, 0, 0, 0, 0], "logical_bytes": 0, "content_sha256": '
                '"0841bd8f403405c140c90d23a6d3df3092d163a1bf45df413964f1e1677b5a3b", '
                '"description": "{\\"catalog_sha256\\": '
                '\\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\\", '
                '\\"content_sha256\\": '
                '\\"0841bd8f403405c140c90d23a6d3df3092d163a1bf45df413964f1e1677b5a3b\\", '
                '\\"dataset_id\\": \\"example-dataset.indicators\\", \\"key\\": '
                '[\\"indicator_id\\", \\"date\\"], \\"parquet_sha256\\": '
                '\\"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481\\", '
                '\\"publisher\\": \\"data-platform-lab\\"}"}'
            ),
            (
                "an invalid name: raised PublicationError: Invalid dataset identifier or table "
                "name. [cause=None, context=None, suppressed=False]"
            ),
            (
                "an invalid dataset: raised PublicationError: Invalid dataset identifier or table "
                "name. [cause=None, context=None, suppressed=False]"
            ),
            (
                "keys outside the columns: raised PublicationError: Keys must be a non-empty "
                "subset of distinct columns. [cause=None, context=None, suppressed=False]"
            ),
            (
                "no keys: raised PublicationError: Keys must be a non-empty subset of distinct "
                "columns. [cause=None, context=None, suppressed=False]"
            ),
            (
                "an invalid pin: raised PublicationError: Catalogue and Parquet pins must be "
                "SHA-256 digests. [cause=None, context=None, suppressed=False]"
            ),
        ],
        "parquet": [
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            "pa.string()",
            "pa.array(['NY.GDP', 'NY.GDP', 'SP.POP'], type=pa.string())",
            "pa.int64()",
            "pa.array([2020, 2021, 2020], type=pa.int64())",
            "pa.float64()",
            "pa.array([1.25, None, 10298252.0], type=pa.float64())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2020, 12, 31), datetime.date(2021, 12, 31), None], "
                "type=pa.date32())"
            ),
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.string()",
            "pa.array([None, 'revised', 'ünïcode'], type=pa.string())",
            (
                "pa.Table.from_arrays([<pa.string() array of 3>, <pa.int64() array of 3>, "
                "<pa.float64() array of 3>, <pa.date32() array of 3>, <pa.bool_() array of 3>, "
                "<pa.string() array of 3>], names=['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note'])"
            ),
            (
                "pq.write_table(<arrow table ['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note']>, BytesIO(b'', position=0), compression='zstd')"
            ),
            "parquet_bytes: returned b'PAR1 c00b37a4a3cc50d9 PAR1'",
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            "pa.int64()",
            "pa.array([1, 2], type=pa.int64())",
            "pa.int64()",
            "pa.array([2, None], type=pa.int64())",
            "pa.timestamp('us')",
            (
                "pa.array([datetime.datetime(2026, 1, 2, 3, 4, 5, 6), None], "
                "type=pa.timestamp('us'))"
            ),
            "pa.bool_()",
            "pa.array([True, False], type=pa.bool_())",
            "pa.string()",
            "pa.array(['a', None], type=pa.string())",
            (
                "pa.Table.from_arrays([<pa.int64() array of 2>, <pa.int64() array of 2>, "
                "<pa.timestamp('us') array of 2>, <pa.bool_() array of 2>, <pa.string() array of "
                "2>], names=['id', 'small', 'at', 'ok', 'name'])"
            ),
            (
                "pq.write_table(<arrow table ['id', 'small', 'at', 'ok', 'name']>, BytesIO(b'', "
                "position=0), compression='zstd')"
            ),
            "parquet_bytes wide: returned b'PAR1 5c02d916c9b568e9 PAR1'",
            "import_module('pyarrow')",
            (
                "parquet_bytes without pyarrow: raised ModuleNotFoundError: No module named "
                "'pyarrow' [cause=None, context=None, suppressed=False]"
            ),
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            (
                "parquet_bytes without pyarrow.parquet: raised ModuleNotFoundError: No module "
                "named 'pyarrow.parquet' [cause=None, context=None, suppressed=False]"
            ),
        ],
        "names": [
            "'dpl_bigquery_publications'",
            "60",
            (
                "['ExpiredPublicationError', 'PublicationError', 'RuntimeError', 'Exception', "
                "'BaseException', 'object']"
            ),
        ],
    },
    "publication_publish": {
        "published": [
            "clock()",
            "ledger-reader.client_factory('(default)', None)",
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "writer.client_factory('example-project-1.example_dataset', None)",
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            "pa.string()",
            "pa.array(['NY.GDP', 'NY.GDP', 'SP.POP'], type=pa.string())",
            "pa.int64()",
            "pa.array([2020, 2021, 2020], type=pa.int64())",
            "pa.float64()",
            "pa.array([1.25, None, 10298252.0], type=pa.float64())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2020, 12, 31), datetime.date(2021, 12, 31), None], "
                "type=pa.date32())"
            ),
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.string()",
            "pa.array([None, 'revised', 'ünïcode'], type=pa.string())",
            (
                "pa.Table.from_arrays([<pa.string() array of 3>, <pa.int64() array of 3>, "
                "<pa.float64() array of 3>, <pa.date32() array of 3>, <pa.bool_() array of 3>, "
                "<pa.string() array of 3>], names=['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note'])"
            ),
            (
                "pq.write_table(<arrow table ['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note']>, BytesIO(b'', position=0), compression='zstd')"
            ),
            (
                "writer.load_table_from_file(BytesIO(b'PAR1 c00b37a4a3cc50d9 PAR1', position=0), "
                "'example-project-1.example_dataset.indicators__46017fc30089', "
                "job_config=LoadJobConfig(source_format='PARQUET', "
                "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                "schema=[SchemaField('indicator_id', 'STRING', mode='REQUIRED'), "
                "SchemaField('date', 'INT64', mode='REQUIRED'), SchemaField('value', 'FLOAT64', "
                "mode='NULLABLE'), SchemaField('observed', 'DATE', mode='NULLABLE'), "
                "SchemaField('final', 'BOOL', mode='NULLABLE'), SchemaField('note', 'STRING', "
                "mode='NULLABLE')], labels={'dpl': 'data-platform-lab', 'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089'}), location='US', "
                "rewind=True)"
            ),
            "writer.load-1.result(timeout=120.0)",
            "reader.client_factory('example-project-1.example_dataset', None)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-3.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={} description=None>, "
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "writer.update_table(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                "\"publisher\": \"data-platform-lab\"}'>, ['labels', 'description'])"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "clock()",
            "ledger-writer.client_factory('(default)', None)",
            "ledger-writer.collection('dpl_bigquery_publications')",
            (
                "ledger-writer.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-writer.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'})"
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "clock()",
            (
                'publish: returned {"status": "published", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": "2027-02-04T12:00:00+00:00", '
                '"labels": {"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089", "dpl-status": "accepted"}}, "load_job": {"job_id": '
                '"load-1", "location": "US", "state": "DONE", "statement_type": null, '
                '"bytes_processed": null, "bytes_billed": null, "cache_hit": null, '
                '"slot_ms": null, "duration_ms": 2000.0, "error_reason": null}, '
                '"started_at": "2026-12-07T12:00:01+00:00", "finished_at": '
                '"2026-12-07T12:00:03+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "reused": [
            "clock()",
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-5.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\'>, '
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            "clock()",
            (
                'publish: returned {"status": "reused", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed"}, '
                '"table_metadata": {"table": "indicators__46017fc30089", "rows": 3, '
                '"bytes": 4096, "created": "2026-12-06T12:00:00+00:00", "expires": '
                '"2027-02-04T12:00:00+00:00", "labels": {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089", '
                '"dpl-status": "accepted"}}, "load_job": null, "started_at": '
                '"2026-12-07T12:00:04+00:00", "finished_at": "2026-12-07T12:00:05+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "acceptance fails": [
            "clock()",
            "ledger-reader.client_factory('(default)', None)",
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "writer.client_factory('example-project-1.example_dataset', None)",
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            "pa.string()",
            "pa.array(['NY.GDP', 'NY.GDP', 'SP.POP'], type=pa.string())",
            "pa.int64()",
            "pa.array([2020, 2021, 2020], type=pa.int64())",
            "pa.float64()",
            "pa.array([1.25, None, 10298252.0], type=pa.float64())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2020, 12, 31), datetime.date(2021, 12, 31), None], "
                "type=pa.date32())"
            ),
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.string()",
            "pa.array([None, 'revised', 'ünïcode'], type=pa.string())",
            (
                "pa.Table.from_arrays([<pa.string() array of 3>, <pa.int64() array of 3>, "
                "<pa.float64() array of 3>, <pa.date32() array of 3>, <pa.bool_() array of 3>, "
                "<pa.string() array of 3>], names=['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note'])"
            ),
            (
                "pq.write_table(<arrow table ['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note']>, BytesIO(b'', position=0), compression='zstd')"
            ),
            (
                "writer.load_table_from_file(BytesIO(b'PAR1 c00b37a4a3cc50d9 PAR1', position=0), "
                "'example-project-1.example_dataset.indicators__46017fc30089', "
                "job_config=LoadJobConfig(source_format='PARQUET', "
                "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                "schema=[SchemaField('indicator_id', 'STRING', mode='REQUIRED'), "
                "SchemaField('date', 'INT64', mode='REQUIRED'), SchemaField('value', 'FLOAT64', "
                "mode='NULLABLE'), SchemaField('observed', 'DATE', mode='NULLABLE'), "
                "SchemaField('final', 'BOOL', mode='NULLABLE'), SchemaField('note', 'STRING', "
                "mode='NULLABLE')], labels={'dpl': 'data-platform-lab', 'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089'}), location='US', "
                "rewind=True)"
            ),
            "writer.load-1.result(timeout=120.0)",
            "reader.client_factory('example-project-1.example_dataset', None)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-3.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={} description=None>, "
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "writer.update_table(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                "\"publisher\": \"data-platform-lab\"}'>, ['labels', 'description'])"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "clock()",
            "ledger-writer.client_factory('(default)', None)",
            "ledger-writer.collection('dpl_bigquery_publications')",
            (
                "ledger-writer.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-writer.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'})"
            ),
            (
                "publish: raised GcpError: create document failed: the service is unavailable "
                '(HTTP 503). {"error": "create document failed: the service is unavailable '
                '(HTTP 503).", "operation": "create document", "category": "the service '
                'is unavailable", "http_status": 503, "reason": null} [cause=None, '
                "context=ServiceUnavailable, suppressed=True]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "recovered": [
            "clock()",
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-5.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\'>, '
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "writer.update_table(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                "\"publisher\": \"data-platform-lab\"}'>, ['labels', 'description'])"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "clock()",
            "ledger-writer.collection('dpl_bigquery_publications')",
            (
                "ledger-writer.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-writer.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': None, 'accepted_at': '2026-12-07T12:00:04+00:00'})"
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "clock()",
            (
                'publish: returned {"status": "recovered", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": "2027-02-04T12:00:00+00:00", '
                '"labels": {"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089", "dpl-status": "accepted"}}, "load_job": null, '
                '"started_at": "2026-12-07T12:00:03+00:00", "finished_at": '
                '"2026-12-07T12:00:05+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': None, 'accepted_at': '2026-12-07T12:00:04+00:00'}}"
            ),
        ],
        "standard mode": [
            "clock()",
            "ledger-reader.client_factory('(default)', None)",
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "writer.client_factory('example-project-1.example_dataset', None)",
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "import_module('pyarrow')",
            "import_module('pyarrow.parquet')",
            "pa.string()",
            "pa.array(['NY.GDP', 'NY.GDP', 'SP.POP'], type=pa.string())",
            "pa.int64()",
            "pa.array([2020, 2021, 2020], type=pa.int64())",
            "pa.float64()",
            "pa.array([1.25, None, 10298252.0], type=pa.float64())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2020, 12, 31), datetime.date(2021, 12, 31), None], "
                "type=pa.date32())"
            ),
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.string()",
            "pa.array([None, 'revised', 'ünïcode'], type=pa.string())",
            (
                "pa.Table.from_arrays([<pa.string() array of 3>, <pa.int64() array of 3>, "
                "<pa.float64() array of 3>, <pa.date32() array of 3>, <pa.bool_() array of 3>, "
                "<pa.string() array of 3>], names=['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note'])"
            ),
            (
                "pq.write_table(<arrow table ['indicator_id', 'date', 'value', 'observed', "
                "'final', 'note']>, BytesIO(b'', position=0), compression='zstd')"
            ),
            (
                "writer.load_table_from_file(BytesIO(b'PAR1 c00b37a4a3cc50d9 PAR1', position=0), "
                "'example-project-1.example_dataset.indicators__46017fc30089', "
                "job_config=LoadJobConfig(source_format='PARQUET', "
                "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                "schema=[SchemaField('indicator_id', 'STRING', mode='REQUIRED'), "
                "SchemaField('date', 'INT64', mode='REQUIRED'), SchemaField('value', 'FLOAT64', "
                "mode='NULLABLE'), SchemaField('observed', 'DATE', mode='NULLABLE'), "
                "SchemaField('final', 'BOOL', mode='NULLABLE'), SchemaField('note', 'STRING', "
                "mode='NULLABLE')], labels={'dpl': 'data-platform-lab', 'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089'}), location='US', "
                "rewind=True)"
            ),
            "writer.load-1.result(timeout=120.0)",
            "reader.client_factory('example-project-1.example_dataset', None)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-3.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={} description=None>, "
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            "writer.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "writer.update_table(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                "\"publisher\": \"data-platform-lab\"}'>, ['labels', 'description'])"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "clock()",
            "ledger-writer.client_factory('(default)', None)",
            "ledger-writer.collection('dpl_bigquery_publications')",
            (
                "ledger-writer.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-writer.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.create({'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'})"
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "clock()",
            (
                'publish: returned {"status": "published", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "the dataset\'s default table expiration", "storage_note": '
                '"counts against the 10 GiB lifetime Sandbox allowance; deleting or expiring the '
                'table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": "2027-02-04T12:00:00+00:00", '
                '"labels": {"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089", "dpl-status": "accepted"}}, "load_job": {"job_id": '
                '"load-1", "location": "US", "state": "DONE", "statement_type": null, '
                '"bytes_processed": null, "bytes_billed": null, "cache_hit": null, '
                '"slot_ms": null, "duration_ms": 2000.0, "error_reason": null}, '
                '"started_at": "2026-12-07T12:00:01+00:00", "finished_at": '
                '"2026-12-07T12:00:03+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "ledger records other content": [
            "5 calls",
            (
                "publish: raised PublicationError: The ledger records different content for this "
                "Parquet pin. [cause=None, context=None, suppressed=False]"
            ),
            "tables: []",
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'content_sha256': "
                "'0000000000000000000000000000000000000000000000000000000000000000', 'table': "
                "'indicators__46017fc30089', 'expires': '2027-02-04T12:00:00+00:00', "
                "'accepted_at': '2026-12-06T12:00:00+00:00'}}"
            ),
        ],
        "ledger records another table": [
            "5 calls",
            (
                "publish: raised PublicationError: The ledger records different content for this "
                "Parquet pin. [cause=None, context=None, suppressed=False]"
            ),
            "tables: []",
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'table': "
                "'indicators__000000000000', 'expires': '2027-02-04T12:00:00+00:00', "
                "'accepted_at': '2026-12-06T12:00:00+00:00'}}"
            ),
        ],
        "expired": [
            "7 calls",
            (
                "publish: raised ExpiredPublicationError: indicators__46017fc30089 was accepted "
                "(expiry 2027-02-04T12:00:00+00:00) and no longer exists. Expired tables are "
                "never recreated automatically; the lifetime storage it used is not restored. "
                "[cause=None, context=None, suppressed=False]"
            ),
            "tables: []",
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'table': "
                "'indicators__46017fc30089', 'expires': '2027-02-04T12:00:00+00:00', "
                "'accepted_at': '2026-12-06T12:00:00+00:00'}}"
            ),
        ],
        "expired without expiry": [
            "7 calls",
            (
                "publish: raised ExpiredPublicationError: indicators__46017fc30089 was accepted "
                "(expiry None) and no longer exists. Expired tables are never recreated "
                "automatically; the lifetime storage it used is not restored. [cause=None, "
                "context=None, suppressed=False]"
            ),
            "tables: []",
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'table': "
                "'indicators__46017fc30089', 'expires': None, 'accepted_at': "
                "'2026-12-06T12:00:00+00:00'}}"
            ),
        ],
        "acceptance not visible": [
            "44 calls",
            (
                "publish: raised PublicationError: The verifying session cannot see the recorded "
                "acceptance. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "load refused": [
            "24 calls",
            (
                "publish: raised GcpError: load table failed: the operation requires billing, "
                'which is disabled (blocked by policy) (HTTP 403). {"error": "load table '
                "failed: the operation requires billing, which is disabled (blocked by policy) "
                '(HTTP 403).", "operation": "load table", "category": "the operation '
                'requires billing, which is disabled (blocked by policy)", "http_status": 403, '
                '"reason": null} [cause=None, context=Forbidden, suppressed=True]'
            ),
            "tables: []",
            "ledger: {}",
        ],
        "verification above the ceiling": [
            "29 calls",
            (
                "publish: raised QueryRefusedError: The dry run estimates 20000000 bytes, above "
                "the ceiling of 10485760; refused before execution. [cause=None, context=None, "
                "suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "verification query denied": [
            "30 calls",
            (
                "publish: raised GcpError: verify publication failed: permission denied (HTTP "
                '403, reason accessDenied). {"error": "verify publication failed: permission '
                'denied (HTTP 403, reason accessDenied).", "operation": "verify '
                'publication", "category": "permission denied", "http_status": 403, '
                '"reason": "accessDenied"} [cause=None, context=Forbidden, suppressed=True]'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "ledger unreadable": [
            "5 calls",
            (
                "publish: raised GcpError: read document failed: permission denied (HTTP 403, "
                'reason IAM_PERMISSION_DENIED). {"error": "read document failed: permission '
                'denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": "read '
                'document", "category": "permission denied", "http_status": 403, '
                '"reason": "IAM_PERMISSION_DENIED"} [cause=None, context=PermissionDenied, '
                "suppressed=True]"
            ),
            "tables: []",
            "ledger: {}",
        ],
        "labelling fails": [
            "35 calls",
            (
                "publish: raised GcpError: label table failed: the service is unavailable (HTTP "
                '503). {"error": "label table failed: the service is unavailable (HTTP '
                '503).", "operation": "label table", "category": "the service is '
                'unavailable", "http_status": 503, "reason": null} [cause=None, '
                "context=ServiceUnavailable, suppressed=True]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
    },
    "publication_verification": {
        "the table vanished": [
            "27 calls",
            (
                "publish: raised PublicationError: indicators__46017fc30089 does not exist (never "
                "created, expired or deleted). [cause=None, context=None, suppressed=False]"
            ),
            "tables: []",
            "ledger: {}",
        ],
        "a mode differs": [
            "28 calls",
            (
                "publish: raised PublicationError: The schema of indicators__46017fc30089 differs "
                "from the contract. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "a type differs": [
            "28 calls",
            (
                "publish: raised PublicationError: The schema of indicators__46017fc30089 differs "
                "from the contract. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "legacy type names": [
            "45 calls",
            (
                'publish: returned {"status": "published", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": "2027-02-04T12:00:00+00:00", '
                '"labels": {"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089", "dpl-status": "accepted"}}, "load_job": {"job_id": '
                '"load-1", "location": "US", "state": "DONE", "statement_type": null, '
                '"bytes_processed": null, "bytes_billed": null, "cache_hit": null, '
                '"slot_ms": null, "duration_ms": 2000.0, "error_reason": null}, '
                '"started_at": "2026-12-07T12:00:01+00:00", "finished_at": '
                '"2026-12-07T12:00:03+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "metadata reports another count": [
            "28 calls",
            (
                "publish: raised PublicationError: Table metadata of indicators__46017fc30089 "
                "reports another row count. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=4 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "a row was lost": [
            "31 calls",
            (
                "publish: raised PublicationError: indicators__46017fc30089 holds 2 rows, not the "
                "source's 3. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "duplicate keys": [
            "31 calls",
            (
                "publish: raised PublicationError: indicators__46017fc30089 has duplicate keys. "
                "[cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "a NULL was filled": [
            "31 calls",
            (
                "publish: raised PublicationError: NULL counts of indicators__46017fc30089 differ "
                "from the source. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "a value changed": [
            "33 calls",
            (
                "publish: raised PublicationError: Content of indicators__46017fc30089 differs "
                "from the source. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=2027-02-04 12:00:00+00:00']"
            ),
            "ledger: {}",
        ],
        "rows in another order": [
            "45 calls",
            (
                'publish: returned {"status": "published", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "60 days after creation (Sandbox); never recreated automatically", '
                '"storage_note": "counts against the 10 GiB lifetime Sandbox allowance; '
                'deleting or expiring the table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": "2027-02-04T12:00:00+00:00", '
                '"labels": {"dpl-dataset": "example-dataset-indicators", "dpl-parquet": '
                '"46017fc30089", "dpl-status": "accepted"}}, "load_job": {"job_id": '
                '"load-1", "location": "US", "state": "DONE", "statement_type": null, '
                '"bytes_processed": null, "bytes_billed": null, "cache_hit": null, '
                '"slot_ms": null, "duration_ms": 2000.0, "error_reason": null}, '
                '"started_at": "2026-12-07T12:00:01+00:00", "finished_at": '
                '"2026-12-07T12:00:03+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=2027-02-04 '
                "12:00:00+00:00']"
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': '2027-02-04T12:00:00+00:00', "
                "'load_job_id': 'load-1', 'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
        "no expiry in the Sandbox": [
            "33 calls",
            (
                "publish: raised PublicationError: A Sandbox table without an expiry contradicts "
                "the Sandbox. [cause=None, context=None, suppressed=False]"
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={} description=None> rows=3 "
                "expires=None']"
            ),
            "ledger: {}",
        ],
        "no expiry in standard mode": [
            "45 calls",
            (
                'publish: returned {"status": "published", "dataset_id": '
                '"example-dataset.indicators", "catalog_sha256": '
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", "rows": '
                '3, "project": "example-project-1", "dataset": "example_dataset", '
                '"location": "US", "table": "indicators__46017fc30089", "key": '
                '["indicator_id", "date"], "columns": ["indicator_id STRING REQUIRED", '
                '"date INT64 REQUIRED", "value FLOAT64 NULLABLE", "observed DATE NULLABLE", '
                '"final BOOL NULLABLE", "note STRING NULLABLE"], "write": "one load job '
                'from Parquet, WRITE_EMPTY (no DML)", "estimated_logical_bytes": 102, '
                '"expiry": "the dataset\'s default table expiration", "storage_note": '
                '"counts against the 10 GiB lifetime Sandbox allowance; deleting or expiring the '
                'table does not restore it", "ledger": "Firestore '
                "dpl_bigquery_publications/example-dataset.indicators@46017fc300895d866218b54ccb48"
                '8f940d0ba95d75e8f3baca7da0fa8db9b481", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed", '
                '"ledger": "passed"}, "table_metadata": {"table": '
                '"indicators__46017fc30089", "rows": 3, "bytes": 4096, "created": '
                '"2026-12-06T12:00:00+00:00", "expires": null, "labels": {"dpl-dataset": '
                '"example-dataset-indicators", "dpl-parquet": "46017fc30089", '
                '"dpl-status": "accepted"}}, "load_job": {"job_id": "load-1", '
                '"location": "US", "state": "DONE", "statement_type": null, '
                '"bytes_processed": null, "bytes_billed": null, "cache_hit": null, '
                '"slot_ms": null, "duration_ms": 2000.0, "error_reason": null}, '
                '"started_at": "2026-12-07T12:00:01+00:00", "finished_at": '
                '"2026-12-07T12:00:03+00:00"}'
            ),
            (
                "tables: ['<table indicators__46017fc30089 labels={\\'dpl-dataset\\': "
                "\\'example-dataset-indicators\\', \\'dpl-parquet\\': \\'46017fc30089\\', "
                "\\'dpl-status\\': \\'accepted\\'} description=\\'{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\\\'> rows=3 expires=None\']'
            ),
            (
                "ledger: "
                "{'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7d"
                "a0fa8db9b481': {'_id': "
                "'example-dataset.indicators@46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da"
                "0fa8db9b481', 'dataset_id': 'example-dataset.indicators', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481', "
                "'content_sha256': "
                "'2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987', 'project': "
                "'example-project-1', 'dataset': 'example_dataset', 'table': "
                "'indicators__46017fc30089', 'rows': 3, 'bytes': 4096, 'created': "
                "'2026-12-06T12:00:00+00:00', 'expires': None, 'load_job_id': 'load-1', "
                "'accepted_at': '2026-12-07T12:00:02+00:00'}}"
            ),
        ],
    },
    "publication_ledger": {
        "reverify": [
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-5.result(timeout=120.0, max_results=2)",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.list_rows(<table indicators__46017fc30089 labels={'dpl-dataset': "
                "'example-dataset-indicators', 'dpl-parquet': '46017fc30089', 'dpl-status': "
                "'accepted'} description='{\"catalog_sha256\": "
                '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                '"content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"dataset_id": "example-dataset.indicators", "key": ["indicator_id", '
                '"date"], "parquet_sha256": '
                '"46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481", '
                '"publisher": "data-platform-lab"}\'>, '
                "selected_fields=[namespace(name='indicator_id', field_type='STRING', "
                "mode='REQUIRED'), namespace(name='date', field_type='INT64', mode='REQUIRED'), "
                "namespace(name='value', field_type='FLOAT64', mode='NULLABLE'), "
                "namespace(name='observed', field_type='DATE', mode='NULLABLE'), "
                "namespace(name='final', field_type='BOOL', mode='NULLABLE'), "
                "namespace(name='note', field_type='STRING', mode='NULLABLE')], max_results=4)"
            ),
            (
                'verified: returned {"status": "verified", "table": '
                '"indicators__46017fc30089", "rows": 3, "content_sha256": '
                '"2d5823274bd3b5db5027a37f666f6624ff35760d94a735cd6512e16ac9e49987", '
                '"accepted_at": "2026-12-07T12:00:02+00:00", "expires": '
                '"2027-02-04T12:00:00+00:00", "gates": {"schema": "passed", '
                '"row-count": "passed", "key-uniqueness": "passed", "null-counts": '
                '"passed", "content-sha256": "passed", "expiry-recorded": "passed"}}'
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "reader.query('SELECT COUNT(*), COUNT(DISTINCT "
                "TO_JSON_STRING(STRUCT(`indicator_id`, `date`))), COUNTIF(`indicator_id` IS "
                "NULL), COUNTIF(`date` IS NULL), COUNTIF(`value` IS NULL), COUNTIF(`observed` IS "
                "NULL), COUNTIF(`final` IS NULL), COUNTIF(`note` IS NULL) FROM "
                "`example-project-1.example_dataset.indicators__46017fc30089`', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'verify-publication'}), location='US')"
            ),
            "reader.job-7.result(timeout=120.0, max_results=2)",
            (
                "emptied: raised PublicationError: indicators__46017fc30089 holds 0 rows, not the "
                "source's 3. [cause=None, context=None, suppressed=False]"
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            "reader.get_table('example-project-1.example_dataset.indicators__46017fc30089')",
            (
                'expired: returned {"status": "expired", "table": '
                '"indicators__46017fc30089", "expires": "2027-02-04T12:00:00+00:00", '
                '"accepted_at": "2026-12-07T12:00:02+00:00", "note": "never recreated '
                'automatically"}'
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            (
                "other content: raised PublicationError: The ledger records different content for "
                "these pins. [cause=None, context=None, suppressed=False]"
            ),
            "ledger-reader.collection('dpl_bigquery_publications')",
            (
                "ledger-reader.dpl_bigquery_publications.document('example-dataset.indicators@4601"
                "7fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481')"
            ),
            (
                "ledger-reader.dpl_bigquery_publications/example-dataset.indicators@46017fc300895d"
                "866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481.get()"
            ),
            (
                "another table: raised PublicationError: The ledger records different content for "
                "these pins. [cause=None, context=None, suppressed=False]"
            ),
        ],
        "ledger entries": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_bigquery_publications')",
            "firestore.dpl_bigquery_publications.limit(1000)",
            "firestore.dpl_bigquery_publications.get()",
            (
                "ledger_entries: returned [{'_id': 'a', 'table': 't_a', 'accepted_at': "
                "'2026-12-06'}, {'_id': 'b', 'table': 't_b', 'accepted_at': "
                "'2026-12-07T12:00:02+00:00'}, {'_id': 'c', 'table': 't_c'}]"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_bigquery_publications')",
            "firestore.dpl_bigquery_publications.limit(1000)",
            "firestore.dpl_bigquery_publications.get()",
            "ledger_entries empty: returned []",
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_bigquery_publications')",
            "firestore.dpl_bigquery_publications.limit(1000)",
            "firestore.dpl_bigquery_publications.get()",
            (
                "ledger_entries denied: raised GcpError: read documents failed: permission denied "
                '(HTTP 403, reason IAM_PERMISSION_DENIED). {"error": "read documents failed: '
                'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "operation": '
                '"read documents", "category": "permission denied", "http_status": 403, '
                '"reason": "IAM_PERMISSION_DENIED"} [cause=None, context=PermissionDenied, '
                "suppressed=True]"
            ),
        ],
    },
    "capability_bigquery": {
        "sandbox": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            (
                "bigquery.query('SELECT 1 AS health_check', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT 1 AS health_check', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-2.result(timeout=120.0, max_results=2)",
            (
                "bigquery.query('SELECT @n + 1', job_config=QueryJobConfig(dry_run=True, "
                "use_query_cache=False, maximum_bytes_billed=10485760, "
                "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT @n + 1', job_config=QueryJobConfig(dry_run=False, "
                "use_query_cache=False, maximum_bytes_billed=10485760, "
                "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-4.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query(\"SELECT CONCAT(?, '-', ?)\", "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
                "'STRING', 'a'), ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query(\"SELECT CONCAT(?, '-', ?)\", "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
                "'STRING', 'a'), ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-6.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT COUNT(*) FROM "
                "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) "
                "AS x', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) "
                "AS x', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-10.result(timeout=120.0)",
            "bigquery.job-10.to_arrow(create_bqstorage_client=False)",
            (
                "bigquery.query('SELECT JSON_VALUE(JSON \\'{\"a\": {\"b\": 7}}\\', \\'$.a.b\\')', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT JSON_VALUE(JSON \\'{\"a\": {\"b\": 7}}\\', \\'$.a.b\\')', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-12.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-14.result(timeout=120.0, max_results=3)",
            "bigquery.get_dataset('example-project-1.example_dataset')",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "ceiling refused by BigQuery": [
            "25 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused by BigQuery: probe failed: the '
                "query would exceed the maximum bytes billed (HTTP 400, reason "
                'bytesBilledLimitExceeded).", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "ceiling not enforced": [
            "25 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "failed", "detail": "a query above the byte ceiling was not '
                'refused", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "ceiling query denied": [
            "25 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "failed", "detail": "probe failed: permission denied (HTTP 403, '
                'reason accessDenied).", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "unexpected answers": [
            "23 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "failed", "detail": "SELECT 1 returned an '
                'unexpected result", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "failed", "detail": "parameter binding returned '
                'wrong values", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "failed", "detail": "the dry run reported another statement '
                'type", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "failed", "detail": "the Arrow result has '
                'the wrong row count", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "failed", "detail": "JSON_VALUE returned an '
                'unexpected value", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "failed", "detail": "SEARCH did not find '
                'the token", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "more than one value": [
            "23 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "failed", "detail": "probe failed: expected '
                'exactly one value.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "failed", "detail": "probe failed: '
                'expected exactly one value.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "a DML dry run": [
            "23 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "failed", "detail": "UPDATE is not available in the BigQuery '
                'Sandbox; refused before execution.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "standard mode": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            (
                "bigquery.query('SELECT 1 AS health_check', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT 1 AS health_check', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-2.result(timeout=120.0, max_results=2)",
            (
                "bigquery.query('SELECT @n + 1', job_config=QueryJobConfig(dry_run=True, "
                "use_query_cache=False, maximum_bytes_billed=10485760, "
                "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT @n + 1', job_config=QueryJobConfig(dry_run=False, "
                "use_query_cache=False, maximum_bytes_billed=10485760, "
                "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-4.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query(\"SELECT CONCAT(?, '-', ?)\", "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
                "'STRING', 'a'), ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query(\"SELECT CONCAT(?, '-', ?)\", "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
                "'STRING', 'a'), ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-6.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT COUNT(*) FROM "
                "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) "
                "AS x', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) "
                "AS x', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-10.result(timeout=120.0)",
            "bigquery.job-10.to_arrow(create_bqstorage_client=False)",
            (
                "bigquery.query('SELECT JSON_VALUE(JSON \\'{\"a\": {\"b\": 7}}\\', \\'$.a.b\\')', "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query('SELECT JSON_VALUE(JSON \\'{\"a\": {\"b\": 7}}\\', \\'$.a.b\\')', "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-12.result(timeout=120.0, max_results=3)",
            (
                "bigquery.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
            ),
            (
                "bigquery.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                "job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
                "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
            ),
            "bigquery.job-14.result(timeout=120.0, max_results=3)",
            "bigquery.get_dataset('example-project-1.example_dataset')",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "verified", "detail": "not in '
                'Sandbox mode", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration 60.0 days", "elapsed_ms": 125.0}'
            ),
        ],
        "dataset elsewhere": [
            "23 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "failed", "detail": "The dataset\'s actual '
                'location differs from BIGQUERY_LOCATION; refusing an ambiguous target.", '
                '"elapsed_ms": 125.0}'
            ),
        ],
        "no default expiration": [
            "23 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "verified", "detail": "named and positional '
                'parameters bound by BigQuery", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "verified", "detail": "estimated 0 bytes, nothing billed", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "refused", "detail": "refused locally: The dry run estimates '
                '10485760 bytes, above the ceiling of 1048576; refused before execution.", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "verified", "detail": "JSON type and JSON_VALUE path '
                'extraction", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "verified", "detail": "location US, '
                'default table expiration None days", "elapsed_ms": 125.0}'
            ),
        ],
        "everything denied": [
            "9 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "failed", "detail": "dry run failed: permission '
                'denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "failed", "detail": "dry run failed: permission '
                'denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "failed", "detail": "dry run failed: permission denied (HTTP '
                '403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "failed", "detail": "dry run failed: permission denied (HTTP '
                '403, reason accessDenied).", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "failed", "detail": "dry run failed: '
                'permission denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "failed", "detail": "dry run failed: permission '
                'denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "failed", "detail": "dry run failed: '
                'permission denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "failed", "detail": "read dataset failed: '
                'permission denied (HTTP 403, reason accessDenied).", "elapsed_ms": 125.0}'
            ),
        ],
        "billing required": [
            "9 calls",
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "failed", "detail": "dry run failed: the operation '
                'requires billing, which is disabled (blocked by policy) (HTTP 403).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"parameters", "status": "failed", "detail": "dry run failed: the '
                'operation requires billing, which is disabled (blocked by policy) (HTTP 403).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "dry-run", '
                '"status": "failed", "detail": "dry run failed: the operation requires '
                'billing, which is disabled (blocked by policy) (HTTP 403).", "elapsed_ms": '
                "125.0}"
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": "byte-ceiling", '
                '"status": "failed", "detail": "dry run failed: the operation requires '
                'billing, which is disabled (blocked by policy) (HTTP 403).", "elapsed_ms": '
                "0.0}"
            ),
            (
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "failed", "detail": "dry run failed: the '
                'operation requires billing, which is disabled (blocked by policy) (HTTP 403).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "json-documents", "probe": '
                '"json", "status": "failed", "detail": "dry run failed: the operation '
                'requires billing, which is disabled (blocked by policy) (HTTP 403).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "failed", "detail": "dry run failed: the '
                'operation requires billing, which is disabled (blocked by policy) (HTTP 403).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "bigquery", "capability": null, "probe": '
                '"dataset-metadata", "status": "failed", "detail": "read dataset failed: '
                "the operation requires billing, which is disabled (blocked by policy) (HTTP "
                '403).", "elapsed_ms": 125.0}'
            ),
        ],
    },
    "capability_firestore": {
        "read-only": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "write probes": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            (
                "firestore.dpl_probes/0f1e2d3c4b5a/items.start_after(<snapshot "
                "dpl_probes/0f1e2d3c4b5a/items/item-1>)"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 1}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 2}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-2.delete()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "verified", "detail": "three documents written '
                'in one atomic batch and read back", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "verified", "detail": "filters, ordering, '
                'cursor pagination and nested maps/arrays", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "verified", "detail": "two read-modify-write '
                'transactions committed in order", "elapsed_ms": 125.0}'
            ),
            (
                "left: {'dpl_publications': {'entry': {'_id': 'entry'}}, "
                "'dpl_probes/0f1e2d3c4b5a/items': {}}"
            ),
        ],
        "write probes, batch refused": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore_probes: raised the raw ResourceExhausted, unsanitised",
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "write probes, cleanup fails": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            (
                "firestore.dpl_probes/0f1e2d3c4b5a/items.start_after(<snapshot "
                "dpl_probes/0f1e2d3c4b5a/items/item-1>)"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 1}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 2}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-2.delete()",
            "firestore_probes: returned 7",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "verified", "detail": "three documents written '
                'in one atomic batch and read back", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "verified", "detail": "filters, ordering, '
                'cursor pagination and nested maps/arrays", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "verified", "detail": "two read-modify-write '
                'transactions committed in order", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": "cleanup", '
                '"status": "failed", "detail": "delete document failed: permission denied '
                '(HTTP 403, reason accessDenied).", "elapsed_ms": 0.0}'
            ),
            (
                "left: {'dpl_publications': {'entry': {'_id': 'entry'}}, "
                "'dpl_probes/0f1e2d3c4b5a/items': {'item-1': {'run': '0f1e2d3c4b5a', 'n': 1, "
                "'nested': {'tags': ['a', 'b'], 'ok': True}}}}"
            ),
        ],
        "write probes, transaction fails": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            (
                "firestore.dpl_probes/0f1e2d3c4b5a/items.start_after(<snapshot "
                "dpl_probes/0f1e2d3c4b5a/items/item-1>)"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 1}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            (
                "firestore.transaction.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, "
                "{'counter': 2}, merge=True)"
            ),
            "firestore.transaction.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-2.delete()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "verified", "detail": "three documents written '
                'in one atomic batch and read back", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "verified", "detail": "filters, ordering, '
                'cursor pagination and nested maps/arrays", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "failed", "detail": "transaction failed: the '
                'service is unavailable (HTTP 503).", "elapsed_ms": 125.0}'
            ),
            (
                "left: {'dpl_publications': {'entry': {'_id': 'entry'}}, "
                "'dpl_probes/0f1e2d3c4b5a/items': {}}"
            ),
        ],
        "write probes, reads denied": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.where(filter=FieldFilter('n', '>=', 1))",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.order_by('n', direction='ASCENDING')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.limit(1)",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.get()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.transactional(<function "
                "FirestoreAdapter.increment_in_transaction.<locals>.bump>)"
            ),
            "firestore.transaction()",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.get(transaction=<transaction>)",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-0.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-1.delete()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items/item-2.delete()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "failed", "detail": "health read failed: '
                'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "elapsed_ms": '
                "250.0}"
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "failed", "detail": "count aggregation '
                'failed: permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "failed", "detail": "read document failed: '
                'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "elapsed_ms": '
                "125.0}"
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "failed", "detail": "query failed: '
                'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "elapsed_ms": '
                "125.0}"
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "failed", "detail": "transaction failed: '
                'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", "elapsed_ms": '
                "125.0}"
            ),
            (
                "left: {'dpl_publications': {'entry': {'_id': 'entry'}}, "
                "'dpl_probes/0f1e2d3c4b5a/items': {}}"
            ),
        ],
        "datastore mode": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "failed", "detail": "The database is not '
                'in Firestore Native mode.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "database denied": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "failed", "detail": "read database '
                'failed: permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", '
                '"elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "no transport": [
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "failed", "detail": "read database '
                'failed: no authorised transport was provided.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "count as a float": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "count not a number": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "firestore_probes: returned 6",
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"database-metadata", "status": "verified", "detail": "FIRESTORE_NATIVE '
                'in nam5, edition STANDARD", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 1 document(s) '
                'with limit 1", "elapsed_ms": 375.0}'
            ),
            (
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "failed", "detail": "count aggregation '
                'failed: the count was not a non-negative integer.", "elapsed_ms": 125.0}'
            ),
            (
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"write-read", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}'
            ),
            (
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "skipped", "detail": "needs --write-probes", '
                '"elapsed_ms": 0.0}'
            ),
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
        "quota exhausted": [
            (
                "transport('GET', "
                "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/(defaul"
                "t)', None)"
            ),
            "firestore.client_factory('(default)', None)",
            "firestore.collection('dpl_publications')",
            "firestore.dpl_publications.limit(1)",
            "firestore.dpl_publications.get()",
            "firestore.collection('dpl_probes')",
            "firestore.dpl_probes.count(alias='value')",
            "firestore.dpl_probes.count.get()",
            "uuid4()",
            "firestore.batch()",
            "firestore.collection('dpl_probes/0f1e2d3c4b5a/items')",
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-0')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-0>, {'run': "
                "'0f1e2d3c4b5a', 'n': 0, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-1')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-1>, {'run': "
                "'0f1e2d3c4b5a', 'n': 1, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.dpl_probes/0f1e2d3c4b5a/items.document('item-2')",
            (
                "firestore.batch.set(<document dpl_probes/0f1e2d3c4b5a/items/item-2>, {'run': "
                "'0f1e2d3c4b5a', 'n': 2, 'nested': {'tags': ['a', 'b'], 'ok': True}})"
            ),
            "firestore.batch.commit()",
            "firestore_probes: raised the raw ResourceExhausted, unsanitised",
            "left: {'dpl_publications': {'entry': {'_id': 'entry'}}}",
        ],
    },
    "capability_reports": {
        "documented profiles": [
            (
                'describe: returned {"status": "completed", "capabilities": {"bigquery": '
                '{"relational-sql": {"documented": "documented", "probe": "verified"}, '
                '"transactions": {"documented": "unsupported", "probe": "refused"}, '
                '"columnar-analytics": {"documented": "documented", "probe": '
                '"verified"}, "json-documents": {"documented": "documented", "probe": '
                '"verified"}, "full-text-search": {"documented": "documented", "probe": '
                '"verified"}, "document-store": {"documented": "unsupported", "probe": '
                '"not probed"}, "iceberg-tables": {"documented": "unsupported", '
                '"probe": "not probed"}}, "firestore": {"relational-sql": '
                '{"documented": "unsupported", "probe": "not probed"}, "transactions": '
                '{"documented": "documented", "probe": "verified"}, "json-documents": '
                '{"documented": "documented", "probe": "verified"}, "full-text-search": '
                '{"documented": "unsupported", "probe": "not probed"}, '
                '"document-store": {"documented": "documented", "probe": "verified"}, '
                '"change-streams": {"documented": "documented", "probe": "not '
                'probed"}}}, "probes": [{"service": "bigquery", "capability": '
                '"relational-sql", "probe": "select", "status": "verified", "detail": '
                '"bytes billed 10485760, job DONE", "elapsed_ms": 125.0}, {"service": '
                '"bigquery", "capability": "relational-sql", "probe": "parameters", '
                '"status": "verified", "detail": "named and positional parameters bound by '
                'BigQuery", "elapsed_ms": 125.0}, {"service": "bigquery", "capability": '
                'null, "probe": "dry-run", "status": "verified", "detail": "estimated '
                '0 bytes, nothing billed", "elapsed_ms": 125.0}, {"service": "bigquery", '
                '"capability": null, "probe": "byte-ceiling", "status": "refused", '
                '"detail": "refused locally: The dry run estimates 10485760 bytes, above the '
                'ceiling of 1048576; refused before execution.", "elapsed_ms": 0.0}, '
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}, {"service": "bigquery", "capability": '
                '"json-documents", "probe": "json", "status": "verified", "detail": '
                '"JSON type and JSON_VALUE path extraction", "elapsed_ms": 125.0}, '
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}, {"service": '
                '"bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}, {"service": '
                '"bigquery", "capability": null, "probe": "dataset-metadata", "status": '
                '"verified", "detail": "location US, default table expiration 60.0 days", '
                '"elapsed_ms": 125.0}, {"service": "firestore", "capability": null, '
                '"probe": "database-metadata", "status": "verified", "detail": '
                '"FIRESTORE_NATIVE in nam5, edition STANDARD", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 0 document(s) '
                'with limit 1", "elapsed_ms": 375.0}, {"service": "firestore", '
                '"capability": null, "probe": "count-aggregation", "status": '
                '"verified", "detail": "count() aggregation returned 0", "elapsed_ms": '
                '125.0}, {"service": "firestore", "capability": "document-store", '
                '"probe": "write-read", "status": "verified", "detail": "three '
                'documents written in one atomic batch and read back", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "verified", "detail": "filters, ordering, '
                'cursor pagination and nested maps/arrays", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "verified", "detail": "two read-modify-write '
                'transactions committed in order", "elapsed_ms": 125.0}], "failed_probes": '
                "[]}"
            ),
        ],
        "deployment evidence": [
            (
                'describe: returned {"status": "completed", "capabilities": {"bigquery": '
                '{"relational-sql": {"documented": "verified", "probe": "verified"}, '
                '"transactions": {"documented": "unsupported", "probe": "refused"}, '
                '"columnar-analytics": {"documented": "verified", "probe": "verified"}, '
                '"json-documents": {"documented": "verified", "probe": "verified"}, '
                '"full-text-search": {"documented": "verified", "probe": "verified"}, '
                '"document-store": {"documented": "unsupported", "probe": "not '
                'probed"}, "iceberg-tables": {"documented": "unsupported", "probe": '
                '"not probed"}}, "firestore": {"relational-sql": {"documented": '
                '"unsupported", "probe": "not probed"}, "transactions": {"documented": '
                '"verified", "probe": "verified"}, "json-documents": {"documented": '
                '"verified", "probe": "verified"}, "full-text-search": {"documented": '
                '"unsupported", "probe": "not probed"}, "document-store": '
                '{"documented": "verified", "probe": "verified"}, "change-streams": '
                '{"documented": "documented", "probe": "not probed"}}}, "probes": '
                '[{"service": "bigquery", "capability": "relational-sql", "probe": '
                '"select", "status": "verified", "detail": "bytes billed 10485760, job '
                'DONE", "elapsed_ms": 125.0}, {"service": "bigquery", "capability": '
                '"relational-sql", "probe": "parameters", "status": "verified", '
                '"detail": "named and positional parameters bound by BigQuery", '
                '"elapsed_ms": 125.0}, {"service": "bigquery", "capability": null, '
                '"probe": "dry-run", "status": "verified", "detail": "estimated 0 '
                'bytes, nothing billed", "elapsed_ms": 125.0}, {"service": "bigquery", '
                '"capability": null, "probe": "byte-ceiling", "status": "refused", '
                '"detail": "refused locally: The dry run estimates 10485760 bytes, above the '
                'ceiling of 1048576; refused before execution.", "elapsed_ms": 0.0}, '
                '{"service": "bigquery", "capability": "columnar-analytics", "probe": '
                '"arrow-results", "status": "verified", "detail": "1000 rows as Arrow (2 '
                'columns)", "elapsed_ms": 125.0}, {"service": "bigquery", "capability": '
                '"json-documents", "probe": "json", "status": "verified", "detail": '
                '"JSON type and JSON_VALUE path extraction", "elapsed_ms": 125.0}, '
                '{"service": "bigquery", "capability": "full-text-search", "probe": '
                '"search-function", "status": "verified", "detail": "SEARCH function on '
                'text (no search index created)", "elapsed_ms": 125.0}, {"service": '
                '"bigquery", "capability": "transactions", "probe": '
                '"sandbox-dml-refused-locally", "status": "refused", "detail": "DELETE '
                "statements are not available in the BigQuery Sandbox; refused before execution "
                '(upgrading is not an option here).", "elapsed_ms": 125.0}, {"service": '
                '"bigquery", "capability": null, "probe": "dataset-metadata", "status": '
                '"verified", "detail": "location US, default table expiration 60.0 days", '
                '"elapsed_ms": 125.0}, {"service": "firestore", "capability": null, '
                '"probe": "database-metadata", "status": "verified", "detail": '
                '"FIRESTORE_NATIVE in nam5, edition STANDARD", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "document-store", "probe": '
                '"bounded-read", "status": "verified", "detail": "read 0 document(s) '
                'with limit 1", "elapsed_ms": 375.0}, {"service": "firestore", '
                '"capability": null, "probe": "count-aggregation", "status": '
                '"verified", "detail": "count() aggregation returned 0", "elapsed_ms": '
                '125.0}, {"service": "firestore", "capability": "document-store", '
                '"probe": "write-read", "status": "verified", "detail": "three '
                'documents written in one atomic batch and read back", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "verified", "detail": "filters, ordering, '
                'cursor pagination and nested maps/arrays", "elapsed_ms": 125.0}, '
                '{"service": "firestore", "capability": "transactions", "probe": '
                '"transaction", "status": "verified", "detail": "two read-modify-write '
                'transactions committed in order", "elapsed_ms": 125.0}], "failed_probes": '
                "[]}"
            ),
        ],
        "bigquery only": [
            (
                "describe: raised KeyError: \"Unknown provider 'firestore'; known: bigquery.\" "
                "[cause=None, context=KeyError, suppressed=True]"
            ),
        ],
        "firestore only": [
            (
                "describe: raised KeyError: \"Unknown provider 'bigquery'; known: firestore.\" "
                "[cause=None, context=KeyError, suppressed=True]"
            ),
        ],
        "nothing registered": [
            (
                "describe: raised KeyError: \"Unknown provider 'bigquery'; known: .\" "
                "[cause=None, context=KeyError, suppressed=True]"
            ),
        ],
        "partial reports": [
            (
                'read-only firestore: returned {"status": "completed", "capabilities": '
                '{"firestore": {"relational-sql": {"documented": "unsupported", '
                '"probe": "not probed"}, "transactions": {"documented": "documented", '
                '"probe": "skipped"}, "json-documents": {"documented": "documented", '
                '"probe": "skipped"}, "full-text-search": {"documented": "unsupported", '
                '"probe": "not probed"}, "document-store": {"documented": "documented", '
                '"probe": "verified"}, "change-streams": {"documented": "documented", '
                '"probe": "not probed"}}}, "probes": [{"service": "firestore", '
                '"capability": null, "probe": "database-metadata", "status": '
                '"verified", "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD", '
                '"elapsed_ms": 125.0}, {"service": "firestore", "capability": '
                '"document-store", "probe": "bounded-read", "status": "verified", '
                '"detail": "read 0 document(s) with limit 1", "elapsed_ms": 375.0}, '
                '{"service": "firestore", "capability": null, "probe": '
                '"count-aggregation", "status": "verified", "detail": "count() '
                'aggregation returned 0", "elapsed_ms": 125.0}, {"service": "firestore", '
                '"capability": "document-store", "probe": "write-read", "status": '
                '"skipped", "detail": "needs --write-probes", "elapsed_ms": 0.0}, '
                '{"service": "firestore", "capability": "json-documents", "probe": '
                '"nested-document", "status": "skipped", "detail": "needs '
                '--write-probes", "elapsed_ms": 0.0}, {"service": "firestore", '
                '"capability": "transactions", "probe": "transaction", "status": '
                '"skipped", "detail": "needs --write-probes", "elapsed_ms": 0.0}], '
                '"failed_probes": []}'
            ),
            (
                'no results: returned {"status": "completed", "capabilities": {}, '
                '"probes": [], "failed_probes": []}'
            ),
        ],
        "constructed": [
            "bigquery object-storage: not probed",
            "bigquery relational-sql: failed",
            "bigquery transactions: refused",
            "bigquery distributed-transactions: not probed",
            "bigquery columnar-analytics: verified",
            "bigquery json-documents: skipped",
            "bigquery vector-storage: not probed",
            "bigquery vector-similarity: not probed",
            "bigquery vector-index: not probed",
            "bigquery full-text-search: refused",
            "bigquery document-store: not probed",
            "bigquery change-streams: not probed",
            "bigquery hybrid-execution: not probed",
            "bigquery iceberg-tables: not probed",
            "bigquery ducklake-tables: not probed",
            "bigquery event-broker: not probed",
            "firestore object-storage: not probed",
            "firestore relational-sql: not probed",
            "firestore transactions: not probed",
            "firestore distributed-transactions: not probed",
            "firestore columnar-analytics: not probed",
            "firestore json-documents: not probed",
            "firestore vector-storage: not probed",
            "firestore vector-similarity: not probed",
            "firestore vector-index: not probed",
            "firestore full-text-search: not probed",
            "firestore document-store: verified",
            "firestore change-streams: not probed",
            "firestore hybrid-execution: not probed",
            "firestore iceberg-tables: not probed",
            "firestore ducklake-tables: not probed",
            "firestore event-broker: not probed",
            "other object-storage: not probed",
            "other relational-sql: not probed",
            "other transactions: not probed",
            "other distributed-transactions: not probed",
            "other columnar-analytics: not probed",
            "other json-documents: not probed",
            "other vector-storage: not probed",
            "other vector-similarity: not probed",
            "other vector-index: not probed",
            "other full-text-search: not probed",
            "other document-store: not probed",
            "other change-streams: not probed",
            "other hybrid-execution: not probed",
            "other iceberg-tables: not probed",
            "other ducklake-tables: not probed",
            "other event-broker: not probed",
            (
                'describe: returned {"status": "failed", "capabilities": {"bigquery": '
                '{"relational-sql": {"documented": "documented", "probe": "failed"}, '
                '"transactions": {"documented": "unsupported", "probe": "refused"}, '
                '"columnar-analytics": {"documented": "documented", "probe": '
                '"verified"}, "json-documents": {"documented": "documented", "probe": '
                '"skipped"}, "full-text-search": {"documented": "documented", "probe": '
                '"refused"}, "document-store": {"documented": "unsupported", "probe": '
                '"not probed"}, "iceberg-tables": {"documented": "unsupported", '
                '"probe": "not probed"}}, "firestore": {"relational-sql": '
                '{"documented": "unsupported", "probe": "not probed"}, "transactions": '
                '{"documented": "documented", "probe": "not probed"}, "json-documents": '
                '{"documented": "documented", "probe": "not probed"}, '
                '"full-text-search": {"documented": "unsupported", "probe": "not '
                'probed"}, "document-store": {"documented": "documented", "probe": '
                '"verified"}, "change-streams": {"documented": "documented", "probe": '
                '"not probed"}}}, "probes": [{"service": "bigquery", "capability": '
                '"relational-sql", "probe": "a", "status": "verified", "detail": '
                '"ok", "elapsed_ms": 1.0}, {"service": "bigquery", "capability": '
                '"relational-sql", "probe": "b", "status": "failed", "detail": '
                '"no", "elapsed_ms": 2.0}, {"service": "bigquery", "capability": '
                '"json-documents", "probe": "c", "status": "skipped", "detail": '
                '"later", "elapsed_ms": 0.0}, {"service": "bigquery", "capability": '
                '"full-text-search", "probe": "d", "status": "refused", "detail": '
                '"refused", "elapsed_ms": 0.0}, {"service": "bigquery", "capability": '
                '"full-text-search", "probe": "e", "status": "skipped", "detail": '
                '"later", "elapsed_ms": 0.0}, {"service": "bigquery", "capability": '
                '"columnar-analytics", "probe": "f", "status": "verified", "detail": '
                '"ok", "elapsed_ms": 0.0}, {"service": "bigquery", "capability": '
                '"columnar-analytics", "probe": "g", "status": "skipped", "detail": '
                '"ok", "elapsed_ms": 0.0}, {"service": "bigquery", "capability": '
                '"transactions", "probe": "h", "status": "refused", "detail": '
                '"refused", "elapsed_ms": 1.3}, {"service": "bigquery", "capability": '
                '"transactions", "probe": "i", "status": "refused", "detail": '
                '"refused", "elapsed_ms": 0.1}, {"service": "bigquery", "capability": '
                'null, "probe": "j", "status": "failed", "detail": "no", '
                '"elapsed_ms": 1.2}, {"service": "firestore", "capability": '
                '"document-store", "probe": "k", "status": "verified", "detail": '
                '"ok", "elapsed_ms": 3.4}], "failed_probes": ["b", "j"]}'
            ),
        ],
    },
    "quota_bigquery": {
        "measured": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 31457280.0, "
                "'unit': 'bytes', 'method': 'bytes billed by 5 job(s) of this principal since "
                "2026-12-01T00:00:00Z', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
        "empty dataset": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 0}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 0.0, 'unit': "
                "'bytes', 'method': 'num_bytes of 0 current table(s); expired or deleted tables "
                "still count against the lifetime allowance', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 0.0, 'unit': "
                "'bytes', 'method': 'bytes billed by 0 job(s) of this principal since "
                "2026-12-01T00:00:00Z', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
        "truncated listing": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 10000.0, 'unit': "
                "'bytes', 'method': 'bytes billed by 10000 job(s) of this principal since "
                "2026-12-01T00:00:00Z (listing truncated)', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
        ],
        "at the limit": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 10000.0, 'unit': "
                "'bytes', 'method': 'bytes billed by 10000 job(s) of this principal since "
                "2026-12-01T00:00:00Z', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
        "listing denied": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': None, 'unit': "
                "'bytes', 'method': 'permission denied', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': None, 'unit': "
                "'bytes', 'method': 'permission denied', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "a table unreadable": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': None, 'unit': "
                "'bytes', 'method': 'the service is unavailable', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 31457280.0, "
                "'unit': 'bytes', 'method': 'bytes billed by 5 job(s) of this principal since "
                "2026-12-01T00:00:00Z', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
        "jobs unavailable": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': None, 'unit': "
                "'bytes', 'method': 'the network request to Google failed', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
        ],
        "another time zone": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2026, 11, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2026-11-30T22:30:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 31457280.0, "
                "'unit': 'bytes', 'method': 'bytes billed by 5 job(s) of this principal since "
                "2026-11-01T00:00:00Z', 'measured_at': '2026-11-30T22:30:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
        "first instant of a month": [
            "bigquery.client_factory('example-project-1.example_dataset', None)",
            "bigquery.list_tables('example-project-1.example_dataset')",
            "bigquery.get_table('example-project-1.example_dataset.a')",
            "bigquery.get_table('example-project-1.example_dataset.b')",
            "bigquery.get_table('example-project-1.example_dataset.c')",
            "bigquery.get_table('example-project-1.example_dataset.d')",
            "bigquery.get_table('example-project-1.example_dataset.e')",
            (
                "bigquery.list_jobs(min_creation_time=datetime.datetime(2027, 1, 1, 0, 0, "
                "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                "max_results=10001)"
            ),
            "bigquery_measurements: returned observations {'tables': 5}",
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 3049.0, "
                "'unit': 'bytes', 'method': 'num_bytes of 5 current table(s); expired or deleted "
                "tables still count against the lifetime allowance', 'measured_at': "
                "'2027-01-01T00:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'query-bytes', 'value': 31457280.0, "
                "'unit': 'bytes', 'method': 'bytes billed by 5 job(s) of this principal since "
                "2027-01-01T00:00:00Z', 'measured_at': '2027-01-01T00:00:00Z', 'basis': "
                "'lower-bound'}"
            ),
        ],
    },
    "quota_firestore": {
        "measured": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=page-2', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 153.5, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 40.0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 524288.0, 'unit': "
                "'bytes', 'method': 'Cloud Monitoring data_and_index_storage_bytes, latest "
                "sample', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "measured with a store": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=page-2', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 153.5, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 40.0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 524288.0, 'unit': "
                "'bytes', 'method': 'Cloud Monitoring data_and_index_storage_bytes, latest "
                "sample', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "billing required, estimated": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "store.client_factory('(default)', None)",
            "store.collection('dpl_publications')",
            "store.dpl_publications.limit(1000)",
            "store.dpl_publications.get()",
            "store.collection('dpl_contracts')",
            "store.dpl_contracts.limit(1000)",
            "store.dpl_contracts.get()",
            "store.collection('dpl_bigquery_publications')",
            "store.dpl_bigquery_publications.limit(1000)",
            "store.dpl_bigquery_publications.get()",
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the operation requires billing, which is "
                "disabled (blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 10779.0, 'unit': "
                "'bytes', 'method': 'estimate of platform-written data: 1 publication(s) with a "
                "recorded estimate, plus ledgers and contracts (Cloud Monitoring requires "
                "billing)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'estimated'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "billing required, no store": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the operation requires billing, which is "
                "disabled (blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'the operation requires billing, which is disabled (blocked "
                "by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "billing required, store denied": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "store.client_factory('(default)', None)",
            "store.collection('dpl_publications')",
            "store.dpl_publications.limit(1000)",
            "store.dpl_publications.get()",
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the operation requires billing, which is "
                "disabled (blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'the operation requires billing, which is disabled (blocked "
                "by policy); read documents failed: permission denied (HTTP 403, reason "
                "IAM_PERMISSION_DENIED).', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "billing required, store too large": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "store.client_factory('(default)', None)",
            "store.collection('dpl_publications')",
            "store.dpl_publications.limit(1000)",
            "store.dpl_publications.get()",
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the operation requires billing, which is "
                "disabled (blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'the operation requires billing, which is disabled (blocked "
                "by policy); dpl_publications holds too many documents to estimate.', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "billing required, store at its bound": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "store.client_factory('(default)', None)",
            "store.collection('dpl_publications')",
            "store.dpl_publications.limit(1000)",
            "store.dpl_publications.get()",
            "store.collection('dpl_contracts')",
            "store.dpl_contracts.limit(1000)",
            "store.dpl_contracts.get()",
            "store.collection('dpl_bigquery_publications')",
            "store.dpl_bigquery_publications.limit(1000)",
            "store.dpl_bigquery_publications.get()",
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the operation requires billing, which is disabled "
                "(blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the operation requires billing, which is "
                "disabled (blocked by policy)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 474915.0, 'unit': "
                "'bytes', 'method': 'estimate of platform-written data: 1 publication(s) with a "
                "recorded estimate, plus ledgers and contracts (Cloud Monitoring requires "
                "billing)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'estimated'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "no storage sample": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=page-2', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 153.5, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 40.0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'no storage sample in 48 hours', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "too many pages": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL&pageToken=again', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'too many pages of monitoring data', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 40.0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 524288.0, 'unit': "
                "'bytes', 'method': 'Cloud Monitoring data_and_index_storage_bytes, latest "
                "sample', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "transport failure": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "store.client_factory('(default)', None)",
            "store.collection('dpl_publications')",
            "store.dpl_publications.limit(1000)",
            "store.dpl_publications.get()",
            "store.collection('dpl_contracts')",
            "store.dpl_contracts.limit(1000)",
            "store.dpl_contracts.get()",
            "store.collection('dpl_bigquery_publications')",
            "store.dpl_bigquery_publications.limit(1000)",
            "store.dpl_bigquery_publications.get()",
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'the network request to Google failed', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'the network request to Google failed', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'the network request to Google failed', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 10779.0, 'unit': "
                "'bytes', 'method': 'estimate of platform-written data: 1 publication(s) with a "
                "recorded estimate, plus ledgers and contracts (Cloud Monitoring requires "
                "billing)', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'estimated'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "malformed answers": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'no storage sample in 48 hours', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "server error": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'a transient backend error', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'a transient backend error', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'a transient backend error', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'a transient backend error', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "accepted": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2026-12-07T12%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-12-07T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': None, 'unit': "
                "'bytes', 'method': 'no storage sample in 48 hours', 'measured_at': "
                "'2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "a day boundary": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-03-08T08%3A00%3A00Z&interval.endTime=2026-03-08T10%3A00%3A00Z"
                "&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops_count%22&inte"
                "rval.startTime=2026-03-08T08%3A00%3A00Z&interval.endTime=2026-03-08T10%3A00%3A00Z"
                "&view=FULL&pageToken=page-2', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_ops_count%22&int"
                "erval.startTime=2026-03-08T08%3A00%3A00Z&interval.endTime=2026-03-08T10%3A00%3A00"
                "Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_ops_count%22&in"
                "terval.startTime=2026-03-08T08%3A00%3A00Z&interval.endTime=2026-03-08T10%3A00%3A0"
                "0Z&view=FULL', None)"
            ),
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-03-06T10%3A00%3A00Z&interval.endTime=2026-03-08T"
                "10%3A00%3A00Z&view=FULL', None)"
            ),
            (
                "firestore_measurements: returned observations {'daily_reset': "
                "'2026-03-08T08:00:00Z'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': 153.5, 'unit': "
                "'operations', 'method': 'Cloud Monitoring read_ops_count since "
                "2026-03-08T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-03-08T10:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': 40.0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring write_ops_count since "
                "2026-03-08T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-03-08T10:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': 0, 'unit': "
                "'operations', 'method': 'Cloud Monitoring delete_ops_count since "
                "2026-03-08T08:00:00Z (midnight Pacific); delayed by a few minutes', "
                "'measured_at': '2026-03-08T10:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 524288.0, 'unit': "
                "'bytes', 'method': 'Cloud Monitoring data_and_index_storage_bytes, latest "
                "sample', 'measured_at': '2026-03-08T10:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-03-08T10:00:00Z', "
                "'basis': 'measured'}"
            ),
        ],
        "no time-zone data": [
            (
                "transport('GET', "
                "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSeries?filte"
                "r=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_index_storage_"
                "bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interval.endTime=2026-12-07T"
                "12%3A00%3A00Z&view=FULL', None)"
            ),
            "firestore_measurements: returned observations {'daily_reset': None}",
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'time-zone data for America/Los_Angeles is not "
                "installed', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-writes', 'value': None, 'unit': "
                "'operations', 'method': 'time-zone data for America/Los_Angeles is not "
                "installed', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-deletes', 'value': None, "
                "'unit': 'operations', 'method': 'time-zone data for America/Los_Angeles is not "
                "installed', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 524288.0, 'unit': "
                "'bytes', 'method': 'Cloud Monitoring data_and_index_storage_bytes, latest "
                "sample', 'measured_at': '2026-12-07T12:00:00Z', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'outbound-transfer', 'value': None, "
                "'unit': 'bytes', 'method': 'not read', 'measured_at': '2026-12-07T12:00:00Z', "
                "'basis': 'measured'}"
            ),
            (
                "pacific_midnight: raised ZoneInfoNotFoundError: 'No time zone found with key "
                "America/Los_Angeles' [cause=None, context=None, suppressed=False]"
            ),
        ],
        "dates": [
            (
                "2026-12-07T12:00:00+00:00: month 2026-12-01T00:00:00+00:00, pacific "
                "2026-12-07T08:00:00+00:00"
            ),
            (
                "2026-03-08T09:59:00+00:00: month 2026-03-01T00:00:00+00:00, pacific "
                "2026-03-08T08:00:00+00:00"
            ),
            (
                "2026-03-08T10:00:00+00:00: month 2026-03-01T00:00:00+00:00, pacific "
                "2026-03-08T08:00:00+00:00"
            ),
            (
                "2026-07-01T06:59:00+00:00: month 2026-07-01T00:00:00+00:00, pacific "
                "2026-06-30T07:00:00+00:00"
            ),
            (
                "2026-11-01T08:30:00+00:00: month 2026-11-01T00:00:00+00:00, pacific "
                "2026-11-01T07:00:00+00:00"
            ),
            (
                "2026-11-01T09:30:00+00:00: month 2026-11-01T00:00:00+00:00, pacific "
                "2026-11-01T07:00:00+00:00"
            ),
            (
                "2027-01-01T07:59:00+00:00: month 2027-01-01T00:00:00+00:00, pacific "
                "2026-12-31T08:00:00+00:00"
            ),
            (
                "2027-01-01T08:00:00-08:00: month 2027-01-01T00:00:00+00:00, pacific "
                "2027-01-01T08:00:00+00:00"
            ),
        ],
        "projected": [
            "projected firestore storage +1024.0 (the planned publication):",
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 1124.0, 'unit': "
                "'bytes', 'method': 'sampled; plus the planned publication', 'measured_at': 't', "
                "'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'unknown', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 5.0, 'unit': "
                "'bytes', 'method': 'listed', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 1031.0, 'unit': "
                "'bytes', 'method': 'again; plus the planned publication', 'measured_at': None, "
                "'basis': 'estimated'}"
            ),
            "projected firestore document-reads +3.0 (the planned reads):",
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 100.0, 'unit': "
                "'bytes', 'method': 'sampled', 'measured_at': 't', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'unknown', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 5.0, 'unit': "
                "'bytes', 'method': 'listed', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 7.0, 'unit': 'bytes', "
                "'method': 'again', 'measured_at': None, 'basis': 'estimated'}"
            ),
            "projected bigquery storage-lifetime +0.5 (half a byte):",
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 100.0, 'unit': "
                "'bytes', 'method': 'sampled', 'measured_at': 't', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'unknown', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 5.5, 'unit': "
                "'bytes', 'method': 'listed; plus half a byte', 'measured_at': 't', 'basis': "
                "'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 7.0, 'unit': 'bytes', "
                "'method': 'again', 'measured_at': None, 'basis': 'estimated'}"
            ),
            "projected other storage +1.0 (nothing):",
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 100.0, 'unit': "
                "'bytes', 'method': 'sampled', 'measured_at': 't', 'basis': 'lower-bound'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'document-reads', 'value': None, 'unit': "
                "'operations', 'method': 'unknown', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'bigquery', 'metric': 'storage-lifetime', 'value': 5.0, 'unit': "
                "'bytes', 'method': 'listed', 'measured_at': 't', 'basis': 'measured'}"
            ),
            (
                "{'provider_id': 'firestore', 'metric': 'storage', 'value': 7.0, 'unit': 'bytes', "
                "'method': 'again', 'measured_at': None, 'basis': 'estimated'}"
            ),
        ],
        "names": [
            "'https://monitoring.googleapis.com/v3/projects/{project}/timeSeries'",
            (
                "{'document-reads': 'firestore.googleapis.com/document/read_ops_count', "
                "'document-writes': 'firestore.googleapis.com/document/write_ops_count', "
                "'document-deletes': 'firestore.googleapis.com/document/delete_ops_count'}"
            ),
            "'firestore.googleapis.com/storage/data_and_index_storage_bytes'",
            "20",
        ],
    },
    "quota_gate": {
        "monitoring needs billing": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": 3049.0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "num_bytes of 5 current table(s); '
                'expired or deleted tables still count against the lifetime allowance", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 10779.0, "basis": '
                '"estimated", "ratio": 1e-05, "action": "ok", "confirms_capacity": '
                'false, "method": "estimate of platform-written data: 1 publication(s) with a '
                "recorded estimate, plus ledgers and contracts (Cloud Monitoring requires "
                'billing)", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "measured and small": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": 3049.0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "num_bytes of 5 current table(s); '
                'expired or deleted tables still count against the lifetime allowance", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 524288.0, "basis": '
                '"lower-bound", "ratio": 0.000488, "action": "ok", "confirms_capacity": '
                'false, "method": "Cloud Monitoring data_and_index_storage_bytes, latest '
                'sample", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": 153.5, '
                '"basis": "lower-bound", "ratio": 0.00307, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring read_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": 40.0, '
                '"basis": "lower-bound", "ratio": 0.002, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring write_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": 0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring delete_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "lifetime storage nearly used": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": '
                '10307921510.0, "basis": "lower-bound", "ratio": 0.96, "action": '
                '"stop-non-essential", "confirms_capacity": false, "method": "num_bytes of '
                "1 current table(s); expired or deleted tables still count against the lifetime "
                'allowance", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 10779.0, "basis": '
                '"estimated", "ratio": 1e-05, "action": "ok", "confirms_capacity": '
                'false, "method": "estimate of platform-written data: 1 publication(s) with a '
                "recorded estimate, plus ledgers and contracts (Cloud Monitoring requires "
                'billing)", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the operation requires billing, '
                'which is disabled (blocked by policy)", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: stop-non-essential",
            "gate essential=False large=True: stop-non-essential",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "lifetime storage restricting": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": '
                '9556302233.0, "basis": "lower-bound", "ratio": 0.89, "action": '
                '"restrict-large", "confirms_capacity": false, "method": "num_bytes of 1 '
                "current table(s); expired or deleted tables still count against the lifetime "
                'allowance", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 524288.0, "basis": '
                '"lower-bound", "ratio": 0.000488, "action": "ok", "confirms_capacity": '
                'false, "method": "Cloud Monitoring data_and_index_storage_bytes, latest '
                'sample", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": 153.5, '
                '"basis": "lower-bound", "ratio": 0.00307, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring read_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": 40.0, '
                '"basis": "lower-bound", "ratio": 0.002, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring write_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": 0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring delete_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "lifetime storage informing": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": '
                '8053063680.0, "basis": "lower-bound", "ratio": 0.75, "action": "info", '
                '"confirms_capacity": false, "method": "num_bytes of 1 current table(s); '
                'expired or deleted tables still count against the lifetime allowance", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 524288.0, "basis": '
                '"lower-bound", "ratio": 0.000488, "action": "ok", "confirms_capacity": '
                'false, "method": "Cloud Monitoring data_and_index_storage_bytes, latest '
                'sample", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": 153.5, '
                '"basis": "lower-bound", "ratio": 0.00307, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring read_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": 40.0, '
                '"basis": "lower-bound", "ratio": 0.002, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring write_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": 0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring delete_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "Firestore busy": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": 3049.0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "num_bytes of 5 current table(s); '
                'expired or deleted tables still count against the lifetime allowance", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 966367641.0, "basis": '
                '"lower-bound", "ratio": 0.9, "action": "restrict-large", '
                '"confirms_capacity": false, "method": "Cloud Monitoring '
                'data_and_index_storage_bytes, latest sample", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": 46000.0, '
                '"basis": "lower-bound", "ratio": 0.92, "action": "restrict-large", '
                '"confirms_capacity": false, "method": "Cloud Monitoring read_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": 40.0, '
                '"basis": "lower-bound", "ratio": 0.002, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring write_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": 0, '
                '"basis": "lower-bound", "ratio": 0.0, "action": "ok", '
                '"confirms_capacity": false, "method": "Cloud Monitoring delete_ops_count '
                'since 2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "nothing readable": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "permission denied", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "permission denied", '
                '"measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": null, "basis": null, '
                '"ratio": null, "action": "unknown", "confirms_capacity": false, '
                '"method": "the network request to Google failed", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the network request to Google '
                'failed", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the network request to Google '
                'failed", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "the network request to Google '
                'failed", "measured_at": "2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": "not read", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "a planned publication": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": '
                '10200547328.0, "basis": "lower-bound", "ratio": 0.95, "action": '
                '"stop-non-essential", "confirms_capacity": false, "method": "num_bytes of '
                "1 current table(s); expired or deleted tables still count against the lifetime "
                'allowance; plus the plan", "measured_at": "2026-12-07T12:00:00Z", '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": 31457280.0, '
                '"basis": "lower-bound", "ratio": 2.9e-05, "action": "ok", '
                '"confirms_capacity": false, "method": "bytes billed by 5 job(s) of this '
                'principal since 2026-12-01T00:00:00Z", "measured_at": '
                '"2026-12-07T12:00:00Z", "source": '
                '"https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": null, "basis": null, '
                '"ratio": null, "action": "unknown", "confirms_capacity": false, '
                '"method": null, "measured_at": null, "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: stop-non-essential",
            "gate essential=False large=True: stop-non-essential",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "nothing registered": [
            (
                "assess: raised KeyError: \"Unknown provider 'bigquery' in measurements.\" "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "firestore not registered": [
            (
                "assess: raised KeyError: \"Unknown provider 'firestore' in measurements.\" "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "an unknown metric": [
            (
                "assess: raised KeyError: \"bigquery has no quota named 'rows'.\" [cause=None, "
                "context=None, suppressed=False]"
            ),
        ],
        "another unit": [
            (
                "assess: raised ValueError: firestore storage must be measured in bytes. "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "a negative figure": [
            (
                "assess: raised ValueError: firestore storage cannot be negative. [cause=None, "
                "context=None, suppressed=False]"
            ),
        ],
        "a duplicate": [
            (
                "assess: raised ValueError: Duplicate measurement for bigquery storage-lifetime. "
                "[cause=None, context=None, suppressed=False]"
            ),
        ],
        "measured basis": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 1.0, "basis": '
                '"measured", "ratio": 0.0, "action": "ok", "confirms_capacity": true, '
                '"method": "m", "measured_at": "t", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "exactly at 95%": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 1020054732.8, "basis": '
                '"measured", "ratio": 0.95, "action": "stop-non-essential", '
                '"confirms_capacity": false, "method": "m", "measured_at": "t", '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: stop-non-essential",
            "gate essential=False large=True: stop-non-essential",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "exactly at 85%": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 912680550.4, "basis": '
                '"measured", "ratio": 0.85, "action": "restrict-large", '
                '"confirms_capacity": false, "method": "m", "measured_at": "t", '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
        "exactly at 70%": [
            "assess: returned 7",
            (
                '{"provider": "bigquery", "metric": "storage-lifetime", "limit": '
                '10737418240, "unit": "bytes", "period": "lifetime", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "bigquery", "metric": "query-bytes", "limit": '
                '1099511627776, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://docs.cloud.google.com/bigquery/docs/sandbox"}'
            ),
            (
                '{"provider": "firestore", "metric": "storage", "limit": 1073741824, '
                '"unit": "bytes", "period": "instant", "used": 751619276.8, "basis": '
                '"measured", "ratio": 0.7, "action": "info", "confirms_capacity": true, '
                '"method": "m", "measured_at": "t", "source": '
                '"https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-reads", "limit": 50000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-writes", "limit": 20000, '
                '"unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "document-deletes", "limit": '
                '20000, "unit": "operations", "period": "day-pacific", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            (
                '{"provider": "firestore", "metric": "outbound-transfer", "limit": '
                '10737418240, "unit": "bytes", "period": "month", "used": null, '
                '"basis": null, "ratio": null, "action": "unknown", '
                '"confirms_capacity": false, "method": null, "measured_at": null, '
                '"source": "https://firebase.google.com/docs/firestore/pricing"}'
            ),
            "gate essential=False large=False: ok",
            "gate essential=False large=True: restrict-large",
            "gate essential=True large=False: ok",
            "gate essential=True large=True: restrict-large",
        ],
    },
}


# Tests ------------------------------------------------------------------------------------

CONNECTORS = SimpleNamespace(
    firestore=google_firestore,
    publication=google_publication,
    capabilities=google_capabilities,
    quota=google_quota,
    bigquery=google_bigquery,
    settings=google_settings,
    tables=core_tables,
    registry=provider_registry,
    model=core_providers,
)
"""This package's modules, in the roles the scenarios give the lab's."""
CASES = [(scenario, case) for scenario, cases in FROZEN.items() for case in cases]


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
def reports() -> dict[str, dict[str, Any]]:
    """Every scenario on this package's modules."""
    with _registry() as register:
        return {name: run(CONNECTORS, register) for name, run in SCENARIOS.items()}


@pytest.mark.parametrize(("scenario", "case"), CASES)
def test_calls_and_outcomes_are_frozen(
    reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert reports[scenario][case] == FROZEN[scenario][case]


def test_every_case_is_frozen(reports: dict[str, dict[str, Any]]) -> None:
    assert {name: list(cases) for name, cases in reports.items()} == {
        name: list(cases) for name, cases in FROZEN.items()
    }


def test_the_registry_is_restored() -> None:
    saved = provider_registry.REGISTRATIONS, provider_registry._registered
    with _registry() as register:
        register({"bigquery": documented.BIGQUERY})
        assert provider_registry.provider("bigquery") is documented.BIGQUERY
    assert provider_registry.REGISTRATIONS is saved[0]
    assert provider_registry._registered is saved[1]


def test_no_frozen_output_carries_a_raw_error_message() -> None:
    assert SECRET not in repr(FROZEN)


def test_the_scenario_providers_are_the_documented_profiles() -> None:
    """The reports and assessments above were built over the documented profiles themselves."""
    assert bigquery_provider(core_providers) == documented.BIGQUERY
    assert firestore_provider(core_providers) == documented.FIRESTORE


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
