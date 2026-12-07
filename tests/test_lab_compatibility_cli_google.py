"""Byte-equality with data-platform-lab for the Google Cloud CLI and its runtime.

The prog strings, every help text, message, refusal and sanitised error, the exit codes and the
JSON the ``gcp``, ``bigquery`` and ``firestore`` commands print and write must not change when
the lab's ``data-platform-lab gcp``, ``bigquery`` and ``firestore`` start calling these
functions: operators and workflows read that output, and the lab's receipts, reports and ledger
entries are compared with earlier ones. So must what the commands do and in which order: which
credentials, REST calls and clients they open, that billing is read and refused before any
service is touched, every query, load, read and write, and that every session is closed. Every
expected value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a
``git archive`` export of ``python/src`` with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and
3.14, which agreed, and frozen here. The scenario code is shared: it is the code that ran
against the lab. The commands run against recording stand-ins for google-auth and its REST
session, google-cloud-bigquery, google-cloud-firestore and pyarrow over one in-memory project,
never a Google Cloud API; a raw error's message never reaches the output. Only argparse's own
usage wrapping and choice quoting, which differ between Python versions, are normalised
(``_lines``). This package runs in lab mode: ``DEFAULT_CACHE`` is the lab's research cache, as
the lab's root sets it. All identifiers are neutral examples.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import json
import os
import re
from collections.abc import Callable, Iterator, Mapping
from contextlib import chdir, contextmanager, redirect_stderr, redirect_stdout
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from data_platform_core import tables as core_tables
from data_platform_core.config import errors as core_errors
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.cli import google as connectors_google_cli
from data_platform_connectors.cli import google_runtime as connectors_google_runtime
from data_platform_connectors.cli import support as connectors_cli_support
from data_platform_connectors.document import publication as document_publication
from data_platform_connectors.google import auth as google_auth
from data_platform_connectors.google import bigquery as google_bigquery
from data_platform_connectors.google import capabilities as google_capabilities
from data_platform_connectors.google import firestore as google_firestore
from data_platform_connectors.google import publication as google_publication
from data_platform_connectors.google import settings as google_settings
from data_platform_connectors.providers import documented as documented_providers
from data_platform_connectors.providers import registry as provider_registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# gcp/cli.py and gcp/runtime.py (with the gcp/ modules, config/gcp.py, config/providers.py,
# documents/publication.py, publishing/cli_support.py and tables.py they call) at SOURCE_COMMIT.
# Each scenario takes ``modules``, the modules it drives in the roles the lab's play (``cli``
# and ``runtime`` for the two CLI modules; ``support``, whose source resolver a case installs;
# ``auth``, ``bigquery``, ``firestore``, ``capabilities``, ``publication`` and ``documents``,
# whose clocks, timers and imports a case fixes; ``model``, the provider model; ``tables`` and
# ``errors`` for the exceptions a resolver raises), a scratch directory, and ``register``, which
# makes a mapping of providers the registry that ``assess`` and the capability report read.
# google-auth and its REST session, google-cloud-bigquery, google-cloud-firestore and pyarrow
# are recording stand-ins over one in-memory project; no command reaches a network or needs a
# credential. Every identifier is a neutral example.

LONG = 600
"""A logged argument whose ``repr`` is longer is logged as its length and SHA-256."""
PROJECT_ID = "example-project-1"
PROJECT_NUMBER = "123456789012"
SERVICE_ACCOUNT = f"example-ci@{PROJECT_ID}.iam.gserviceaccount.com"
POOL_PROVIDER = (
    f"projects/{PROJECT_NUMBER}/locations/global/workloadIdentityPools/example-pool"
    "/providers/example-provider"
)
DATASET = "example_dataset"
TOKEN = "ya29.example-access-token-never-printed"
SECRET = "internal detail that must never surface"
"""Carried by every raw error and error body below; no frozen output may contain it."""
CLOCK = datetime(2026, 12, 7, 12, 0, 0)
"""What ``datetime.now`` returns in the CLI, auth and publication modules (in the given zone)."""
CREATED = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
ENVIRON = {
    "GOOGLE_CLOUD_PROJECT": PROJECT_ID,
    "GOOGLE_CLOUD_PROJECT_NUMBER": PROJECT_NUMBER,
    "GCP_AUTH_MODE": "adc",
    "GCP_WORKLOAD_IDENTITY_PROVIDER": POOL_PROVIDER,
    "GCP_SERVICE_ACCOUNT": SERVICE_ACCOUNT,
    "BIGQUERY_DATASET": DATASET,
    "BIGQUERY_LOCATION": "US",
    "BIGQUERY_MODE": "sandbox",
    "BIGQUERY_MAX_BYTES_BILLED": "10485760",
    "FIRESTORE_DATABASE": "(default)",
    "FIRESTORE_LOCATION": "nam5",
    "GCP_ALLOW_BILLING": "false",
}
ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0", "NO_COLOR": "1", "FORCE_COLOR": None}
"""Process settings while a command runs: argparse wraps at 100 columns, never in colour."""
SANDBOX_DOCS = "https://docs.cloud.google.com/bigquery/docs/sandbox"
FIRESTORE_PRICING = "https://firebase.google.com/docs/firestore/pricing"
_CHOICES = re.compile(r"\(choose from (?P<choices>.*)\)$")


def _lines(text: str) -> list[str]:
    """``text`` as lines, with each argparse usage on one line and invalid choices unquoted.

    Python 3.13 wraps a long usage differently from 3.11 and 3.12, and Python 3.12 stopped
    quoting the choices of an invalid-choice error. Neither comes from the CLIs, so neither is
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


class _Log:
    """Every call made on a stand-in, in order, as strings."""

    def __init__(self) -> None:
        self.log: list[str] = []

    @staticmethod
    def shown(value: Any) -> str:
        text = repr(value)
        if len(text) <= LONG:
            return text
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return f"<{len(text)} characters, sha256 {digest}>"

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [self.shown(item) for item in args]
        shown += [f"{key}={self.shown(item)}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")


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


class _ApiError(Exception):
    """Shaped like a google.api_core or google.auth exception: ``code``, ``errors``, ``reason``."""


def _error(name: str, message: str = SECRET, **attributes: Any) -> Exception:
    """An exception whose class name is a Google one, carrying ``SECRET`` in its message."""
    error: Exception = type(name, (_ApiError,), {})(f"{message} ({SECRET})")
    for key, value in attributes.items():
        setattr(error, key, value)
    return error


class _Failures:
    """Planned failures by operation: each call takes the next plan (``None`` succeeds)."""

    def __init__(self, plans: Mapping[str, list[Exception | None]] | None = None) -> None:
        self.plans = {key: list(value) for key, value in (plans or {}).items()}

    def check(self, key: str) -> None:
        queue = self.plans.get(key)
        if queue:
            planned = queue.pop(0)
            if planned is not None:
                raise planned


class _Time:
    """A stand-in for :mod:`time`: ``perf_counter`` moves on 1.5 ms per call."""

    def __init__(self) -> None:
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.0015
        return self.now


class _Uuid:
    """A stand-in for :mod:`uuid`: ``uuid4`` is logged and fixed."""

    def __init__(self, log: _Log) -> None:
        self.log = log

    def uuid4(self) -> SimpleNamespace:
        self.log.record("uuid4")
        return SimpleNamespace(hex="0f1e2d3c4b5a69788796a5b4c3d2e1f0")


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


# google-auth: credentials whose class names their kind, issuing a token on refresh.

KINDS = {
    "user": "google.oauth2.credentials",
    "workload-identity": "google.auth.identity_pool",
    "key": "google.oauth2.service_account",
    "unknown": "example.credentials",
}


class _Credentials:
    """google-auth credentials: ``refresh`` issues :data:`TOKEN`, valid for an hour."""

    def __init__(
        self,
        log: _Log,
        *,
        principal: str | None = None,
        issues: bool = True,
        failure: Exception | None = None,
    ) -> None:
        self.log = log
        self.token: str | None = None
        self.expiry: datetime | None = None
        self.quota_project_id: str | None = None
        self.issues = issues
        self.failure = failure
        if principal is not None:
            self.service_account_email = principal

    def with_quota_project(self, quota_project_id: str | None) -> Any:
        self.log.record("credentials.with_quota_project", quota_project_id)
        changed = type(self).__new__(type(self))
        changed.__dict__.update(self.__dict__)
        changed.quota_project_id = quota_project_id
        return changed

    def refresh(self, request: Any) -> None:
        self.log.record("credentials.refresh", request)
        if self.failure is not None:
            raise self.failure
        if self.issues:
            self.token = TOKEN
            self.expiry = CLOCK + timedelta(hours=1)  # Naive UTC, as google-auth sets it.


def _credentials(log: _Log, kind: str, **options: Any) -> _Credentials:
    """Credentials whose class identifies as ``<module>.Credentials`` for ``kind``."""
    namespace = {"__module__": KINDS[kind], "__qualname__": "Credentials"}
    cls = type("Credentials", (_Credentials,), namespace)
    principal = SERVICE_ACCOUNT if kind == "workload-identity" else None
    made: _Credentials = cls(log, principal=principal, **options)
    return made


# The REST APIs: Cloud Billing, Resource Manager, Firestore Admin and Cloud Monitoring.

DATABASE = {
    "type": "FIRESTORE_NATIVE",
    "locationId": "nam5",
    "databaseEdition": "STANDARD",
    "freeTier": True,
    "deleteProtectionState": "DELETE_PROTECTION_ENABLED",
    "pointInTimeRecoveryEnablement": "POINT_IN_TIME_RECOVERY_DISABLED",
}
DENIED = {
    "error": {
        "code": 403,
        "status": "PERMISSION_DENIED",
        "message": f"Permission denied for {SERVICE_ACCOUNT}: {SECRET}",
        "details": [{"reason": "IAM_PERMISSION_DENIED"}],
    }
}
BILLING_REQUIRED = {
    "error": {
        "code": 403,
        "status": "PERMISSION_DENIED",
        "message": f"This API method requires billing to be enabled. {SECRET}",
    }
}


class _Rest:
    """Answers the REST requests by URL and logs each one.

    ``billing`` is ``disabled``, ``enabled``, ``absent`` (no flag) or ``unknown`` (refused);
    ``monitoring`` maps a metric type to its time series, and ``None`` refuses Monitoring
    because it requires billing.
    """

    def __init__(
        self,
        log: _Log,
        *,
        billing: str = "disabled",
        number: str = PROJECT_NUMBER,
        project_status: int = 200,
        database: Mapping[str, object] | None = None,
        monitoring: Mapping[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self.log = log
        self.billing = billing
        self.number = number
        self.project_status = project_status
        self.database = dict(DATABASE if database is None else database)
        self.monitoring = monitoring

    def __call__(
        self, method: str, url: str, body: Mapping[str, object] | None
    ) -> tuple[int, Mapping[str, object]]:
        self.log.record("rest", method, url, body)
        host = urlsplit(url).netloc
        if host == "cloudbilling.googleapis.com":
            if self.billing == "unknown":
                return 403, DENIED
            if self.billing == "absent":
                return 200, {}
            return 200, {"billingEnabled": self.billing == "enabled", "projectId": PROJECT_ID}
        if host == "cloudresourcemanager.googleapis.com":
            if self.project_status != 200:
                return self.project_status, DENIED
            return 200, {"name": f"projects/{self.number}", "state": "ACTIVE"}
        if host == "firestore.googleapis.com":
            return 200, dict(self.database)
        if host == "monitoring.googleapis.com":
            if self.monitoring is None:
                return 403, BILLING_REQUIRED
            query = parse_qs(urlsplit(url).query)
            metric = re.findall(r'"([^"]+)"', query["filter"][0])[0]
            return 200, {"timeSeries": self.monitoring.get(metric, [])}
        return 404, {"error": {"code": 404, "status": "NOT_FOUND", "message": SECRET}}


# google-cloud-bigquery: the module, clients, jobs and one dataset.


class _Parameter:
    def __init__(self, name: str | None, type_: str, value: object) -> None:
        self.name = name
        self.type_ = type_
        self.value = value

    def __repr__(self) -> str:
        return f"ScalarQueryParameter({self.name!r}, {self.type_!r}, {self.value!r})"


class _QueryConfig:
    def __init__(self, **options: Any) -> None:
        self.options = options
        self.dry_run = bool(options.get("dry_run", False))

    def __repr__(self) -> str:
        shown = ", ".join(f"{key}={value!r}" for key, value in self.options.items())
        return f"QueryJobConfig({shown})"


class _SchemaField:
    def __init__(self, name: str, field_type: str, mode: str | None = "NULLABLE") -> None:
        self.name = name
        self.field_type = field_type
        self.mode = mode

    def __repr__(self) -> str:
        return f"SchemaField({self.name!r}, {self.field_type!r}, mode={self.mode!r})"


class _LoadConfig:
    def __init__(self, **options: Any) -> None:
        self.options = options
        self.write_disposition = options.get("write_disposition")
        self.schema: list[_SchemaField] = list(options.get("schema", []))

    def __repr__(self) -> str:
        shown = ", ".join(f"{key}={value!r}" for key, value in self.options.items())
        return f"LoadJobConfig({shown})"


@dataclasses.dataclass
class _Answer:
    """How the dataset answers one statement."""

    statement_type: str = "SELECT"
    columns: tuple[str, ...] = ("f0_",)
    rows: tuple[tuple[Any, ...], ...] = ((1,),)
    bytes_processed: int = 0
    bytes_billed: int = 0
    error: Exception | None = None
    referenced: tuple[str, ...] = ()


class _Row:
    def __init__(self, values: tuple[Any, ...]) -> None:
        self._values = values

    def values(self) -> tuple[Any, ...]:
        return self._values


class _Rows:
    def __init__(self, columns: tuple[str, ...], rows: tuple[tuple[Any, ...], ...]) -> None:
        self.schema = [_SchemaField(name, "STRING") for name in columns]
        self._rows = [_Row(row) for row in rows]

    def __iter__(self) -> Iterator[_Row]:
        return iter(self._rows)


class _Job:
    def __init__(self, log: _Log, answer: _Answer, config: _QueryConfig, number: int) -> None:
        self.log = log
        self.answer = answer
        self.job_id = f"job-{number}"
        self.location = "US"
        self.statement_type = answer.statement_type
        self.total_bytes_processed = answer.bytes_processed
        self.total_bytes_billed = None if config.dry_run else answer.bytes_billed
        self.referenced_tables = [
            SimpleNamespace(project=PROJECT_ID, dataset_id=DATASET, table_id=table)
            for table in answer.referenced
        ]
        self.state = "DONE"
        self.cache_hit = False
        self.slot_millis = 3
        self.created = CREATED
        self.ended = CREATED + timedelta(milliseconds=250)
        self.error_result = None
        self.dry_run = config.dry_run

    def result(self, timeout: float | None = None, max_results: int | None = None) -> _Rows:
        self.log.record(f"{self.job_id}.result", timeout=timeout, max_results=max_results)
        if self.answer.error is not None:
            raise self.answer.error
        rows = self.answer.rows if max_results is None else self.answer.rows[:max_results]
        return _Rows(self.answer.columns, rows)

    def to_arrow(self, create_bqstorage_client: bool = True) -> Any:
        self.log.record(f"{self.job_id}.to_arrow", create_bqstorage_client=create_bqstorage_client)
        return SimpleNamespace(num_rows=len(self.answer.rows), num_columns=len(self.answer.columns))


class _LoadJob:
    def __init__(self, log: _Log, number: int, rows: int) -> None:
        self.log = log
        self.job_id = f"load-{number}"
        self.location = "US"
        self.state = "DONE"
        self.output_rows = rows
        self.created = CREATED
        self.ended = CREATED + timedelta(seconds=2)
        self.error_result = None

    def result(self, timeout: float | None = None) -> _LoadJob:
        self.log.record(f"{self.job_id}.result", timeout=timeout)
        return self


@dataclasses.dataclass
class _Table:
    table_id: str
    schema: list[_SchemaField]
    rows: list[tuple[Any, ...]]
    num_bytes: int
    expires: datetime | None = None
    labels: dict[str, str] = dataclasses.field(default_factory=dict)
    description: str | None = None
    created: datetime | None = CREATED
    table_type: str = "TABLE"

    @property
    def num_rows(self) -> int:
        return len(self.rows)

    @property
    def reference(self) -> str:
        return f"{PROJECT_ID}.{DATASET}.{self.table_id}"


LEGACY_TYPES = {"INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN"}
"""BigQuery reads standard types back under their legacy names."""
_AGGREGATE = re.compile(
    r"^SELECT COUNT\(\*\), COUNT\(DISTINCT TO_JSON_STRING\(STRUCT\((?P<keys>[^)]*)\)\)\), "
    r"(?P<nulls>.*) FROM `(?P<table>[^`]+)`$",
    re.DOTALL,
)


class _BigQueryModule:
    """``google.cloud.bigquery`` as the adapter uses it; ``Client`` opens a client."""

    ScalarQueryParameter = _Parameter
    QueryJobConfig = _QueryConfig
    LoadJobConfig = _LoadConfig
    SchemaField = _SchemaField

    def __init__(self, world: _World) -> None:
        self.world = world

    def Client(self, **kwargs: Any) -> _BigQueryClient:
        shown = {
            key: type(value).__module__ if key == "credentials" else value
            for key, value in kwargs.items()
        }
        self.world.log.record("bigquery.Client", **shown)
        return self.world.new_bigquery_client()


class _BigQueryClient:
    """One client of the dataset; every call is logged under the client's name."""

    def __init__(self, world: _World, name: str) -> None:
        self.world = world
        self.name = name

    def _call(self, operation: str, *args: Any, **kwargs: Any) -> None:
        self.world.log.record(f"{self.name}.{operation}", *args, **kwargs)
        self.world.failures.check(f"bigquery.{operation}")

    def query(self, sql: str, job_config: _QueryConfig, location: str | None = None) -> _Job:
        self._call("query", sql, job_config, location=location)
        world = self.world
        answer = world.answers.get(sql) or world.aggregate(sql) or _Answer()
        job = _Job(world.log, answer, job_config, len(world.jobs) + 1)
        world.jobs.append(job)
        return job

    def get_dataset(self, reference: str) -> Any:
        self._call("get_dataset", reference)
        return SimpleNamespace(
            location=self.world.dataset_location,
            default_table_expiration_ms=5_184_000_000,
            created=CREATED,
        )

    def list_tables(self, reference: str) -> list[Any]:
        self._call("list_tables", reference)
        return [SimpleNamespace(reference=table.reference) for table in self.world.tables.values()]

    def get_table(self, reference: object) -> _Table:
        self._call("get_table", reference)
        name = str(reference).rsplit(".", 1)[-1]
        if name not in self.world.tables:
            raise _error("NotFound", f"Not found: Table {reference}", code=404)
        return self.world.tables[name]

    def load_table_from_file(
        self,
        file: Any,
        destination: str,
        job_config: _LoadConfig,
        location: str | None = None,
        rewind: bool = False,
    ) -> _LoadJob:
        data = file.read()
        digest = hashlib.sha256(data).hexdigest()
        shown = _Shown(f"<{len(data)} bytes of stand-in Parquet, sha256 {digest}>")
        self._call(
            "load_table_from_file",
            shown,
            destination,
            job_config=job_config,
            location=location,
            rewind=rewind,
        )
        world = self.world
        name = destination.rsplit(".", 1)[-1]
        existing = world.tables.get(name)
        if existing is not None and existing.rows and job_config.write_disposition == "WRITE_EMPTY":
            raise _error("BadRequest", f"Already Exists: Table {destination}", code=400)
        payload = json.loads(data.decode("utf-8"))
        names = [item.name for item in job_config.schema]
        columns = [payload["columns"][payload["names"].index(name)] for name in names]
        rows = [tuple(row) for row in zip(*columns, strict=True)]
        for index, item in enumerate(job_config.schema):
            if item.mode == "REQUIRED" and any(row[index] is None for row in rows):
                raise _error("BadRequest", "Required field cannot be null", code=400)
        schema = [
            _SchemaField(item.name, LEGACY_TYPES.get(item.field_type, item.field_type), item.mode)
            for item in job_config.schema
        ]
        world.tables[name] = _Table(
            name, schema, rows, 10 * len(rows), expires=CREATED + timedelta(days=60)
        )
        world.loads += 1
        return _LoadJob(world.log, world.loads, len(rows))

    def list_rows(
        self, table: _Table, selected_fields: list[_SchemaField], max_results: int
    ) -> list[_Row]:
        self._call("list_rows", table.table_id, selected_fields, max_results=max_results)
        names = [item.name for item in table.schema]
        indexes = [names.index(item.name) for item in selected_fields]
        return [_Row(tuple(row[i] for i in indexes)) for row in table.rows[:max_results]]

    def update_table(self, table: _Table, fields: list[str]) -> _Table:
        self._call("update_table", table.table_id, fields, table.labels, table.description)
        return table

    def list_jobs(
        self, min_creation_time: datetime, all_users: bool, state_filter: str, max_results: int
    ) -> list[_Job]:
        self._call(
            "list_jobs",
            min_creation_time=min_creation_time,
            all_users=all_users,
            state_filter=state_filter,
            max_results=max_results,
        )
        return [job for job in self.world.jobs if not job.dry_run][:max_results]

    def close(self) -> None:
        self._call("close")


# google-cloud-firestore: the module, clients, queries, batches and one database.

_OPERATIONS: dict[str, Callable[[Any, Any], bool]] = {
    "==": lambda a, b: bool(a == b),
    "!=": lambda a, b: bool(a != b),
    "<": lambda a, b: a is not None and a < b,
    "<=": lambda a, b: a is not None and a <= b,
    ">": lambda a, b: a is not None and a > b,
    ">=": lambda a, b: a is not None and a >= b,
    "in": lambda a, b: a in b,
    "not-in": lambda a, b: a not in b,
    "array-contains": lambda a, b: isinstance(a, list) and b in a,
    "array-contains-any": lambda a, b: isinstance(a, list) and any(item in a for item in b),
}


class _FieldFilter:
    def __init__(self, field_path: str, op_string: str, value: object) -> None:
        self.field_path = field_path
        self.op_string = op_string
        self.value = value

    def __repr__(self) -> str:
        return f"FieldFilter({self.field_path!r}, {self.op_string!r}, {self.value!r})"


class _FirestoreModule:
    """``google.cloud.firestore`` as the adapter uses it; ``Client`` opens a client."""

    FieldFilter = _FieldFilter

    class Query:
        ASCENDING = "ASCENDING"
        DESCENDING = "DESCENDING"

    def __init__(self, world: _World) -> None:
        self.world = world

    @staticmethod
    def transactional(function: Callable[[Any], Any]) -> Callable[[Any], Any]:
        def run(transaction: Any) -> Any:
            result = function(transaction)
            transaction.commit()
            return result

        return run

    def Client(self, **kwargs: Any) -> _FirestoreClient:
        shown = {
            key: type(value).__module__ if key == "credentials" else value
            for key, value in kwargs.items()
        }
        self.world.log.record("firestore.Client", **shown)
        return self.world.new_firestore_client()


class _Snapshot:
    def __init__(self, identifier: str, data: dict[str, Any] | None) -> None:
        self.id = identifier
        self.exists = data is not None
        self._data = data

    def to_dict(self) -> dict[str, Any] | None:
        return None if self._data is None else dict(self._data)


class _FirestoreClient:
    """One client of the database; every read and write is logged under the client's name."""

    def __init__(self, world: _World, name: str) -> None:
        self.world = world
        self.name = name

    def call(self, operation: str, *args: Any, **kwargs: Any) -> None:
        self.world.log.record(f"{self.name}.{operation}", *args, **kwargs)
        self.world.failures.check(f"firestore.{operation}")

    def collection(self, path: str) -> _FsQuery:
        return _FsQuery(self, path)

    def collections(self) -> list[Any]:
        self.call("collections")
        roots = sorted({path for path, documents in self.world.store.items() if documents})
        return [SimpleNamespace(id=name) for name in roots if "/" not in name]

    def batch(self) -> _FsBatch:
        return _FsBatch(self, "batch")

    def transaction(self) -> _FsBatch:
        return _FsBatch(self, "transaction")

    def close(self) -> None:
        self.call("close")


@dataclasses.dataclass
class _FsQuery:
    client: _FirestoreClient
    path: str
    filters: tuple[_FieldFilter, ...] = ()
    ordering: tuple[str, str] | None = None
    limit_to: int | None = None
    after: _Snapshot | None = None

    def document(self, identifier: str) -> _FsDocument:
        return _FsDocument(self.client, self.path, identifier)

    def where(self, *, filter: _FieldFilter) -> _FsQuery:
        return dataclasses.replace(self, filters=(*self.filters, filter))

    def order_by(self, field_path: str, direction: str = "ASCENDING") -> _FsQuery:
        return dataclasses.replace(self, ordering=(field_path, direction))

    def limit(self, count: int) -> _FsQuery:
        return dataclasses.replace(self, limit_to=count)

    def start_after(self, snapshot: _Snapshot) -> _FsQuery:
        return dataclasses.replace(self, after=snapshot)

    def _matching(self) -> list[tuple[str, dict[str, Any]]]:
        items = sorted(self.client.world.store.get(self.path, {}).items())
        for item in self.filters:
            compare = _OPERATIONS[item.op_string]
            items = [
                (key, data) for key, data in items if compare(data.get(item.field_path), item.value)
            ]
        if self.ordering is not None:
            name, direction = self.ordering
            items = [(key, data) for key, data in items if name in data]
            items.sort(key=lambda pair: pair[1][name], reverse=direction == "DESCENDING")
        if self.after is not None:
            keys = [key for key, _ in items]
            items = items[keys.index(self.after.id) + 1 :] if self.after.id in keys else []
        return items

    def get(self) -> list[_Snapshot]:
        self.client.call(
            "query",
            self.path,
            filters=list(self.filters),
            order_by=self.ordering,
            limit=self.limit_to,
            after=None if self.after is None else self.after.id,
        )
        items = self._matching()
        if self.limit_to is not None:
            items = items[: self.limit_to]
        return [_Snapshot(key, dict(data)) for key, data in items]

    def _aggregation(self, kind: str, compute: Callable[[], float]) -> Any:
        def get() -> list[list[Any]]:
            self.client.call(kind, self.path, filters=list(self.filters))
            return [[SimpleNamespace(value=compute())]]

        return SimpleNamespace(get=get)

    def count(self, alias: str = "count") -> Any:
        return self._aggregation("count", lambda: float(len(self._matching())))

    def sum(self, field_path: str, alias: str = "sum") -> Any:
        return self._aggregation(
            "sum", lambda: float(sum(data.get(field_path, 0) for _, data in self._matching()))
        )

    def avg(self, field_path: str, alias: str = "avg") -> Any:
        def average() -> float:
            values = [data[field_path] for _, data in self._matching() if field_path in data]
            return float(sum(values) / len(values))

        return self._aggregation("avg", average)


@dataclasses.dataclass
class _FsDocument:
    client: _FirestoreClient
    path: str
    identifier: str

    @property
    def documents(self) -> dict[str, dict[str, Any]]:
        return self.client.world.store.setdefault(self.path, {})

    def get(self, transaction: object | None = None) -> _Snapshot:
        self.client.call("get", f"{self.path}/{self.identifier}")
        found = self.documents.get(self.identifier)
        return _Snapshot(self.identifier, None if found is None else dict(found))

    def set(self, data: Mapping[str, Any], merge: bool = False) -> None:
        current = self.documents.get(self.identifier, {}) if merge else {}
        self.documents[self.identifier] = {**current, **dict(data)}

    def create(self, data: Mapping[str, Any]) -> None:
        self.client.call("create", f"{self.path}/{self.identifier}", dict(data))
        if self.identifier in self.documents:
            raise _error("Conflict", "Document already exists", code=409)
        self.set(data)

    def delete(self) -> None:
        self.client.call("delete", f"{self.path}/{self.identifier}")
        self.documents.pop(self.identifier, None)


class _FsBatch:
    """A write batch or a transaction: writes are logged when committed."""

    def __init__(self, client: _FirestoreClient, kind: str) -> None:
        self.client = client
        self.kind = kind
        self.pending: list[tuple[_FsDocument, dict[str, Any], bool]] = []

    def set(self, reference: _FsDocument, data: Mapping[str, Any], merge: bool = False) -> None:
        self.pending.append((reference, dict(data), merge))

    def commit(self) -> None:
        writes = [
            f"{reference.path}/{reference.identifier}{' (merge)' if merge else ''}"
            for reference, _, merge in self.pending
        ]
        self.client.call(f"{self.kind}.commit", writes)
        for reference, data, merge in self.pending:
            reference.set(data, merge=merge)
        self.pending.clear()


# pyarrow: the arrays and Parquet file a BigQuery publication loads.


class _ArrowTable:
    def __init__(self, arrays: list[Any], names: list[str]) -> None:
        self.arrays = arrays
        self.names = names

    def __repr__(self) -> str:
        return f"Table(names={self.names!r})"


class _Arrow:
    """``pyarrow`` and ``pyarrow.parquet`` as the publication uses them, logged.

    The stand-in "Parquet" is JSON of the column names, types and values, which the BigQuery
    stand-in loads.
    """

    def __init__(self, log: _Log) -> None:
        self.log = log
        self.Table = SimpleNamespace(from_arrays=self.from_arrays)
        self.parquet = SimpleNamespace(write_table=self.write_table)

    def __getattr__(self, name: str) -> Callable[..., _Shown]:
        if name not in {"string", "int64", "float64", "bool_", "date32", "timestamp"}:
            raise AttributeError(name)

        def factory(*args: Any) -> _Shown:
            return _Shown(f"{name}({', '.join(repr(item) for item in args)})")

        return factory

    def array(self, values: list[Any], type: Any = None) -> Any:
        self.log.record("pyarrow.array", values, type=type)
        return SimpleNamespace(values=list(values), type=repr(type))

    def from_arrays(self, arrays: list[Any], names: list[str]) -> _ArrowTable:
        self.log.record("pyarrow.Table.from_arrays", len(arrays), names=names)
        return _ArrowTable(arrays, names)

    def write_table(self, table: _ArrowTable, where: Any, compression: str | None = None) -> None:
        self.log.record("pyarrow.parquet.write_table", table, compression=compression)
        payload = {
            "names": table.names,
            "types": [item.type for item in table.arrays],
            "columns": [item.values for item in table.arrays],
        }
        where.write(json.dumps(payload, sort_keys=True, default=str).encode("utf-8"))

    def import_module(self, name: str) -> Any:
        self.log.record("import_module", name)
        return {"pyarrow": self, "pyarrow.parquet": self.parquet}[name]


# One project behind every stand-in, and the commands run against it.


class _World:
    """One project: its credentials, REST APIs, BigQuery dataset and Firestore database.

    State persists between the commands of one case; each command opens its own clients.
    """

    def __init__(
        self,
        modules: Any,
        root: Path,
        *,
        credentials: str = "user",
        found: Exception | None = None,
        credential_options: Mapping[str, Any] | None = None,
        billing: str = "disabled",
        number: str = PROJECT_NUMBER,
        project_status: int = 200,
        database: Mapping[str, object] | None = None,
        monitoring: Mapping[str, list[dict[str, Any]]] | None = None,
        dataset_location: str = "US",
        answers: Mapping[str, _Answer] | None = None,
        failures: Mapping[str, list[Exception | None]] | None = None,
        files: Mapping[str, str] | None = None,
    ) -> None:
        self.modules = modules
        self.root = root.absolute()
        root.mkdir(parents=True)
        (root / ".env.example").write_text("", encoding="utf-8")
        for name, text in (files or {}).items():
            (root / name).write_bytes(text.encode("utf-8"))
        self.log = _Log()
        self.failures = _Failures(failures)
        self.found: Any = found or _credentials(
            self.log, credentials, **dict(credential_options or {})
        )
        self.rest = _Rest(
            self.log,
            billing=billing,
            number=number,
            project_status=project_status,
            database=database,
            monitoring=monitoring,
        )
        self.answers = {"SELECT 1 AS health_check": _Answer(), **dict(answers or {})}
        self.jobs: list[_Job] = []
        self.loads = 0
        self.tables: dict[str, _Table] = {}
        self.store: dict[str, dict[str, dict[str, Any]]] = {}
        self.dataset_location = dataset_location
        self.opened = 0
        self.bigquery_module = _BigQueryModule(self)
        self.firestore_module = _FirestoreModule(self)

    # The hooks a command is given.

    def load(self, *, scopes: list[str], quota_project_id: str) -> tuple[Any, None]:
        self.log.record("google.auth.default", scopes=scopes, quota_project_id=quota_project_id)
        if isinstance(self.found, Exception):
            raise self.found
        self.found.quota_project_id = quota_project_id
        return self.found, None

    def request(self) -> _Shown:
        self.log.record("Request")
        return _Shown("<Request>")

    def transport(self, adc: Any) -> _Rest:
        self.log.record("open transport", adc.describe())
        return self.rest

    def new_bigquery_client(self) -> _BigQueryClient:
        self.opened += 1
        return _BigQueryClient(self, f"bigquery-{self.opened}")

    def new_firestore_client(self) -> _FirestoreClient:
        self.opened += 1
        return _FirestoreClient(self, f"firestore-{self.opened}")

    def bigquery_client(self, settings: Any, adc: Any) -> _BigQueryClient:
        client = self.new_bigquery_client()
        self.log.record(
            "open BigQuery client",
            client.name,
            project=settings.project.project_id,
            dataset=settings.dataset,
            location=settings.location,
            mode=settings.mode,
            max_bytes_billed=settings.max_bytes_billed,
            credential=None if adc is None else adc.kind.value,
        )
        self.failures.check("bigquery.open")
        return client

    def firestore_client(self, settings: Any, adc: Any) -> _FirestoreClient:
        client = self.new_firestore_client()
        self.log.record(
            "open Firestore client",
            client.name,
            project=settings.project.project_id,
            database=settings.database,
            location=settings.location,
            credential=None if adc is None else adc.kind.value,
        )
        self.failures.check("firestore.open")
        return client

    def hooks(self) -> Any:
        return self.modules.runtime.Hooks(
            loader=self.load,
            request_factory=self.request,
            transport_factory=self.transport,
            bigquery_client=self.bigquery_client,
            firestore_client=self.firestore_client,
            bigquery_module=self.bigquery_module,
            firestore_module=self.firestore_module,
        )

    # google-auth and the client libraries for a command run with the default hooks.

    def libraries(self, *installed: str) -> dict[str, Any]:
        """The modules ``import_module`` finds: google-auth, bigquery and firestore by name."""
        world = self

        class AuthorizedSession:
            def __init__(self, credentials: Any) -> None:
                world.log.record("AuthorizedSession", type(credentials).__module__)

            def request(self, method: str, url: str, json: Any = None, timeout: Any = None) -> Any:
                world.log.record("AuthorizedSession.request", method, url, timeout=timeout)
                status, body = world.rest(method, url, json)
                return SimpleNamespace(status_code=status, json=lambda: body)

        found: dict[str, Any] = {}
        if "google-auth" in installed:
            found["google.auth"] = SimpleNamespace(default=self.load)
            found["google.auth.transport.requests"] = SimpleNamespace(
                Request=self.request, AuthorizedSession=AuthorizedSession
            )
        if "bigquery" in installed:
            found["google.cloud.bigquery"] = self.bigquery_module
        if "firestore" in installed:
            found["google.cloud.firestore"] = self.firestore_module
        return found

    def importer(self, found: Mapping[str, Any]) -> Callable[..., Any]:
        def import_module(name: str, *args: Any) -> Any:
            self.log.record("import_module", name)
            if name not in found:
                raise ModuleNotFoundError(f"No module named {name!r}")
            return found[name]

        return import_module

    # Rows the dataset holds and statements it answers.

    def aggregate(self, sql: str) -> _Answer | None:
        """The publication's verification aggregate, computed from the stored rows."""
        match = _AGGREGATE.match(sql)
        if match is None:
            return None
        table = self.tables.get(match["table"].rsplit(".", 1)[-1])
        if table is None:
            return _Answer(error=_error("NotFound", "Not found: Table", code=404))
        names = [item.name for item in table.schema]
        keys = [names.index(key.strip().strip("`")) for key in match["keys"].split(",")]
        nulls = [names.index(name) for name in re.findall(r"COUNTIF\(`([^`]+)` IS NULL\)", sql)]
        distinct = {tuple(row[index] for index in keys) for row in table.rows}
        counts = [sum(1 for row in table.rows if row[index] is None) for index in nulls]
        return _Answer(
            columns=tuple(f"f{index}_" for index in range(2 + len(nulls))),
            rows=((len(table.rows), len(distinct), *counts),),
            bytes_processed=8 * len(table.rows),
            bytes_billed=10_485_760,
        )

    # Running a command.

    def scrub(self, text: str) -> str:
        for root in {self.root, self.root.resolve()}:
            for form in (str(root), json.dumps(str(root))[1:-1]):
                text = text.replace(form, "<root>")
        return text

    def argument(self, item: str) -> str:
        """``item`` scrubbed, with a path under the root in POSIX form."""
        text = self.scrub(item)
        return text.replace("\\", "/") if text.startswith("<root>") else text

    def command(
        self,
        main: Any,
        argv: list[str],
        *,
        environ: Mapping[str, str] | None = None,
        default_hooks: tuple[str, ...] | None = None,
        resolver: Any = None,
    ) -> dict[str, Any]:
        """Run one command in the root: calls, exit, output and new or changed files.

        ``default_hooks`` runs it without hooks, with the named libraries importable.
        """
        modules = self.modules
        before = {path for path in self.root.rglob("*") if path.is_file()}
        texts = {path: path.read_bytes() for path in before}
        stdout, stderr = io.StringIO(), io.StringIO()
        start = len(self.log.log)
        timer = _Time()
        arrow = _Arrow(self.log)
        patches: list[tuple[Any, str, Any]] = [
            (modules.cli, "datetime", _Clock),
            (modules.auth, "datetime", _Clock),
            (modules.publication, "datetime", _Clock),
            (modules.documents, "datetime", _Clock),
            (modules.bigquery, "time", timer),
            (modules.firestore, "time", timer),
            (modules.capabilities, "time", timer),
            (modules.capabilities, "uuid", _Uuid(self.log)),
            (modules.publication, "import_module", arrow.import_module),
        ]
        options: dict[str, Any] = {"environ": ENVIRON if environ is None else environ}
        if default_hooks is None:
            options["hooks"] = self.hooks()
        else:
            importer = self.importer(self.libraries(*default_hooks))
            for module in (modules.auth, modules.bigquery, modules.firestore):
                patches.append((module, "import_module", importer))
        status: Any = 0
        previous = modules.support.install_source_resolver(resolver)
        try:
            with (
                _patched(*patches),
                chdir(self.root),
                redirect_stdout(stdout),
                redirect_stderr(stderr),
            ):
                try:
                    main(argv, **options)
                except SystemExit as error:
                    status = error.code
                except Exception as error:
                    status = f"raised {type(error).__name__}: {error}"
        finally:
            modules.support.install_source_resolver(previous)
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


# Providers, in the classes of ``model``: the documented profiles, and as a deployment has them.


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


def documented(model: Any) -> dict[str, Any]:
    return {"bigquery": bigquery_provider(model), "firestore": firestore_provider(model)}


# Sources the stand-in resolver returns, and the resolver.

SOURCE_ROWS: tuple[tuple[Any, ...], ...] = (
    ("AAA", 2020, 1.5),
    ("AAA", 2021, 2.5),
    ("BBB", 2020, None),
    ("BBB", 2021, 4.0),
    ("CCC", 2020, -0.5),
)
PINS = ["--dataset", "example-dataset.observations", "--catalog", CATALOG, "--parquet", PARQUET]


def _source(modules: Any, **changes: Any) -> Any:
    arguments: dict[str, Any] = {
        "dataset_id": "example-dataset.observations",
        "name": "observations",
        "columns": (("geo", "VARCHAR"), ("year", "INTEGER"), ("value", "DOUBLE")),
        "keys": ("geo", "year"),
        "catalog_sha256": CATALOG,
        "parquet_sha256": PARQUET,
        "rows": SOURCE_ROWS,
        **changes,
    }
    return modules.tables.SourceTable(**arguments)


class _Resolver:
    """A source resolver: logs its arguments, then returns ``result`` or raises it."""

    def __init__(self, world: _World, result: Any) -> None:
        self.world = world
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
        self.world.log.record(
            "resolver",
            dataset_id,
            catalog_sha256,
            parquet_sha256,
            backend=backend,
            cache_root=_Shown(_home(cache_root)),
            environ=None if environ is None else sorted(environ),
            root=None if root is None else _Shown(self.world.argument(str(root))),
        )
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


def _resolver(world: _World, modules: Any, size: int = 4096, **changes: Any) -> _Resolver:
    return _Resolver(world, (_source(modules, **changes), size))


# Stand-in answers: the read-only BigQuery probes, and Monitoring with billing.

PROBE_ANSWERS = {
    "SELECT @n + 1": _Answer(rows=((42,),)),
    "SELECT CONCAT(?, '-', ?)": _Answer(rows=(("a-b",),)),
    "SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS x": _Answer(
        columns=("x", "square"), rows=tuple((i, i * i) for i in range(1, 1001))
    ),
    "SELECT JSON_VALUE(JSON '{\"a\": {\"b\": 7}}', '$.a.b')": _Answer(rows=(("7",),)),
    "SELECT SEARCH('data platform lab', 'platform')": _Answer(rows=((True,),)),
    f"SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET}`.INFORMATION_SCHEMA.TABLES": _Answer(
        bytes_processed=10_485_760
    ),
}


def _series(database: str | None, *values: dict[str, Any]) -> dict[str, Any]:
    labels = {} if database is None else {"database_id": database}
    return {
        "resource": {"labels": labels},
        "points": [{"value": value} for value in values],
    }


MONITORING = {
    "firestore.googleapis.com/document/read_ops_count": [
        _series("(default)", {"int64Value": "120"}, {"int64Value": "30"}),
        _series("another-db", {"int64Value": "999"}),
    ],
    "firestore.googleapis.com/document/write_ops_count": [_series(None, {"int64Value": "12"})],
    "firestore.googleapis.com/document/delete_ops_count": [],
    "firestore.googleapis.com/storage/data_and_index_storage_bytes": [
        _series("(default)", {"doubleValue": 4096.0}, {"doubleValue": 2048.0})
    ],
}


def _stock(world: _World) -> None:
    """Documents a database holds before a Firestore read or quota case."""
    world.store["example_items"] = {
        f"item-{index}": {
            "n": index,
            "kind": "even" if index % 2 == 0 else "odd",
            "tags": ["a", "b"] if index < 2 else ["c"],
            "seen": date(2026, 12, index + 1).isoformat(),
        }
        for index in range(5)
    }
    world.store["dpl_publications"] = {
        "entry-1": {
            "_id": "example-dataset.items@" + PARQUET,
            "collection": "items__0123456789ab",
            "estimated_storage_bytes": 2048,
            "accepted_at": "2026-12-06T12:00:00+00:00",
        }
    }
    world.store["dpl_contracts"] = {
        "items__0123456789ab": {"collection": "items__0123456789ab", "schema_json": "{}"}
    }


# Scenarios: each returns its cases, a report per command (or per call).

CLI_SCENARIOS: dict[str, Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]] = {}


def scenario(
    function: Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]],
) -> Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]:
    CLI_SCENARIOS[function.__name__] = function
    return function


@scenario
def gcp_check(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.gcp_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "valid")
    cases["check"] = world.command(main, ["check"])
    world = _World(modules, root / "allowed")
    environ = {
        **ENVIRON,
        "GCP_ALLOW_BILLING": "TRUE",
        "GCP_AUTH_MODE": "workload-identity",
        "BIGQUERY_MODE": "standard",
        "BIGQUERY_MAX_BYTES_BILLED": "1073741824",
        "FIRESTORE_DATABASE": "example-db",
        "GCS_BUCKET": "example-bucket",
        "GCS_LOCATION": "US",
        "BIGLAKE_CATALOG": "example_catalog",
        "PUBSUB_TOPIC": "example-events",
    }
    cases["check with billing allowed and the inactive services named"] = world.command(
        main, ["check"], environ=environ
    )
    text = "".join(f"{name}={value}\n" for name, value in ENVIRON.items())
    world = _World(modules, root / "file", files={".env.gcp": text})
    environ = {"DPL_ENV_DIR": str(world.root), "BIGQUERY_LOCATION": "US"}
    cases["check with settings from the provider file"] = world.command(
        main, ["check"], environ=environ
    )
    leaked = (
        "GOOGLE_APPLICATION_CREDENTIALS=/home/example/sa-key.json\n"
        f"GCP_ACCESS_TOKEN={TOKEN}\nGCP_CLIENT_SECRET={SECRET}\nGCP_PRIVATE_KEY=-----BEGIN\n"
        "BIGQUERY_DATASET=example_dataset\n"
    )
    world = _World(modules, root / "leaked", files={".env.gcp": leaked})
    environ = {**ENVIRON, "DPL_ENV_DIR": str(world.root)}
    cases["check names credential-like settings in the provider file"] = world.command(
        main, ["check"], environ=environ
    )
    world = _World(modules, root / "missing")
    cases["check without settings"] = world.command(main, ["check"], environ={})
    world = _World(modules, root / "invalid")
    environ = {
        **ENVIRON,
        "GOOGLE_CLOUD_PROJECT": "Example_Project",
        "GOOGLE_CLOUD_PROJECT_NUMBER": "12",
        "GCP_AUTH_MODE": "key-file",
        "GCP_ALLOW_BILLING": "maybe",
    }
    cases["check with invalid project settings"] = world.command(main, ["check"], environ=environ)
    world = _World(modules, root / "invalid-services")
    environ = {
        **ENVIRON,
        "BIGQUERY_DATASET": "example-dataset",
        "BIGQUERY_MODE": "enterprise",
        "BIGQUERY_MAX_BYTES_BILLED": "1099511627777",
        "FIRESTORE_LOCATION": "Europe",
    }
    cases["check with invalid service settings"] = world.command(main, ["check"], environ=environ)
    world = _World(modules, root / "invalid-federation")
    environ = {**ENVIRON, "GCP_WORKLOAD_IDENTITY_PROVIDER": "example-pool"}
    cases["check with an invalid federation provider"] = world.command(
        main, ["check"], environ=environ
    )
    world = _World(modules, root / "no-directory")
    environ = {**ENVIRON, "DPL_ENV_DIR": str(world.root / "absent")}
    cases["check with DPL_ENV_DIR naming no directory"] = world.command(
        main, ["check"], environ=environ
    )
    return cases


@scenario
def gcp_auth(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.gcp_main
    cases: dict[str, Any] = {}
    federated = {**ENVIRON, "GCP_AUTH_MODE": "workload-identity"}
    allowed = {**ENVIRON, "GCP_ALLOW_BILLING": "true"}
    runs: list[tuple[str, dict[str, Any], dict[str, str] | None]] = [
        ("auth as a user", {}, None),
        ("auth with workload identity", {"credentials": "workload-identity"}, federated),
        ("auth with workload identity mode and a user credential", {}, federated),
        ("auth with a service account key", {"credentials": "key"}, None),
        ("auth with an unrecognised credential", {"credentials": "unknown"}, None),
        (
            "auth without Application Default Credentials",
            {
                "found": _error(
                    "DefaultCredentialsError",
                    "File /home/example/.config/gcloud/application_default_credentials.json",
                )
            },
            None,
        ),
        (
            "auth when the refresh fails",
            {"credential_options": {"failure": _error("RefreshError", "invalid_grant")}},
            None,
        ),
        ("auth when no token is issued", {"credential_options": {"issues": False}}, None),
        ("auth with another project number", {"number": "999999999999"}, None),
        ("auth when the project cannot be read", {"project_status": 403}, None),
        ("auth with billing enabled", {"billing": "enabled"}, None),
        ("auth with billing enabled and allowed", {"billing": "enabled"}, allowed),
        ("auth with the billing state unknown", {"billing": "unknown"}, None),
        ("auth with no billing flag", {"billing": "absent"}, None),
        ("auth without settings", {}, {}),
    ]
    for index, (name, options, environ) in enumerate(runs):
        world = _World(modules, root / str(index), **options)
        cases[name] = world.command(main, ["auth"], environ=environ)
    world = _World(modules, root / "defaults")
    cases["auth with the default hooks"] = world.command(
        main, ["auth"], default_hooks=("google-auth",)
    )
    world = _World(modules, root / "no-library")
    cases["auth with the default hooks and no google-auth"] = world.command(
        main, ["auth"], default_hooks=()
    )
    return cases


@scenario
def gcp_health(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.gcp_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "healthy")
    cases["health"] = world.command(main, ["health"])
    output = str(world.root / "reports" / "health.json")
    cases["health of BigQuery into a file"] = world.command(
        main, ["health", "--service", "bigquery", "--output", output]
    )
    cases["health of Firestore"] = world.command(main, ["health", "--service", "firestore"])
    world = _World(modules, root / "unknown", billing="unknown")
    cases["health of Firestore with the billing state unknown"] = world.command(
        main, ["health", "--service", "firestore"]
    )
    world = _World(modules, root / "enabled", billing="enabled")
    cases["health with billing enabled"] = world.command(main, ["health"])
    world = _World(modules, root / "key", credentials="key")
    cases["health with a service account key"] = world.command(main, ["health"])
    world = _World(modules, root / "dataset", dataset_location="EU")
    cases["health with the dataset elsewhere"] = world.command(main, ["health"])
    database = {**DATABASE, "locationId": "nam7"}
    world = _World(modules, root / "database", database=database)
    cases["health with the database elsewhere"] = world.command(main, ["health"])
    database = {**DATABASE, "type": "DATASTORE_MODE"}
    world = _World(modules, root / "datastore", database=database)
    cases["health of a database in Datastore mode"] = world.command(main, ["health"])
    database = {**DATABASE, "pointInTimeRecoveryEnablement": "POINT_IN_TIME_RECOVERY_ENABLED"}
    world = _World(modules, root / "pitr", database=database)
    cases["health with point-in-time recovery enabled"] = world.command(main, ["health"])
    forbidden = _error("Forbidden", "Access Denied", code=403, errors=[{"reason": "accessDenied"}])
    world = _World(modules, root / "refused", failures={"bigquery.query": [forbidden]})
    cases["health when BigQuery refuses"] = world.command(main, ["health"])
    exhausted = _error("ResourceExhausted", "Quota exceeded: free daily read quota", code=429)
    world = _World(modules, root / "exhausted", failures={"firestore.query": [exhausted]})
    cases["health when the Firestore quota is exhausted"] = world.command(main, ["health"])
    unavailable = _error("ServiceUnavailable", code=503)
    world = _World(modules, root / "close", failures={"bigquery.close": [unavailable]})
    cases["health when closing a client fails"] = world.command(main, ["health"])
    world = _World(modules, root / "open", failures={"firestore.open": [_error("TransportError")]})
    cases["health when a client cannot be opened"] = world.command(main, ["health"])
    world = _World(modules, root / "defaults")
    cases["health with the default hooks"] = world.command(
        main, ["health"], default_hooks=("google-auth", "bigquery", "firestore")
    )
    world = _World(modules, root / "no-bigquery")
    cases["health with the default hooks and no BigQuery library"] = world.command(
        main, ["health"], default_hooks=("google-auth", "firestore")
    )
    world = _World(modules, root / "no-firestore")
    cases["health of Firestore with the default hooks and no Firestore library"] = world.command(
        main, ["health", "--service", "firestore"], default_hooks=("google-auth",)
    )
    return cases


@scenario
def gcp_capabilities(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    model = modules.model
    register(documented(model))
    main = modules.cli.gcp_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "read-only", answers=PROBE_ANSWERS)
    cases["capabilities"] = world.command(main, ["capabilities"])
    output = str(world.root / "capabilities.json")
    cases["capabilities of BigQuery into a file"] = world.command(
        main, ["capabilities", "--service", "bigquery", "--output", output]
    )
    world = _World(modules, root / "writes")
    cases["capabilities of Firestore with write probes"] = world.command(
        main, ["capabilities", "--service", "firestore", "--write-probes"]
    )
    world = _World(modules, root / "failed")
    cases["capabilities of BigQuery with failing probes"] = world.command(
        main, ["capabilities", "--service", "bigquery"]
    )
    world = _World(modules, root / "unknown", billing="unknown")
    cases["capabilities with write probes and the billing state unknown"] = world.command(
        main, ["capabilities", "--service", "firestore", "--write-probes"]
    )
    cases["capabilities of Firestore, read-only, with the billing state unknown"] = world.command(
        main, ["capabilities", "--service", "firestore"]
    )
    unavailable = _error("ServiceUnavailable", code=503)
    world = _World(modules, root / "cleanup", failures={"firestore.delete": [None, unavailable]})
    cases["capabilities when a probe document cannot be deleted"] = world.command(
        main, ["capabilities", "--service", "firestore", "--write-probes"]
    )
    capability = model.Capability
    register(
        {
            "bigquery": deployed(
                model,
                bigquery_provider(model),
                (capability.RELATIONAL_SQL, capability.JSON_DOCUMENTS),
            ),
            "firestore": deployed(model, firestore_provider(model), (capability.DOCUMENT_STORE,)),
        }
    )
    world = _World(modules, root / "deployed", answers=PROBE_ANSWERS)
    cases["capabilities with a deployment's verified providers"] = world.command(
        main, ["capabilities"]
    )
    register({})
    world = _World(modules, root / "unregistered", answers=PROBE_ANSWERS)
    cases["capabilities with no provider registered"] = world.command(
        main, ["capabilities", "--service", "bigquery"]
    )
    return cases


@scenario
def gcp_quota(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.gcp_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "estimated")
    _stock(world)
    world.tables["observations__0123456789ab"] = _Table(
        "observations__0123456789ab", [_SchemaField("geo", "STRING", "REQUIRED")], [("AAA",)], 4096
    )
    world.jobs.append(_Job(world.log, _Answer(bytes_billed=10_485_760), _QueryConfig(), 1))
    cases["quota with Cloud Monitoring requiring billing"] = world.command(main, ["quota"])
    world = _World(modules, root / "monitored", monitoring=MONITORING)
    output = str(world.root / "quota" / "report.json")
    cases["quota from Cloud Monitoring into a file"] = world.command(
        main, ["quota", "--output", output]
    )
    forbidden = _error("Forbidden", code=403, errors=[{"reason": "accessDenied"}])
    world = _World(
        modules,
        root / "unlisted",
        failures={"bigquery.list_jobs": [forbidden], "bigquery.list_tables": [forbidden]},
    )
    cases["quota when BigQuery metadata cannot be listed"] = world.command(main, ["quota"])
    world = _World(modules, root / "unestimated", failures={"firestore.query": [None, forbidden]})
    cases["quota when the platform's Firestore storage cannot be estimated"] = world.command(
        main, ["quota"]
    )
    world = _World(modules, root / "enabled", billing="enabled")
    cases["quota with billing enabled"] = world.command(main, ["quota"])
    register({})
    world = _World(modules, root / "unregistered")
    cases["quota with no provider registered"] = world.command(main, ["quota"])
    return cases


@scenario
def gcp_arguments(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.gcp_main
    world = _World(modules, root)
    runs = {
        "no command": [],
        "help": ["--help"],
        "check help": ["check", "--help"],
        "auth help": ["auth", "--help"],
        "health help": ["health", "--help"],
        "capabilities help": ["capabilities", "--help"],
        "quota help": ["quota", "--help"],
        "an unknown command": ["status"],
        "an unknown service": ["health", "--service", "storage"],
        "an abbreviated option": ["--he"],
        "an abbreviated option of a command": ["health", "--serv", "bigquery"],
        "an unknown option": ["check", "--verbose"],
    }
    return {name: world.command(main, argv) for name, argv in runs.items()}


@scenario
def bigquery_reads(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.bigquery_main
    cases: dict[str, Any] = {}
    answers = {
        "SELECT 2": _Answer(bytes_processed=4096, referenced=("observations",)),
        "SELECT n FROM UNNEST([@a, @b]) AS n": _Answer(columns=("n",), rows=((1,), (2,))),
        "SELECT ?, ?, ?, ?": _Answer(
            columns=("a", "b", "c", "d"), rows=((1, 2.5, True, "x"),), bytes_billed=10_485_760
        ),
        "SELECT CURRENT_DATE(), NUMERIC '1.5', b''": _Answer(
            columns=("day", "amount", "raw", "nothing"),
            rows=((date(2026, 12, 7), Decimal("1.5"), b"\x00\xff", None),),
        ),
        "SELECT * FROM big": _Answer(bytes_processed=20_000_000),
        "SELECT 1; SELECT 2": _Answer(statement_type="SCRIPT"),
        "MERGE INTO t USING s ON FALSE": _Answer(statement_type="MERGE"),
        "SELECT broken": _Answer(
            error=_error(
                "BadRequest",
                "Query exceeded limit for bytes billed",
                code=400,
                errors=[{"reason": "bytesBilledLimitExceeded", "message": SECRET}],
            )
        ),
    }
    world = _World(modules, root / "reads", answers=answers)
    cases["inspect an empty dataset"] = world.command(main, ["inspect"])
    world.tables["observations__0123456789ab"] = _Table(
        "observations__0123456789ab",
        [
            _SchemaField("geo", "STRING", "REQUIRED"),
            _SchemaField("year", "INTEGER", "REQUIRED"),
            _SchemaField("value", "FLOAT", None),
        ],
        [("AAA", 2020, 1.5)],
        64,
        expires=CREATED + timedelta(days=60),
    )
    world.tables["notes"] = _Table("notes", [_SchemaField("text", "STRING")], [], 0)
    output = str(world.root / "inspect.json")
    cases["inspect with schemas into a file"] = world.command(
        main, ["inspect", "--schemas", "--output", output]
    )
    runs = {
        "query-plan": ["query-plan", "--sql", "SELECT 2"],
        "query-plan with positional parameters": [
            "query-plan",
            "--sql",
            "SELECT ?, ?, ?, ?",
            "--params",
            '[1, 2.5, true, "x"]',
        ],
        "query with named parameters and a row bound": [
            "query",
            "--sql",
            "SELECT n FROM UNNEST([@a, @b]) AS n",
            "--params",
            '{"a": 1, "b": 2}',
            "--max-rows",
            "1",
        ],
        "query with positional parameters": [
            "query",
            "--sql",
            "SELECT ?, ?, ?, ?",
            "--params",
            '[1, 2.5, true, "x"]',
        ],
        "query of values JSON cannot hold": [
            "query",
            "--sql",
            "SELECT CURRENT_DATE(), NUMERIC '1.5', b''",
        ],
        "query of DML in the Sandbox": ["query", "--sql", "DELETE FROM t WHERE true"],
        "query-plan of DML behind a comment": [
            "query-plan",
            "--sql",
            "-- a comment\nUPDATE t SET a = 1 WHERE true",
        ],
        "query of a statement BigQuery reports as MERGE": [
            "query",
            "--sql",
            "MERGE INTO t USING s ON FALSE",
        ],
        "query of a script": ["query", "--sql", "SELECT 1; SELECT 2"],
        "query above the byte ceiling": ["query", "--sql", "SELECT * FROM big"],
        "query that BigQuery fails": ["query", "--sql", "SELECT broken"],
        "query with a null parameter": ["query", "--sql", "SELECT ?", "--params", "[null]"],
        "query with a nested parameter": [
            "query",
            "--sql",
            "SELECT @a",
            "--params",
            '{"a": [1]}',
        ],
        "query with a scalar for parameters": ["query", "--sql", "SELECT 1", "--params", '"x"'],
        "query with parameters that are not JSON": [
            "query",
            "--sql",
            "SELECT 1",
            "--params",
            "nope",
        ],
        "query with no rows allowed": ["query", "--sql", "SELECT 1", "--max-rows", "0"],
        "query with too many rows allowed": ["query", "--sql", "SELECT 1", "--max-rows", "10001"],
        "query with the most rows allowed": ["query", "--sql", "SELECT 1", "--max-rows", "10000"],
    }
    for name, argv in runs.items():
        cases[name] = world.command(main, argv)
    output = str(world.root / "query.json")
    cases["query into a file"] = world.command(
        main, ["query", "--sql", "SELECT 2", "--output", output]
    )
    standard = {**ENVIRON, "BIGQUERY_MODE": "standard", "BIGQUERY_MAX_BYTES_BILLED": "1073741824"}
    world = _World(modules, root / "standard", answers=answers)
    cases["query in standard mode without billing allowed"] = world.command(
        main, ["query", "--sql", "SELECT * FROM big"], environ=standard
    )
    standard["GCP_ALLOW_BILLING"] = "true"
    cases["query of DML in standard mode"] = world.command(
        main, ["query", "--sql", "MERGE INTO t USING s ON FALSE"], environ=standard
    )
    cases["query in standard mode"] = world.command(
        main, ["query", "--sql", "SELECT * FROM big"], environ=standard
    )
    world = _World(modules, root / "enabled", billing="enabled")
    cases["inspect with billing enabled"] = world.command(main, ["inspect"])
    world = _World(modules, root / "unknown", billing="unknown")
    cases["query-plan with the billing state unknown"] = world.command(
        main, ["query-plan", "--sql", "SELECT 2"]
    )
    world = _World(modules, root / "elsewhere", dataset_location="EU")
    cases["inspect with the dataset elsewhere"] = world.command(main, ["inspect"])
    world = _World(modules, root / "missing")
    cases["inspect without settings"] = world.command(
        main, ["inspect"], environ={"GOOGLE_CLOUD_PROJECT": PROJECT_ID}
    )
    return cases


def _published(modules: Any, world: _World, main: Any) -> dict[str, Any]:
    """Plan, publish, verify, list, republish, expire and verify one BigQuery table."""
    cases: dict[str, Any] = {}
    resolver = _resolver(world, modules)
    cases["publish plan"] = world.command(main, ["publish", *PINS], resolver=resolver)
    receipt = str(world.root / "receipts" / "bigquery.json")
    cases["publish"] = world.command(
        main, ["publish", *PINS, "--apply", "--receipt", receipt], resolver=resolver
    )
    cases["verify"] = world.command(main, ["verify", *PINS], resolver=resolver)
    cases["publications"] = world.command(main, ["publications"])
    cases["publish again"] = world.command(main, ["publish", *PINS, "--apply"], resolver=resolver)
    world.tables.clear()  # Expired.
    cases["verify after expiry"] = world.command(main, ["verify", *PINS], resolver=resolver)
    cases["publish after expiry"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=resolver
    )
    output = str(world.root / "publications.json")
    cases["publications after expiry"] = world.command(main, ["publications", "--output", output])
    return cases


@scenario
def bigquery_publication(
    modules: Any, root: Path, register: Callable[[Any], None]
) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.bigquery_main
    world = _World(modules, root / "published")
    cases = _published(modules, world, main)
    world = _World(modules, root / "fresh")
    resolver = _resolver(world, modules)
    cases["verify without a publication"] = world.command(
        main, ["verify", *PINS], resolver=resolver
    )
    cases["publications without any"] = world.command(main, ["publications"])
    world = _World(modules, root / "receipt")
    receipt = str(world.root / "plan.json")
    cases["publish plan into a receipt"] = world.command(
        main,
        ["publish", *PINS, "--backend", "r2", "--cache-root", "cache", "--receipt", receipt],
        resolver=_resolver(world, modules),
    )
    world = _World(modules, root / "recovered")
    world.tables["observations__0123456789ab"] = _Table(
        "observations__0123456789ab",
        [
            _SchemaField("geo", "STRING", "REQUIRED"),
            _SchemaField("year", "INTEGER", "REQUIRED"),
            _SchemaField("value", "FLOAT", "NULLABLE"),
        ],
        list(SOURCE_ROWS),
        50,
        expires=CREATED + timedelta(days=60),
    )
    cases["publish of a table loaded by an earlier run"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    for billing in ("enabled", "unknown"):
        world = _World(modules, root / billing, billing=billing)
        cases[f"publish with billing {billing}"] = world.command(
            main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
        )
    world = _World(modules, root / "full")
    world.tables["older"] = _Table("older", [], [], int(0.96 * (10 << 30)))
    resolver = _resolver(world, modules)
    cases["publish near the lifetime storage allowance"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=resolver
    )
    cases["essential publish near the lifetime storage allowance"] = world.command(
        main, ["publish", *PINS, "--apply", "--essential"], resolver=resolver
    )
    world = _World(modules, root / "large")
    cases["publish of a large table"] = world.command(
        main,
        ["publish", *PINS, "--apply"],
        resolver=_resolver(world, modules, size=64 * 1024 * 1024 + 1),
    )
    cases["publish plan of a large table"] = world.command(
        main, ["publish", *PINS], resolver=_resolver(world, modules, size=64 * 1024 * 1024 + 1)
    )
    forbidden = _error("Forbidden", code=403, errors=[{"reason": "accessDenied"}])
    world = _World(modules, root / "unmeasured", failures={"bigquery.list_tables": [forbidden]})
    cases["publish when the stored bytes cannot be measured"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    invalid = _error(
        "BadRequest", "Error while reading data", code=400, errors=[{"reason": "invalid"}]
    )
    world = _World(modules, root / "load", failures={"bigquery.load_table_from_file": [invalid]})
    cases["publish when the load fails"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    world = _World(modules, root / "pins")
    cases["publish without a resolver"] = world.command(main, ["publish", *PINS])
    refused = modules.tables.PublicationError("Expected a complete SHA-256.")
    cases["publish with a refused pin"] = world.command(
        main, ["publish", *PINS], resolver=_Resolver(world, refused)
    )
    missing = modules.errors.ConfigurationError(
        "Missing settings for the research catalogue.", missing=("DPL_RESEARCH_BUCKET",)
    )
    cases["verify with a missing catalogue setting"] = world.command(
        main, ["verify", *PINS], resolver=_Resolver(world, missing)
    )
    cases["publish of a column BigQuery cannot hold"] = world.command(
        main,
        ["publish", *PINS],
        resolver=_resolver(
            world, modules, columns=(("geo", "VARCHAR"), ("year", "INTEGER"), ("value", "BLOB"))
        ),
    )
    cases["publish of duplicate keys"] = world.command(
        main,
        ["publish", *PINS],
        resolver=_resolver(world, modules, rows=(("AAA", 2020, 1.0), ("AAA", 2020, 2.0))),
    )
    register({})
    world = _World(modules, root / "unregistered")
    cases["publish with no provider registered"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    return cases


@scenario
def bigquery_arguments(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    main = modules.cli.bigquery_main
    world = _World(modules, root)
    runs = {
        "no command": [],
        "help": ["--help"],
        "inspect help": ["inspect", "--help"],
        "query-plan help": ["query-plan", "--help"],
        "query help": ["query", "--help"],
        "publish help": ["publish", "--help"],
        "verify help": ["verify", "--help"],
        "publications help": ["publications", "--help"],
        "query without SQL": ["query"],
        "publish without pins": ["publish", "--apply"],
        "publish with an unknown backend": ["publish", *PINS, "--backend", "s3"],
        "query with rows that are not a number": ["query", "--sql", "SELECT 1", "--max-rows", "x"],
    }
    return {name: world.command(main, argv) for name, argv in runs.items()}


@scenario
def firestore_reads(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.firestore_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "empty")
    cases["inspect an empty database"] = world.command(main, ["inspect"])
    world = _World(modules, root / "stocked")
    _stock(world)
    output = str(world.root / "inspect.json")
    cases["inspect with counts into a file"] = world.command(
        main, ["inspect", "--counts", "--output", output]
    )
    where = ["--where", "n", ">=", "1", "--order-by", "n"]
    page = ["query", "--collection", "example_items", *where, "--limit", "2"]
    runs = {
        "query a first page": page,
        "query the next page": [*page, "--after", "item-2"],
        "query the last page": [*page, "--after", "item-4"],
        "query in descending order": [
            "query",
            "--collection",
            "example_items",
            "--order-by",
            "n",
            "--descending",
            "--limit",
            "3",
        ],
        "query with several filters": [
            "query",
            "--collection",
            "example_items",
            "--where",
            "kind",
            "==",
            '"even"',
            "--where",
            "tags",
            "array-contains",
            '"a"',
            "--where",
            "n",
            "in",
            "[0, 1, 2]",
        ],
        "query with no match": [
            "query",
            "--collection",
            "example_items",
            "--where",
            "kind",
            "==",
            '"none"',
        ],
        "query an unknown operator": [
            "query",
            "--collection",
            "example_items",
            "--where",
            "n",
            "LIKE",
            "1",
        ],
        "query with a value that is not JSON": [
            "query",
            "--collection",
            "example_items",
            "--where",
            "kind",
            "==",
            "even",
        ],
        "query with no documents allowed": [
            "query",
            "--collection",
            "example_items",
            "--limit",
            "0",
        ],
        "query with too many documents allowed": [
            "query",
            "--collection",
            "example_items",
            "--limit",
            "1001",
        ],
        "query after a document that does not exist": [
            "query",
            "--collection",
            "example_items",
            "--after",
            "item-9",
        ],
    }
    for name, argv in runs.items():
        cases[name] = world.command(main, argv)
    output = str(world.root / "page.json")
    cases["query into a file"] = world.command(
        main, ["query", "--collection", "example_items", "--limit", "1", "--output", output]
    )
    denied = _error("PermissionDenied", code=403, reason="IAM_PERMISSION_DENIED")
    world = _World(modules, root / "denied", failures={"firestore.query": [denied]})
    cases["query when Firestore refuses"] = world.command(
        main, ["query", "--collection", "example_items"]
    )
    world = _World(modules, root / "enabled", billing="enabled")
    cases["inspect with billing enabled"] = world.command(main, ["inspect"])
    world = _World(modules, root / "unknown", billing="unknown")
    cases["inspect with the billing state unknown"] = world.command(main, ["inspect"])
    world = _World(modules, root / "elsewhere", database={**DATABASE, "locationId": "nam7"})
    cases["inspect with the database elsewhere"] = world.command(main, ["inspect"])
    return cases


@scenario
def firestore_publication(
    modules: Any, root: Path, register: Callable[[Any], None]
) -> dict[str, Any]:
    register(documented(modules.model))
    main = modules.cli.firestore_main
    cases: dict[str, Any] = {}
    world = _World(modules, root / "published")
    resolver = _resolver(world, modules)
    cases["publish plan"] = world.command(main, ["publish", *PINS], resolver=resolver)
    receipt = str(world.root / "receipts" / "firestore.json")
    cases["publish"] = world.command(
        main,
        ["publish", *PINS, "--apply", "--batch-size", "2", "--receipt", receipt],
        resolver=resolver,
    )
    output = str(world.root / "verify.json")
    cases["verify"] = world.command(main, ["verify", *PINS, "--output", output], resolver=resolver)
    cases["publish again"] = world.command(main, ["publish", *PINS, "--apply"], resolver=resolver)
    cases["inspect after publishing"] = world.command(main, ["inspect", "--counts"])
    entries = world.store["dpl_publications"]
    for entry in entries.values():
        entry["content_sha256"] = "0" * 64
    cases["verify with other content in the ledger"] = world.command(
        main, ["verify", *PINS], resolver=resolver
    )
    for entry in entries.values():
        entry["collection"] = "elsewhere"
    cases["publish with another collection in the ledger"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=resolver
    )
    world = _World(modules, root / "fresh")
    resolver = _resolver(world, modules)
    cases["verify without a publication"] = world.command(
        main, ["verify", *PINS], resolver=resolver
    )
    for size in ("0", "501"):
        cases[f"publish with a batch size of {size}"] = world.command(
            main, ["publish", *PINS, "--batch-size", size], resolver=resolver
        )
    for billing in ("enabled", "unknown"):
        world = _World(modules, root / billing, billing=billing)
        cases[f"publish with billing {billing}"] = world.command(
            main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
        )
    full = {
        **MONITORING,
        "firestore.googleapis.com/storage/data_and_index_storage_bytes": [
            _series("(default)", {"doubleValue": 0.97 * (1 << 30)})
        ],
    }
    world = _World(modules, root / "full", monitoring=full)
    resolver = _resolver(world, modules)
    cases["publish near the storage quota"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=resolver
    )
    cases["essential publish near the storage quota"] = world.command(
        main, ["publish", *PINS, "--apply", "--essential"], resolver=resolver
    )
    world = _World(modules, root / "monitored", monitoring=MONITORING)
    cases["publish of a large table, measured by Cloud Monitoring"] = world.command(
        main,
        ["publish", *PINS, "--apply"],
        resolver=_resolver(world, modules, size=64 * 1024 * 1024 + 1),
    )
    forbidden = _error("Forbidden", code=403, errors=[{"reason": "accessDenied"}])
    world = _World(modules, root / "unmeasured", failures={"firestore.query": [None, forbidden]})
    cases["publish when the storage cannot be measured"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    unavailable = _error("ServiceUnavailable", code=503)
    world = _World(
        modules, root / "partial", failures={"firestore.batch.commit": [None, unavailable]}
    )
    cases["publish when a batch fails"] = world.command(
        main, ["publish", *PINS, "--apply", "--batch-size", "2"], resolver=_resolver(world, modules)
    )
    world = _World(modules, root / "pins")
    cases["publish without a resolver"] = world.command(main, ["publish", *PINS, "--apply"])
    refused = modules.tables.PublicationError("Expected a complete SHA-256.")
    cases["verify with a refused pin"] = world.command(
        main, ["verify", *PINS], resolver=_Resolver(world, refused)
    )
    cases["publish of duplicate keys"] = world.command(
        main,
        ["publish", *PINS],
        resolver=_resolver(world, modules, rows=(("AAA", 2020, 1.0), ("AAA", 2020, 2.0))),
    )
    register({})
    world = _World(modules, root / "unregistered")
    cases["publish with no provider registered"] = world.command(
        main, ["publish", *PINS, "--apply"], resolver=_resolver(world, modules)
    )
    return cases


@scenario
def firestore_arguments(
    modules: Any, root: Path, register: Callable[[Any], None]
) -> dict[str, Any]:
    main = modules.cli.firestore_main
    world = _World(modules, root)
    runs = {
        "no command": [],
        "help": ["--help"],
        "inspect help": ["inspect", "--help"],
        "query help": ["query", "--help"],
        "publish help": ["publish", "--help"],
        "verify help": ["verify", "--help"],
        "query without a collection": ["query"],
        "query with an incomplete filter": ["query", "--collection", "c", "--where", "n", "=="],
        "publish with a batch size that is not a number": [
            "publish",
            *PINS,
            "--batch-size",
            "many",
        ],
    }
    return {name: world.command(main, argv) for name, argv in runs.items()}


@scenario
def quota_gate(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """The gate a publication passes, called directly, as the lab's tests call it."""
    model = modules.model
    register(documented(model))
    measurement, basis = model.Measurement, model.Basis
    unknown = [measurement("firestore", "storage", None, "bytes", "requires billing", "t")]
    full = [measurement("bigquery", "storage-lifetime", 0.96 * (10 << 30), "bytes", "m", "t")]
    fine = [measurement("bigquery", "storage-lifetime", 1.0, "bytes", "m", "t", basis.LOWER_BOUND)]
    half = [
        measurement("firestore", "storage", 0.5 * (1 << 30), "bytes", "m", "t", basis.ESTIMATED),
        measurement("firestore", "document-writes", None, "operations", "unknown", "t"),
    ]
    runs: list[tuple[str, Any, str, bool, bool, tuple[str, ...]]] = [
        ("unknown required figure", unknown, "firestore", False, False, ("storage",)),
        ("unknown figure not required", unknown, "firestore", False, False, ()),
        ("near the allowance", full, "bigquery", False, False, ("storage-lifetime",)),
        ("near the allowance, essential", full, "bigquery", True, False, ("storage-lifetime",)),
        ("near the allowance, large", full, "bigquery", True, True, ("storage-lifetime",)),
        ("small", fine, "bigquery", False, False, ("storage-lifetime",)),
        ("small, large", fine, "bigquery", False, True, ("storage-lifetime",)),
        ("small, essential and large", fine, "bigquery", True, True, ("storage-lifetime",)),
        ("half, an unknown daily figure", half, "firestore", False, False, ("storage",)),
        (
            "half, an unknown required daily figure",
            half,
            "firestore",
            False,
            False,
            ("storage", "document-writes"),
        ),
        ("another provider's figures", fine, "firestore", False, False, ("storage",)),
    ]
    cases: dict[str, Any] = {}
    for name, measured, provider, essential, large, required in runs:
        try:
            cases[name] = modules.cli.quota_gate(
                measured, provider, essential=essential, large=large, required=required
            )
        except Exception as error:
            cases[name] = f"raised {type(error).__name__}: {error}"
    register({})
    try:
        modules.cli.quota_gate(fine, "bigquery", essential=False, large=False, required=())
    except Exception as error:
        cases["no provider registered"] = f"raised {type(error).__name__}: {error}"
    return cases


@scenario
def runtime(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """``run`` and ``fail`` called directly: each failure's exit code and sanitised output."""
    cases: dict[str, Any] = {}
    errors = {
        "configuration": modules.errors.ConfigurationError(
            "Missing Google Cloud settings.", missing=("GOOGLE_CLOUD_PROJECT",)
        ),
        "Google Cloud": modules.auth.GcpError(
            "read table", "permission denied", status=403, reason="accessDenied"
        ),
        "policy": modules.auth.GcpPolicyError("Refused by policy."),
        "rejected": modules.support.Rejected("Quota gate refused the publication (stop)."),
        "publication": modules.tables.PublicationError("Expected a complete SHA-256."),
        "value": ValueError("--limit must be from 1 to 1000."),
        "another exception": KeyError("Unknown provider 'bigquery' in measurements."),
    }
    for name, error in errors.items():
        log: list[str] = []

        def body(failure: Exception = error) -> None:
            raise failure

        session = SimpleNamespace(close=lambda log=log: log.append("closed"))
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            try:
                modules.runtime.run(body, [session, session])
                status: Any = 0
            except SystemExit as exit_:
                status = exit_.code
            except Exception as other:
                status = f"raised {type(other).__name__}: {other}"
        cases[name] = {"exit": status, "stdout": _lines(stdout.getvalue()), "closed": log}
    stdout = io.StringIO()
    with redirect_stdout(stdout):
        modules.runtime.run(lambda: print("done"), [])
    cases["success"] = _lines(stdout.getvalue())
    stdout = io.StringIO()
    with redirect_stdout(stdout):
        try:
            modules.runtime.fail(3, {"error": "x", "when": date(2026, 12, 7), "a": [1]})
        except SystemExit as exit_:
            cases["fail"] = {"exit": exit_.code, "stdout": _lines(stdout.getvalue())}
    hooks = modules.runtime.Hooks()
    cases["default hooks"] = {
        "loader": hooks.loader,
        "request_factory": hooks.request_factory is modules.auth.default_request,
        "transport_factory": hooks.transport_factory is modules.auth.session_transport,
        "bigquery_client": hooks.bigquery_client is modules.bigquery.default_client,
        "firestore_client": hooks.firestore_client is modules.firestore.default_client,
        "bigquery_module": hooks.bigquery_module,
        "firestore_module": hooks.firestore_module,
        "fields": [item.name for item in dataclasses.fields(hooks)],
        "frozen": dataclasses.is_dataclass(hooks)
        and vars(type(hooks))["__dataclass_params__"].frozen,
    }
    world = _World(modules, root / "session")
    project = modules.settings.resolve_project(environ=ENVIRON)
    session = modules.runtime.Session(project, world.hooks())
    first = session.billing(write=False)
    second = session.billing(write=False)
    try:
        session.billing(write=True)
        written = "allowed"
    except Exception as error:
        written = f"raised {type(error).__name__}: {error}"
    settings = modules.settings.resolve_bigquery(environ=ENVIRON)
    session.bigquery(settings).health()
    session.close()
    session.close()
    cases["session"] = {
        "calls": world.log.log,
        "billing": [first[0].describe(), first[1], second[1], first[0] is second[0]],
        "write": written,
        "fields": [item.name for item in dataclasses.fields(session)],
    }
    world = _World(modules, root / "unknown", billing="unknown")
    session = modules.runtime.Session(project, world.hooks())
    try:
        session.billing(write=True)
    except Exception as error:
        cases["session with the billing state unknown"] = {
            "calls": world.log.log,
            "write": f"raised {type(error).__name__}: {error}",
            "read": session.billing(write=False)[1],
        }
    return cases


@scenario
def constants(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    cli = modules.cli
    return {
        "SERVICES": cli.SERVICES,
        "exit codes": [
            modules.support.EXIT_CONFIGURATION,
            modules.support.EXIT_DATABASE,
            modules.support.EXIT_REJECTED,
        ],
        "parameters": [
            cli._parameters(None),
            cli._parameters('[1, 2.5, true, "x"]'),
            cli._parameters('{"a": 1}'),
            cli._parameters("{}"),
            cli._parameters("[]"),
        ],
        "rows": [
            cli._jsonable_row(
                (1, 2.5, True, "x", None, date(2026, 12, 7), Decimal("1.5"), b"\x00")
            ),
        ],
        "filters": [
            cli._filters(None),
            cli._filters([["n", ">=", "1"], ["tags", "array-contains-any", '["a", "b"]']]),
        ],
        "now": str(cli._utc_now().tzinfo),
    }


# Frozen from the lab: CLI_SCENARIOS at SOURCE_COMMIT.
CLI_FROZEN: dict[str, dict[str, Any]] = {
    "gcp_check": {
        "check": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "bigquery": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "dataset": "example_dataset",',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "mode": "sandbox",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "BIGQUERY_DATASET": "process environment",',
                '      "BIGQUERY_LOCATION": "process environment",',
                '      "BIGQUERY_MAX_BYTES_BILLED": "process environment",',
                '      "BIGQUERY_MODE": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "credential_like_names_in_env_file": [],',
                '  "federation": {',
                (
                    '    "provider": '
                    '"projects/123456789012/locations/global/workloadIdentityPools/example-poo'
                    'l/providers/example-provider",'
                ),
                '    "service_account": "example-ci@example-project-1.iam.gserviceaccount.com"',
                "  },",
                '  "firestore": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "database": "(default)",',
                '    "location": "nam5",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "FIRESTORE_DATABASE": "process environment",',
                '      "FIRESTORE_LOCATION": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "inactive": {',
                '    "biglake": {',
                '      "catalog": null,',
                '      "status": "inactive"',
                "    },",
                '    "gcs": {',
                '      "bucket": null,',
                '      "location": null,',
                '      "status": "inactive"',
                "    },",
                '    "pubsub": {',
                '      "status": "inactive",',
                '      "topic": null',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "status": "valid"',
                "}",
            ],
        },
        "check with billing allowed and the inactive services named": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": true,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "workload-identity",',
                '  "bigquery": {',
                '    "allow_billing": true,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "workload-identity",',
                '    "dataset": "example_dataset",',
                '    "location": "US",',
                '    "max_bytes_billed": 1073741824,',
                '    "mode": "standard",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "BIGQUERY_DATASET": "process environment",',
                '      "BIGQUERY_LOCATION": "process environment",',
                '      "BIGQUERY_MAX_BYTES_BILLED": "process environment",',
                '      "BIGQUERY_MODE": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "credential_like_names_in_env_file": [],',
                '  "federation": {',
                (
                    '    "provider": '
                    '"projects/123456789012/locations/global/workloadIdentityPools/example-poo'
                    'l/providers/example-provider",'
                ),
                '    "service_account": "example-ci@example-project-1.iam.gserviceaccount.com"',
                "  },",
                '  "firestore": {',
                '    "allow_billing": true,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "workload-identity",',
                '    "database": "example-db",',
                '    "location": "nam5",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "FIRESTORE_DATABASE": "process environment",',
                '      "FIRESTORE_LOCATION": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "inactive": {',
                '    "biglake": {',
                '      "catalog": "example_catalog",',
                '      "status": "inactive"',
                "    },",
                '    "gcs": {',
                '      "bucket": "example-bucket",',
                '      "location": "US",',
                '      "status": "inactive"',
                "    },",
                '    "pubsub": {',
                '      "status": "inactive",',
                '      "topic": "example-events"',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "status": "valid"',
                "}",
            ],
        },
        "check with settings from the provider file": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "bigquery": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "dataset": "example_dataset",',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "mode": "sandbox",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "BIGQUERY_DATASET": ".env.gcp",',
                '      "BIGQUERY_LOCATION": "process environment",',
                '      "BIGQUERY_MAX_BYTES_BILLED": ".env.gcp",',
                '      "BIGQUERY_MODE": ".env.gcp",',
                '      "GCP_ALLOW_BILLING": ".env.gcp",',
                '      "GCP_AUTH_MODE": ".env.gcp",',
                '      "GOOGLE_CLOUD_PROJECT": ".env.gcp",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": ".env.gcp"',
                "    }",
                "  },",
                '  "credential_like_names_in_env_file": [],',
                '  "federation": {',
                (
                    '    "provider": '
                    '"projects/123456789012/locations/global/workloadIdentityPools/example-poo'
                    'l/providers/example-provider",'
                ),
                '    "service_account": "example-ci@example-project-1.iam.gserviceaccount.com"',
                "  },",
                '  "firestore": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "database": "(default)",',
                '    "location": "nam5",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "FIRESTORE_DATABASE": ".env.gcp",',
                '      "FIRESTORE_LOCATION": ".env.gcp",',
                '      "GCP_ALLOW_BILLING": ".env.gcp",',
                '      "GCP_AUTH_MODE": ".env.gcp",',
                '      "GOOGLE_CLOUD_PROJECT": ".env.gcp",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": ".env.gcp"',
                "    }",
                "  },",
                '  "inactive": {',
                '    "biglake": {',
                '      "catalog": null,',
                '      "status": "inactive"',
                "    },",
                '    "gcs": {',
                '      "bucket": null,',
                '      "location": null,',
                '      "status": "inactive"',
                "    },",
                '    "pubsub": {',
                '      "status": "inactive",',
                '      "topic": null',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "status": "valid"',
                "}",
            ],
        },
        "check names credential-like settings in the provider file": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "bigquery": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "dataset": "example_dataset",',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "mode": "sandbox",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "BIGQUERY_DATASET": "process environment",',
                '      "BIGQUERY_LOCATION": "process environment",',
                '      "BIGQUERY_MAX_BYTES_BILLED": "process environment",',
                '      "BIGQUERY_MODE": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "credential_like_names_in_env_file": [',
                '    "GCP_ACCESS_TOKEN",',
                '    "GCP_CLIENT_SECRET",',
                '    "GCP_PRIVATE_KEY",',
                '    "GOOGLE_APPLICATION_CREDENTIALS"',
                "  ],",
                '  "federation": {',
                (
                    '    "provider": '
                    '"projects/123456789012/locations/global/workloadIdentityPools/example-poo'
                    'l/providers/example-provider",'
                ),
                '    "service_account": "example-ci@example-project-1.iam.gserviceaccount.com"',
                "  },",
                '  "firestore": {',
                '    "allow_billing": false,',
                (
                    '    "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '    "auth_mode": "adc",',
                '    "database": "(default)",',
                '    "location": "nam5",',
                '    "project": "example-project-1",',
                '    "project_number": "123456789012",',
                '    "sources": {',
                '      "FIRESTORE_DATABASE": "process environment",',
                '      "FIRESTORE_LOCATION": "process environment",',
                '      "GCP_ALLOW_BILLING": "process environment",',
                '      "GCP_AUTH_MODE": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT": "process environment",',
                '      "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment"',
                "    }",
                "  },",
                '  "inactive": {',
                '    "biglake": {',
                '      "catalog": null,',
                '      "status": "inactive"',
                "    },",
                '    "gcs": {',
                '      "bucket": null,',
                '      "location": null,',
                '      "status": "inactive"',
                "    },",
                '    "pubsub": {',
                '      "status": "inactive",',
                '      "topic": null',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "status": "policy-violation"',
                "}",
            ],
        },
        "check without settings": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Google Cloud project settings are incomplete or invalid.", '
                    '"invalid": [], "missing": ["GOOGLE_CLOUD_PROJECT", '
                    '"GOOGLE_CLOUD_PROJECT_NUMBER"], "status": "failed"}'
                ),
            ],
        },
        "check with invalid project settings": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Google Cloud project settings are incomplete or invalid.", '
                    '"invalid": ["GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_PROJECT_NUMBER", '
                    '"GCP_AUTH_MODE", "GCP_ALLOW_BILLING"], "missing": [], "status": '
                    '"failed"}'
                ),
            ],
        },
        "check with invalid service settings": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "BigQuery settings are incomplete, invalid or '
                    'conflicting.", "invalid": ["BIGQUERY_DATASET", "BIGQUERY_MODE", '
                    '"BIGQUERY_MAX_BYTES_BILLED"], "missing": [], "status": "failed"}'
                ),
            ],
        },
        "check with an invalid federation provider": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Workload Identity Federation settings are incomplete or '
                    'conflicting.", "invalid": ["GCP_WORKLOAD_IDENTITY_PROVIDER"], '
                    '"missing": [], "status": "failed"}'
                ),
            ],
        },
        "check with DPL_ENV_DIR naming no directory": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": "raised ConfigurationError: DPL_ENV_DIR does not name a directory.",
            "stdout": [],
        },
    },
    "gcp_auth": {
        "auth as a user": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": []',
                "}",
            ],
        },
        "auth with workload identity": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                "credentials.with_quota_project(None)",
                (
                    "open transport({'credential_kind': 'workload-identity', 'principal': "
                    "'example-ci@example-project-1.iam.gserviceaccount.com', 'quota_project': "
                    "None})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "workload-identity",',
                '  "authentication": {',
                '    "credential_kind": "workload-identity",',
                '    "principal": "example-ci@example-project-1.iam.gserviceaccount.com",',
                '    "quota_project": null,',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": []',
                "}",
            ],
        },
        "auth with workload identity mode and a user credential": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "GCP_AUTH_MODE=workload-identity requires a federated '
                    'credential, not user.", "status": "failed"}'
                ),
            ],
        },
        "auth with a service account key": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "ADC resolved to a service account key file; long-lived keys '
                    "are not used. Unset GOOGLE_APPLICATION_CREDENTIALS and use gcloud "
                    'application-default login or Workload Identity Federation.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "auth with an unrecognised credential": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "ADC resolved to an unrecognised credential type.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "auth without Application Default Credentials": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "Application Default Credentials were not found (run: '
                    'gcloud auth application-default login)", "error": "load credentials '
                    "failed: Application Default Credentials were not found (run: gcloud auth "
                    'application-default login).", "http_status": null, "operation": '
                    '"load credentials", "reason": null, "status": "failed"}'
                ),
            ],
        },
        "auth when the refresh fails": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the credentials could not be refreshed (sign in '
                    'again)", "error": "refresh credentials failed: the credentials could '
                    'not be refreshed (sign in again).", "http_status": null, '
                    '"operation": "refresh credentials", "reason": null, "status": '
                    '"failed"}'
                ),
            ],
        },
        "auth when no token is issued": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "no access token was issued", "error": "refresh '
                    'credentials failed: no access token was issued.", "http_status": null, '
                    '"operation": "refresh credentials", "reason": null, "status": '
                    '"failed"}'
                ),
            ],
        },
        "auth with another project number": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "GOOGLE_CLOUD_PROJECT_NUMBER does not match the project\'s '
                    'actual number; refusing an ambiguous target.", "status": "failed"}'
                ),
            ],
        },
        "auth when the project cannot be read": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "permission denied", "error": "read project failed: '
                    'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", '
                    '"http_status": 403, "operation": "read project", "reason": '
                    '"IAM_PERMISSION_DENIED", "status": "failed"}'
                ),
            ],
        },
        "auth with billing enabled": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "auth with billing enabled and allowed": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": true,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "enabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": []',
                "}",
            ],
        },
        "auth with the billing state unknown": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "unknown",',
                '  "billing_error": {',
                '    "category": "permission denied",',
                (
                    '    "error": "read billing state failed: permission denied (HTTP 403, '
                    'reason IAM_PERMISSION_DENIED).",'
                ),
                '    "http_status": 403,',
                '    "operation": "read billing state",',
                '    "reason": "IAM_PERMISSION_DENIED"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": [',
                '    "billing state unknown: hosted writes are refused until it can be read"',
                "  ]",
                "}",
            ],
        },
        "auth with no billing flag": {
            "argv": [
                "auth",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": []',
                "}",
            ],
        },
        "auth without settings": {
            "argv": [
                "auth",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Google Cloud project settings are incomplete or invalid.", '
                    '"invalid": [], "missing": ["GOOGLE_CLOUD_PROJECT", '
                    '"GOOGLE_CLOUD_PROJECT_NUMBER"], "status": "failed"}'
                ),
            ],
        },
        "auth with the default hooks": {
            "argv": [
                "auth",
            ],
            "calls": [
                "import_module('google.auth')",
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                "import_module('google.auth.transport.requests')",
                "AuthorizedSession('google.oauth2.credentials')",
                "import_module('google.auth.transport.requests')",
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "authenticated",',
                '  "warnings": []',
                "}",
            ],
        },
        "auth with the default hooks and no google-auth": {
            "argv": [
                "auth",
            ],
            "calls": [
                "import_module('google.auth')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "google-auth is not installed (poetry install --extras '
                    'gcp)", "error": "load credentials failed: google-auth is not '
                    'installed (poetry install --extras gcp).", "http_status": null, '
                    '"operation": "load credentials", "reason": null, "status": '
                    '"failed"}'
                ),
            ],
        },
    },
    "gcp_health": {
        "health": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-2",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": []',
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "health of BigQuery into a file": {
            "argv": [
                "health",
                "--service",
                "bigquery",
                "--output",
                "<root>/reports/health.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-3', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-3.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=2)",
                "bigquery-3.get_dataset('example-project-1.example_dataset')",
                "bigquery-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-4",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "reports/health.json": [
                    "{",
                    '  "allow_billing": false,',
                    (
                        '  "allow_billing_note": "application policy, not a Google Cloud '
                        'spending limit",'
                    ),
                    '  "auth_mode": "adc",',
                    '  "authentication": {',
                    '    "credential_kind": "user",',
                    '    "principal": null,',
                    '    "quota_project": "example-project-1",',
                    '    "status": "authenticated",',
                    '    "token_valid_seconds": 3600',
                    "  },",
                    '  "bigquery": {',
                    '    "dataset": {',
                    '      "created": "2026-12-06T12:00:00+00:00",',
                    '      "dataset": "example_dataset",',
                    '      "default_table_expiration_days": 60.0,',
                    '      "location": "US"',
                    "    },",
                    '    "job": {',
                    '      "bytes_billed": 0,',
                    '      "bytes_processed": 0,',
                    '      "cache_hit": false,',
                    '      "duration_ms": 250.0,',
                    '      "error_reason": null,',
                    '      "job_id": "job-4",',
                    '      "location": "US",',
                    '      "slot_ms": 3,',
                    '      "state": "DONE",',
                    '      "statement_type": "SELECT"',
                    "    },",
                    '    "round_trip_ms": 1.5,',
                    '    "status": "healthy"',
                    "  },",
                    '  "billing": "disabled",',
                    '  "project": "example-project-1",',
                    '  "project_number": "123456789012",',
                    '  "project_number_matches": true,',
                    '  "project_state": "ACTIVE",',
                    '  "status": "healthy",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "health of Firestore": {
            "argv": [
                "health",
                "--service",
                "firestore",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-4', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-4.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "firestore-4.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": []',
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "health of Firestore with the billing state unknown": {
            "argv": [
                "health",
                "--service",
                "firestore",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "unknown",',
                '  "billing_error": {',
                '    "category": "permission denied",',
                (
                    '    "error": "read billing state failed: permission denied (HTTP 403, '
                    'reason IAM_PERMISSION_DENIED).",'
                ),
                '    "http_status": 403,',
                '    "operation": "read billing state",',
                '    "reason": "IAM_PERMISSION_DENIED"',
                "  },",
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": []',
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": [',
                '    "billing state unknown: hosted writes are refused until it can be read"',
                "  ]",
                "}",
            ],
        },
        "health with billing enabled": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "health with a service account key": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "ADC resolved to a service account key file; long-lived keys '
                    "are not used. Unset GOOGLE_APPLICATION_CREDENTIALS and use gcloud "
                    'application-default login or Workload Identity Federation.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "health with the dataset elsewhere": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The dataset\'s actual location differs from '
                    'BIGQUERY_LOCATION; refusing an ambiguous target.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "health with the database elsewhere": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The database\'s actual location differs from '
                    'FIRESTORE_LOCATION; refusing an ambiguous target.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "health of a database in Datastore mode": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 4,
            "stdout": [
                ('{"error": "The database is not in Firestore Native mode.", "status": "failed"}'),
            ],
        },
        "health with point-in-time recovery enabled": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-2",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_ENABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": [',
                '        "point-in-time recovery is enabled (a paid feature); disable it"',
                "      ]",
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "health when BigQuery refuses": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                "bigquery-1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "permission denied", "error": "dry run failed: '
                    'permission denied (HTTP 403, reason accessDenied).", "http_status": '
                    '403, "operation": "dry run", "reason": "accessDenied", '
                    '"status": "failed"}'
                ),
            ],
        },
        "health when the Firestore quota is exhausted": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the Firestore free daily quota is exhausted", '
                    '"error": "health read failed: the Firestore free daily quota is '
                    'exhausted (HTTP 429).", "http_status": 429, "operation": "health '
                    'read", "reason": null, "status": "failed"}'
                ),
            ],
        },
        "health when closing a client fails": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-2",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": []',
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "health when a client cannot be opened": {
            "argv": [
                "health",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "bigquery-1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the network request to Google failed", "error": '
                    '"connect to Firestore failed: the network request to Google failed.", '
                    '"http_status": null, "operation": "connect to Firestore", '
                    '"reason": null, "status": "failed"}'
                ),
            ],
        },
        "health with the default hooks": {
            "argv": [
                "health",
            ],
            "calls": [
                "import_module('google.auth')",
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                "import_module('google.auth.transport.requests')",
                "AuthorizedSession('google.oauth2.credentials')",
                "import_module('google.auth.transport.requests')",
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                "import_module('google.cloud.bigquery')",
                "import_module('google.cloud.bigquery')",
                (
                    "bigquery.Client(project='example-project-1', location='US', "
                    "credentials='google.oauth2.credentials')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "import_module('google.cloud.firestore')",
                (
                    "firestore.Client(project='example-project-1', database='(default)', "
                    "credentials='google.oauth2.credentials')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                (
                    "AuthorizedSession.request('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-2",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "firestore": {',
                '    "database": {',
                '      "database": "(default)",',
                '      "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '      "edition": "STANDARD",',
                '      "free_tier": true,',
                '      "location": "nam5",',
                '      "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '      "type": "FIRESTORE_NATIVE",',
                '      "warnings": []',
                "    },",
                '    "documents_read": 0,',
                ('    "read_cost_note": "a query that returns nothing is still billed one read",'),
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "health with the default hooks and no BigQuery library": {
            "argv": [
                "health",
            ],
            "calls": [
                "import_module('google.auth')",
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                "import_module('google.auth.transport.requests')",
                "AuthorizedSession('google.oauth2.credentials')",
                "import_module('google.auth.transport.requests')",
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                "import_module('google.cloud.bigquery')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "google-cloud-bigquery is not installed (poetry install '
                    '--extras bigquery)", "error": "connect failed: google-cloud-bigquery '
                    'is not installed (poetry install --extras bigquery).", "http_status": '
                    'null, "operation": "connect", "reason": null, "status": '
                    '"failed"}'
                ),
            ],
        },
        "health of Firestore with the default hooks and no Firestore library": {
            "argv": [
                "health",
                "--service",
                "firestore",
            ],
            "calls": [
                "import_module('google.auth')",
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                "import_module('google.auth.transport.requests')",
                "AuthorizedSession('google.oauth2.credentials')",
                "import_module('google.auth.transport.requests')",
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "AuthorizedSession.request('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', timeout=30.0)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                "import_module('google.cloud.firestore')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "google-cloud-firestore is not installed (poetry install '
                    '--extras firestore)", "error": "connect failed: '
                    "google-cloud-firestore is not installed (poetry install --extras "
                    'firestore).", "http_status": null, "operation": "connect", '
                    '"reason": null, "status": "failed"}'
                ),
            ],
        },
    },
    "gcp_capabilities": {
        "capabilities": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-10.result(timeout=120.0, max_results=None)",
                "job-10.to_arrow(create_bqstorage_client=False)",
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-12.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-14.result(timeout=120.0, max_results=3)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-2.count('dpl_probes', filters=[])",
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "bigquery": {',
                '      "columnar-analytics": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "document-store": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "iceberg-tables": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "transactions": {',
                '        "documented": "unsupported",',
                '        "probe": "refused"',
                "      }",
                "    },",
                '    "firestore": {',
                '      "change-streams": {',
                '        "documented": "documented",',
                '        "probe": "not probed"',
                "      },",
                '      "document-store": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "transactions": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [],',
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "bytes billed 0, job DONE",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "select",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "named and positional parameters bound by BigQuery",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "parameters",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "estimated 0 bytes, nothing billed",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dry-run",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                (
                    '      "detail": "refused locally: The dry run estimates 10485760 '
                    'bytes, above the ceiling of 1048576; refused before execution.",'
                ),
                '      "elapsed_ms": 0.0,',
                '      "probe": "byte-ceiling",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                '      "detail": "1000 rows as Arrow (2 columns)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "arrow-results",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "JSON type and JSON_VALUE path extraction",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "json",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "SEARCH function on text (no search index created)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "search-function",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "DELETE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "probe": "sandbox-dml-refused-locally",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "location US, default table expiration 60.0 days",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dataset-metadata",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "database-metadata",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "read 0 document(s) with limit 1",',
                '      "elapsed_ms": 4.5,',
                '      "probe": "bounded-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "count() aggregation returned 0",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "count-aggregation",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "write-read",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "nested-document",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "transaction",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "completed",',
                '  "warnings": []',
                "}",
            ],
        },
        "capabilities of BigQuery into a file": {
            "argv": [
                "capabilities",
                "--service",
                "bigquery",
                "--output",
                "<root>/capabilities.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-3', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-3.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-16.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-3.query('SELECT @n + 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT @n + 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-18.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-3.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-20.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-3.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-24.result(timeout=120.0, max_results=None)",
                "job-24.to_arrow(create_bqstorage_client=False)",
                (
                    'bigquery-3.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    'bigquery-3.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-26.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-3.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-28.result(timeout=120.0, max_results=3)",
                "bigquery-3.get_dataset('example-project-1.example_dataset')",
                "bigquery-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "bigquery": {',
                '      "columnar-analytics": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "document-store": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "iceberg-tables": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "transactions": {',
                '        "documented": "unsupported",',
                '        "probe": "refused"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [],',
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "bytes billed 0, job DONE",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "select",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "named and positional parameters bound by BigQuery",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "parameters",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "estimated 0 bytes, nothing billed",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dry-run",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                (
                    '      "detail": "refused locally: The dry run estimates 10485760 '
                    'bytes, above the ceiling of 1048576; refused before execution.",'
                ),
                '      "elapsed_ms": 0.0,',
                '      "probe": "byte-ceiling",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                '      "detail": "1000 rows as Arrow (2 columns)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "arrow-results",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "JSON type and JSON_VALUE path extraction",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "json",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "SEARCH function on text (no search index created)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "search-function",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "DELETE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "probe": "sandbox-dml-refused-locally",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "location US, default table expiration 60.0 days",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dataset-metadata",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "completed",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "capabilities.json": [
                    "{",
                    '  "allow_billing": false,',
                    (
                        '  "allow_billing_note": "application policy, not a Google Cloud '
                        'spending limit",'
                    ),
                    '  "auth_mode": "adc",',
                    '  "authentication": {',
                    '    "credential_kind": "user",',
                    '    "principal": null,',
                    '    "quota_project": "example-project-1",',
                    '    "status": "authenticated",',
                    '    "token_valid_seconds": 3600',
                    "  },",
                    '  "billing": "disabled",',
                    '  "capabilities": {',
                    '    "bigquery": {',
                    '      "columnar-analytics": {',
                    '        "documented": "documented",',
                    '        "probe": "verified"',
                    "      },",
                    '      "document-store": {',
                    '        "documented": "unsupported",',
                    '        "probe": "not probed"',
                    "      },",
                    '      "full-text-search": {',
                    '        "documented": "documented",',
                    '        "probe": "verified"',
                    "      },",
                    '      "iceberg-tables": {',
                    '        "documented": "unsupported",',
                    '        "probe": "not probed"',
                    "      },",
                    '      "json-documents": {',
                    '        "documented": "documented",',
                    '        "probe": "verified"',
                    "      },",
                    '      "relational-sql": {',
                    '        "documented": "documented",',
                    '        "probe": "verified"',
                    "      },",
                    '      "transactions": {',
                    '        "documented": "unsupported",',
                    '        "probe": "refused"',
                    "      }",
                    "    }",
                    "  },",
                    '  "failed_probes": [],',
                    '  "probes": [',
                    "    {",
                    '      "capability": "relational-sql",',
                    '      "detail": "bytes billed 0, job DONE",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "select",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "relational-sql",',
                    '      "detail": "named and positional parameters bound by BigQuery",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "parameters",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": null,',
                    '      "detail": "estimated 0 bytes, nothing billed",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "dry-run",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": null,',
                    (
                        '      "detail": "refused locally: The dry run estimates 10485760 '
                        'bytes, above the ceiling of 1048576; refused before execution.",'
                    ),
                    '      "elapsed_ms": 0.0,',
                    '      "probe": "byte-ceiling",',
                    '      "service": "bigquery",',
                    '      "status": "refused"',
                    "    },",
                    "    {",
                    '      "capability": "columnar-analytics",',
                    '      "detail": "1000 rows as Arrow (2 columns)",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "arrow-results",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "json-documents",',
                    '      "detail": "JSON type and JSON_VALUE path extraction",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "json",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "full-text-search",',
                    '      "detail": "SEARCH function on text (no search index created)",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "search-function",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "transactions",',
                    (
                        '      "detail": "DELETE statements are not available in the '
                        "BigQuery Sandbox; refused before execution (upgrading is not an "
                        'option here).",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "sandbox-dml-refused-locally",',
                    '      "service": "bigquery",',
                    '      "status": "refused"',
                    "    },",
                    "    {",
                    '      "capability": null,',
                    '      "detail": "location US, default table expiration 60.0 days",',
                    '      "elapsed_ms": 1.5,',
                    '      "probe": "dataset-metadata",',
                    '      "service": "bigquery",',
                    '      "status": "verified"',
                    "    }",
                    "  ],",
                    '  "project": "example-project-1",',
                    '  "project_number": "123456789012",',
                    '  "project_number_matches": true,',
                    '  "project_state": "ACTIVE",',
                    '  "status": "completed",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "capabilities of Firestore with write probes": {
            "argv": [
                "capabilities",
                "--service",
                "firestore",
                "--write-probes",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-1.count('dpl_probes', filters=[])",
                "uuid4()",
                (
                    "firestore-1.batch.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0', "
                    "'dpl_probes/0f1e2d3c4b5a/items/item-1', "
                    "'dpl_probes/0f1e2d3c4b5a/items/item-2'])"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                (
                    "firestore-1.query('dpl_probes/0f1e2d3c4b5a/items', "
                    "filters=[FieldFilter('n', '>=', 1)], order_by=('n', 'ASCENDING'), "
                    "limit=1, after=None)"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                (
                    "firestore-1.query('dpl_probes/0f1e2d3c4b5a/items', "
                    "filters=[FieldFilter('n', '>=', 1)], order_by=('n', 'ASCENDING'), "
                    "limit=1, after='item-1')"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.transaction.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0 (merge)'])",
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.transaction.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0 (merge)'])",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-2')",
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "firestore": {',
                '      "change-streams": {',
                '        "documented": "documented",',
                '        "probe": "not probed"',
                "      },",
                '      "document-store": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "transactions": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [],',
                '  "probes": [',
                "    {",
                '      "capability": null,',
                '      "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "database-metadata",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "read 0 document(s) with limit 1",',
                '      "elapsed_ms": 4.5,',
                '      "probe": "bounded-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "count() aggregation returned 0",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "count-aggregation",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "three documents written in one atomic batch and read back",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "write-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                ('      "detail": "filters, ordering, cursor pagination and nested maps/arrays",'),
                '      "elapsed_ms": 1.5,',
                '      "probe": "nested-document",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                '      "detail": "two read-modify-write transactions committed in order",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "transaction",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "completed",',
                '  "warnings": []',
                "}",
            ],
        },
        "capabilities of BigQuery with failing probes": {
            "argv": [
                "capabilities",
                "--service",
                "bigquery",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-9.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-11.result(timeout=120.0, max_results=None)",
                "job-11.to_arrow(create_bqstorage_client=False)",
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-13.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-15.result(timeout=120.0, max_results=3)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "bigquery": {',
                '      "columnar-analytics": {',
                '        "documented": "documented",',
                '        "probe": "failed"',
                "      },",
                '      "document-store": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "documented",',
                '        "probe": "failed"',
                "      },",
                '      "iceberg-tables": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "failed"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "documented",',
                '        "probe": "failed"',
                "      },",
                '      "transactions": {',
                '        "documented": "unsupported",',
                '        "probe": "refused"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [',
                '    "parameters",',
                '    "byte-ceiling",',
                '    "arrow-results",',
                '    "json",',
                '    "search-function"',
                "  ],",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "bytes billed 0, job DONE",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "select",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "parameter binding returned wrong values",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "parameters",',
                '      "service": "bigquery",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "estimated 0 bytes, nothing billed",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dry-run",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "a query above the byte ceiling was not refused",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "byte-ceiling",',
                '      "service": "bigquery",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                '      "detail": "the Arrow result has the wrong row count",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "arrow-results",',
                '      "service": "bigquery",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "JSON_VALUE returned an unexpected value",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "json",',
                '      "service": "bigquery",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "SEARCH did not find the token",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "search-function",',
                '      "service": "bigquery",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "DELETE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "probe": "sandbox-dml-refused-locally",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "location US, default table expiration 60.0 days",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dataset-metadata",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "failed",',
                '  "warnings": []',
                "}",
            ],
        },
        "capabilities with write probes and the billing state unknown": {
            "argv": [
                "capabilities",
                "--service",
                "firestore",
                "--write-probes",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The project\'s billing state could not be established; '
                    'hosted writes fail closed until it can be read.", "status": "failed"}'
                ),
            ],
        },
        "capabilities of Firestore, read-only, with the billing state unknown": {
            "argv": [
                "capabilities",
                "--service",
                "firestore",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-1.count('dpl_probes', filters=[])",
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "unknown",',
                '  "billing_error": {',
                '    "category": "permission denied",',
                (
                    '    "error": "read billing state failed: permission denied (HTTP 403, '
                    'reason IAM_PERMISSION_DENIED).",'
                ),
                '    "http_status": 403,',
                '    "operation": "read billing state",',
                '    "reason": "IAM_PERMISSION_DENIED"',
                "  },",
                '  "capabilities": {',
                '    "firestore": {',
                '      "change-streams": {',
                '        "documented": "documented",',
                '        "probe": "not probed"',
                "      },",
                '      "document-store": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "transactions": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [],',
                '  "probes": [',
                "    {",
                '      "capability": null,',
                '      "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "database-metadata",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "read 0 document(s) with limit 1",',
                '      "elapsed_ms": 4.5,',
                '      "probe": "bounded-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "count() aggregation returned 0",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "count-aggregation",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "write-read",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "nested-document",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "transaction",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "completed",',
                '  "warnings": [',
                '    "billing state unknown: hosted writes are refused until it can be read"',
                "  ]",
                "}",
            ],
        },
        "capabilities when a probe document cannot be deleted": {
            "argv": [
                "capabilities",
                "--service",
                "firestore",
                "--write-probes",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-1.count('dpl_probes', filters=[])",
                "uuid4()",
                (
                    "firestore-1.batch.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0', "
                    "'dpl_probes/0f1e2d3c4b5a/items/item-1', "
                    "'dpl_probes/0f1e2d3c4b5a/items/item-2'])"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                (
                    "firestore-1.query('dpl_probes/0f1e2d3c4b5a/items', "
                    "filters=[FieldFilter('n', '>=', 1)], order_by=('n', 'ASCENDING'), "
                    "limit=1, after=None)"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                (
                    "firestore-1.query('dpl_probes/0f1e2d3c4b5a/items', "
                    "filters=[FieldFilter('n', '>=', 1)], order_by=('n', 'ASCENDING'), "
                    "limit=1, after='item-1')"
                ),
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.transaction.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0 (merge)'])",
                "firestore-1.get('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.transaction.commit(['dpl_probes/0f1e2d3c4b5a/items/item-0 (merge)'])",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-0')",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-1')",
                "firestore-1.delete('dpl_probes/0f1e2d3c4b5a/items/item-2')",
                "firestore-1.close()",
            ],
            "exit": 4,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "firestore": {',
                '      "change-streams": {',
                '        "documented": "documented",',
                '        "probe": "not probed"',
                "      },",
                '      "document-store": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "transactions": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [',
                '    "cleanup"',
                "  ],",
                '  "probes": [',
                "    {",
                '      "capability": null,',
                '      "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "database-metadata",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "read 0 document(s) with limit 1",',
                '      "elapsed_ms": 4.5,',
                '      "probe": "bounded-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "count() aggregation returned 0",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "count-aggregation",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "three documents written in one atomic batch and read back",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "write-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                ('      "detail": "filters, ordering, cursor pagination and nested maps/arrays",'),
                '      "elapsed_ms": 1.5,',
                '      "probe": "nested-document",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                '      "detail": "two read-modify-write transactions committed in order",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "transaction",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                (
                    '      "detail": "delete document failed: the service is unavailable '
                    '(HTTP 503).",'
                ),
                '      "elapsed_ms": 0.0,',
                '      "probe": "cleanup",',
                '      "service": "firestore",',
                '      "status": "failed"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "failed",',
                '  "warnings": []',
                "}",
            ],
        },
        "capabilities with a deployment's verified providers": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-10.result(timeout=120.0, max_results=None)",
                "job-10.to_arrow(create_bqstorage_client=False)",
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-12.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-14.result(timeout=120.0, max_results=3)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-2.count('dpl_probes', filters=[])",
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "capabilities": {',
                '    "bigquery": {',
                '      "columnar-analytics": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "document-store": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "documented",',
                '        "probe": "verified"',
                "      },",
                '      "iceberg-tables": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "verified",',
                '        "probe": "verified"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "verified",',
                '        "probe": "verified"',
                "      },",
                '      "transactions": {',
                '        "documented": "unsupported",',
                '        "probe": "refused"',
                "      }",
                "    },",
                '    "firestore": {',
                '      "change-streams": {',
                '        "documented": "documented",',
                '        "probe": "not probed"',
                "      },",
                '      "document-store": {',
                '        "documented": "verified",',
                '        "probe": "verified"',
                "      },",
                '      "full-text-search": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "json-documents": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      },",
                '      "relational-sql": {',
                '        "documented": "unsupported",',
                '        "probe": "not probed"',
                "      },",
                '      "transactions": {',
                '        "documented": "documented",',
                '        "probe": "skipped"',
                "      }",
                "    }",
                "  },",
                '  "failed_probes": [],',
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "bytes billed 0, job DONE",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "select",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "named and positional parameters bound by BigQuery",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "parameters",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "estimated 0 bytes, nothing billed",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dry-run",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                (
                    '      "detail": "refused locally: The dry run estimates 10485760 '
                    'bytes, above the ceiling of 1048576; refused before execution.",'
                ),
                '      "elapsed_ms": 0.0,',
                '      "probe": "byte-ceiling",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                '      "detail": "1000 rows as Arrow (2 columns)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "arrow-results",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "JSON type and JSON_VALUE path extraction",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "json",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "full-text-search",',
                '      "detail": "SEARCH function on text (no search index created)",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "search-function",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "DELETE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "probe": "sandbox-dml-refused-locally",',
                '      "service": "bigquery",',
                '      "status": "refused"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "location US, default table expiration 60.0 days",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "dataset-metadata",',
                '      "service": "bigquery",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "FIRESTORE_NATIVE in nam5, edition STANDARD",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "database-metadata",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "read 0 document(s) with limit 1",',
                '      "elapsed_ms": 4.5,',
                '      "probe": "bounded-read",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": null,',
                '      "detail": "count() aggregation returned 0",',
                '      "elapsed_ms": 1.5,',
                '      "probe": "count-aggregation",',
                '      "service": "firestore",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "document-store",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "write-read",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "nested-document",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                '      "detail": "needs --write-probes",',
                '      "elapsed_ms": 0.0,',
                '      "probe": "transaction",',
                '      "service": "firestore",',
                '      "status": "skipped"',
                "    }",
                "  ],",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "completed",',
                '  "warnings": []',
                "}",
            ],
        },
        "capabilities with no provider registered": {
            "argv": [
                "capabilities",
                "--service",
                "bigquery",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT @n + 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('n', 'INT64', 41)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT CONCAT(?, '-', ?)\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'STRING', 'a'), "
                    "ScalarQueryParameter(None, 'STRING', 'b')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query('SELECT x FROM UNNEST([1, 2, 3]) AS x', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT COUNT(*) FROM "
                    "`example-project-1.example_dataset`.INFORMATION_SCHEMA.TABLES', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1048576, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, "
                    "1000)) AS x', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-10.result(timeout=120.0, max_results=None)",
                "job-10.to_arrow(create_bqstorage_client=False)",
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    'bigquery-1.query(\'SELECT JSON_VALUE(JSON \\\'{"a": {"b": 7}}\\\', '
                    "\\'$.a.b\\')', QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-12.result(timeout=120.0, max_results=3)",
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query(\"SELECT SEARCH('data platform lab', 'platform')\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'probe'}), location='US')"
                ),
                "job-14.result(timeout=120.0, max_results=3)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'bigquery'; known: .\"",
            "stdout": [],
        },
    },
    "gcp_quota": {
        "quota with Cloud Monitoring requiring billing": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-2.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-2.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "num_bytes of 1 current table(s); expired or deleted '
                    'tables still count against the lifetime allowance",'
                ),
                '      "metric": "storage-lifetime",',
                '      "period": "lifetime",',
                '      "provider": "bigquery",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 4096.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 1099511627776,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "bytes billed by 1 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '      "metric": "query-bytes",',
                '      "period": "month",',
                '      "provider": "bigquery",',
                '      "ratio": 1e-05,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 10485760.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 1073741824,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "estimate of platform-written data: 1 publication(s) '
                    "with a recorded estimate, plus ledgers and contracts (Cloud Monitoring "
                    'requires billing)",'
                ),
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "firestore",',
                '      "ratio": 5e-06,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": 5248.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-reads",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-writes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-deletes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "not read",',
                '      "metric": "outbound-transfer",',
                '      "period": "month",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    }",
                "  ],",
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "observations": {',
                '    "bigquery": {',
                '      "tables": 1',
                "    },",
                '    "firestore": {',
                '      "daily_reset": "2026-12-07T08:00:00Z"',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "measured",',
                '  "unknown_is_never_zero": true,',
                '  "warnings": []',
                "}",
            ],
        },
        "quota from Cloud Monitoring into a file": {
            "argv": [
                "quota",
                "--output",
                "<root>/quota/report.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                "bigquery-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "num_bytes of 0 current table(s); expired or deleted '
                    'tables still count against the lifetime allowance",'
                ),
                '      "metric": "storage-lifetime",',
                '      "period": "lifetime",',
                '      "provider": "bigquery",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 0.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 1099511627776,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "bytes billed by 0 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '      "metric": "query-bytes",',
                '      "period": "month",',
                '      "provider": "bigquery",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 0.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 1073741824,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                ('      "method": "Cloud Monitoring data_and_index_storage_bytes, latest sample",'),
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "firestore",',
                '      "ratio": 4e-06,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": 4096.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 50000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "Cloud Monitoring read_ops_count since '
                    '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                ),
                '      "metric": "document-reads",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": 0.003,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": 150.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "Cloud Monitoring write_ops_count since '
                    '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                ),
                '      "metric": "document-writes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": 0.0006,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": 12.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "Cloud Monitoring delete_ops_count since '
                    '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                ),
                '      "metric": "document-deletes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": 0.0,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": 0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "not read",',
                '      "metric": "outbound-transfer",',
                '      "period": "month",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    }",
                "  ],",
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "observations": {',
                '    "bigquery": {',
                '      "tables": 0',
                "    },",
                '    "firestore": {',
                '      "daily_reset": "2026-12-07T08:00:00Z"',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "measured",',
                '  "unknown_is_never_zero": true,',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "quota/report.json": [
                    "{",
                    '  "allow_billing": false,',
                    (
                        '  "allow_billing_note": "application policy, not a Google Cloud '
                        'spending limit",'
                    ),
                    '  "assessments": [',
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 10737418240,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "num_bytes of 0 current table(s); expired or '
                        'deleted tables still count against the lifetime allowance",'
                    ),
                    '      "metric": "storage-lifetime",',
                    '      "period": "lifetime",',
                    '      "provider": "bigquery",',
                    '      "ratio": 0.0,',
                    '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                    '      "unit": "bytes",',
                    '      "used": 0.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 1099511627776,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "bytes billed by 0 job(s) of this principal since '
                        '2026-12-01T00:00:00Z",'
                    ),
                    '      "metric": "query-bytes",',
                    '      "period": "month",',
                    '      "provider": "bigquery",',
                    '      "ratio": 0.0,',
                    '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                    '      "unit": "bytes",',
                    '      "used": 0.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 1073741824,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "Cloud Monitoring data_and_index_storage_bytes, '
                        'latest sample",'
                    ),
                    '      "metric": "storage",',
                    '      "period": "instant",',
                    '      "provider": "firestore",',
                    '      "ratio": 4e-06,',
                    '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '      "unit": "bytes",',
                    '      "used": 4096.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 50000,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "Cloud Monitoring read_ops_count since '
                        '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                    ),
                    '      "metric": "document-reads",',
                    '      "period": "day-pacific",',
                    '      "provider": "firestore",',
                    '      "ratio": 0.003,',
                    '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '      "unit": "operations",',
                    '      "used": 150.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 20000,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "Cloud Monitoring write_ops_count since '
                        '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                    ),
                    '      "metric": "document-writes",',
                    '      "period": "day-pacific",',
                    '      "provider": "firestore",',
                    '      "ratio": 0.0006,',
                    '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '      "unit": "operations",',
                    '      "used": 12.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 20000,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '      "method": "Cloud Monitoring delete_ops_count since '
                        '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                    ),
                    '      "metric": "document-deletes",',
                    '      "period": "day-pacific",',
                    '      "provider": "firestore",',
                    '      "ratio": 0.0,',
                    '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '      "unit": "operations",',
                    '      "used": 0',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 10737418240,',
                    '      "measured_at": "2026-12-07T12:00:00Z",',
                    '      "method": "not read",',
                    '      "metric": "outbound-transfer",',
                    '      "period": "month",',
                    '      "provider": "firestore",',
                    '      "ratio": null,',
                    '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '      "unit": "bytes",',
                    '      "used": null',
                    "    }",
                    "  ],",
                    '  "auth_mode": "adc",',
                    '  "authentication": {',
                    '    "credential_kind": "user",',
                    '    "principal": null,',
                    '    "quota_project": "example-project-1",',
                    '    "status": "authenticated",',
                    '    "token_valid_seconds": 3600',
                    "  },",
                    '  "billing": "disabled",',
                    '  "observations": {',
                    '    "bigquery": {',
                    '      "tables": 0',
                    "    },",
                    '    "firestore": {',
                    '      "daily_reset": "2026-12-07T08:00:00Z"',
                    "    }",
                    "  },",
                    '  "project": "example-project-1",',
                    '  "project_number": "123456789012",',
                    '  "project_number_matches": true,',
                    '  "project_state": "ACTIVE",',
                    '  "status": "measured",',
                    '  "unknown_is_never_zero": true,',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "quota when BigQuery metadata cannot be listed": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-2.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-2.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "assessments": [',
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "permission denied",',
                '      "metric": "storage-lifetime",',
                '      "period": "lifetime",',
                '      "provider": "bigquery",',
                '      "ratio": null,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 1099511627776,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "permission denied",',
                '      "metric": "query-bytes",',
                '      "period": "month",',
                '      "provider": "bigquery",',
                '      "ratio": null,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 1073741824,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "estimate of platform-written data: 0 publication(s) '
                    "with a recorded estimate, plus ledgers and contracts (Cloud Monitoring "
                    'requires billing)",'
                ),
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "firestore",',
                '      "ratio": 0.0,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": 0.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-reads",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-writes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-deletes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "not read",',
                '      "metric": "outbound-transfer",',
                '      "period": "month",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    }",
                "  ],",
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "observations": {',
                '    "bigquery": {},',
                '    "firestore": {',
                '      "daily_reset": "2026-12-07T08:00:00Z"',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "measured",',
                '  "unknown_is_never_zero": true,',
                '  "warnings": []',
                "}",
            ],
        },
        "quota when the platform's Firestore storage cannot be estimated": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-2.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "num_bytes of 0 current table(s); expired or deleted '
                    'tables still count against the lifetime allowance",'
                ),
                '      "metric": "storage-lifetime",',
                '      "period": "lifetime",',
                '      "provider": "bigquery",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 0.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 1099511627776,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "bytes billed by 0 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '      "metric": "query-bytes",',
                '      "period": "month",',
                '      "provider": "bigquery",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '      "unit": "bytes",',
                '      "used": 0.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 1073741824,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    "(blocked by policy); read documents failed: permission denied (HTTP 403, "
                    'reason accessDenied).",'
                ),
                '      "metric": "storage",',
                '      "period": "instant",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-reads",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-writes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 20000,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '      "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '      "metric": "document-deletes",',
                '      "period": "day-pacific",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10737418240,',
                '      "measured_at": "2026-12-07T12:00:00Z",',
                '      "method": "not read",',
                '      "metric": "outbound-transfer",',
                '      "period": "month",',
                '      "provider": "firestore",',
                '      "ratio": null,',
                '      "source": "https://firebase.google.com/docs/firestore/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    }",
                "  ],",
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "billing": "disabled",',
                '  "observations": {',
                '    "bigquery": {',
                '      "tables": 0',
                "    },",
                '    "firestore": {',
                '      "daily_reset": "2026-12-07T08:00:00Z"',
                "    }",
                "  },",
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "measured",',
                '  "unknown_is_never_zero": true,',
                '  "warnings": []',
                "}",
            ],
        },
        "quota with billing enabled": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "quota with no provider registered": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-2.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-2.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'bigquery' in measurements.\"",
            "stdout": [],
        },
    },
    "gcp_arguments": {
        "no command": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ...",
                "data-platform-lab gcp: error: the following arguments are required: command",
            ],
        },
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ...",
                "",
                "positional arguments:",
                "  {check,auth,health,capabilities,quota}",
                "    check               Validate settings; no credentials, no network.",
                "    auth                Load ADC, refresh it, and read project and billing.",
                "    health              Read-only health of BigQuery and Firestore.",
                "    capabilities        Documented versus verified capabilities.",
                "    quota               Free-tier consumption with its basis.",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "check help": {
            "argv": [
                "check",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab gcp check [-h]",
                "",
                "options:",
                "  -h, --help  show this help message and exit",
            ],
        },
        "auth help": {
            "argv": [
                "auth",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab gcp auth [-h]",
                "",
                "options:",
                "  -h, --help  show this help message and exit",
            ],
        },
        "health help": {
            "argv": [
                "health",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab gcp health [-h] [--service "
                    "{bigquery,firestore,all}] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --service {bigquery,firestore,all}",
                "  --output OUTPUT",
            ],
        },
        "capabilities help": {
            "argv": [
                "capabilities",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab gcp capabilities [-h] [--service "
                    "{bigquery,firestore,all}] [--write-probes] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --service {bigquery,firestore,all}",
                (
                    "  --write-probes        Also write, page, transact and delete three "
                    "Firestore probe documents."
                ),
                "  --output OUTPUT",
            ],
        },
        "quota help": {
            "argv": [
                "quota",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab gcp quota [-h] [--output OUTPUT]",
                "",
                "options:",
                "  -h, --help       show this help message and exit",
                "  --output OUTPUT",
            ],
        },
        "an unknown command": {
            "argv": [
                "status",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ...",
                (
                    "data-platform-lab gcp: error: argument command: invalid choice: 'status' "
                    "(choose from check, auth, health, capabilities, quota)"
                ),
            ],
        },
        "an unknown service": {
            "argv": [
                "health",
                "--service",
                "storage",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab gcp health [-h] [--service "
                    "{bigquery,firestore,all}] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab gcp health: error: argument --service: invalid choice: "
                    "'storage' (choose from bigquery, firestore, all)"
                ),
            ],
        },
        "an abbreviated option": {
            "argv": [
                "--he",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ...",
                "data-platform-lab gcp: error: the following arguments are required: command",
            ],
        },
        "an abbreviated option of a command": {
            "argv": [
                "health",
                "--serv",
                "bigquery",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                "Request()",
                "credentials.refresh(<Request>)",
                (
                    "rest('GET', "
                    "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1"
                    "', None)"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "allow_billing": false,',
                (
                    '  "allow_billing_note": "application policy, not a Google Cloud '
                    'spending limit",'
                ),
                '  "auth_mode": "adc",',
                '  "authentication": {',
                '    "credential_kind": "user",',
                '    "principal": null,',
                '    "quota_project": "example-project-1",',
                '    "status": "authenticated",',
                '    "token_valid_seconds": 3600',
                "  },",
                '  "bigquery": {',
                '    "dataset": {',
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "default_table_expiration_days": 60.0,',
                '      "location": "US"',
                "    },",
                '    "job": {',
                '      "bytes_billed": 0,',
                '      "bytes_processed": 0,',
                '      "cache_hit": false,',
                '      "duration_ms": 250.0,',
                '      "error_reason": null,',
                '      "job_id": "job-2",',
                '      "location": "US",',
                '      "slot_ms": 3,',
                '      "state": "DONE",',
                '      "statement_type": "SELECT"',
                "    },",
                '    "round_trip_ms": 1.5,',
                '    "status": "healthy"',
                "  },",
                '  "billing": "disabled",',
                '  "project": "example-project-1",',
                '  "project_number": "123456789012",',
                '  "project_number_matches": true,',
                '  "project_state": "ACTIVE",',
                '  "status": "healthy",',
                '  "warnings": []',
                "}",
            ],
        },
        "an unknown option": {
            "argv": [
                "check",
                "--verbose",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab gcp [-h] {check,auth,health,capabilities,quota} ...",
                "data-platform-lab gcp: error: unrecognized arguments: --verbose",
            ],
        },
    },
    "bigquery_reads": {
        "inspect an empty dataset": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "created": "2026-12-06T12:00:00+00:00",',
                '  "dataset": "example_dataset",',
                '  "default_table_expiration_days": 60.0,',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "status": "inspected",',
                '  "tables": [],',
                '  "warnings": []',
                "}",
            ],
        },
        "inspect with schemas into a file": {
            "argv": [
                "inspect",
                "--schemas",
                "--output",
                "<root>/inspect.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-2', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-2.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-2.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "bigquery-2.get_table('example-project-1.example_dataset.notes')",
                "bigquery-2.get_table('example-project-1.example_dataset.notes')",
                (
                    "bigquery-2.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "bigquery-2.get_dataset('example-project-1.example_dataset')",
                "bigquery-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "created": "2026-12-06T12:00:00+00:00",',
                '  "dataset": "example_dataset",',
                '  "default_table_expiration_days": 60.0,',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "status": "inspected",',
                '  "tables": [',
                "    {",
                '      "bytes": 0,',
                '      "columns": [',
                "        {",
                '          "mode": "NULLABLE",',
                '          "name": "text",',
                '          "type": "STRING"',
                "        }",
                "      ],",
                '      "expires": null,',
                '      "rows": 0,',
                '      "table": "notes",',
                '      "type": "TABLE"',
                "    },",
                "    {",
                '      "bytes": 64,',
                '      "columns": [',
                "        {",
                '          "mode": "REQUIRED",',
                '          "name": "geo",',
                '          "type": "STRING"',
                "        },",
                "        {",
                '          "mode": "REQUIRED",',
                '          "name": "year",',
                '          "type": "INT64"',
                "        },",
                "        {",
                '          "mode": "NULLABLE",',
                '          "name": "value",',
                '          "type": "FLOAT64"',
                "        }",
                "      ],",
                '      "expires": "2027-02-04T12:00:00+00:00",',
                '      "rows": 1,',
                '      "table": "observations__0123456789ab",',
                '      "type": "TABLE"',
                "    }",
                "  ],",
                '  "warnings": []',
                "}",
            ],
            "files": {
                "inspect.json": [
                    "{",
                    '  "billing": "disabled",',
                    '  "created": "2026-12-06T12:00:00+00:00",',
                    '  "dataset": "example_dataset",',
                    '  "default_table_expiration_days": 60.0,',
                    '  "location": "US",',
                    '  "mode": "sandbox",',
                    '  "project": "example-project-1",',
                    '  "status": "inspected",',
                    '  "tables": [',
                    "    {",
                    '      "bytes": 0,',
                    '      "columns": [',
                    "        {",
                    '          "mode": "NULLABLE",',
                    '          "name": "text",',
                    '          "type": "STRING"',
                    "        }",
                    "      ],",
                    '      "expires": null,',
                    '      "rows": 0,',
                    '      "table": "notes",',
                    '      "type": "TABLE"',
                    "    },",
                    "    {",
                    '      "bytes": 64,',
                    '      "columns": [',
                    "        {",
                    '          "mode": "REQUIRED",',
                    '          "name": "geo",',
                    '          "type": "STRING"',
                    "        },",
                    "        {",
                    '          "mode": "REQUIRED",',
                    '          "name": "year",',
                    '          "type": "INT64"',
                    "        },",
                    "        {",
                    '          "mode": "NULLABLE",',
                    '          "name": "value",',
                    '          "type": "FLOAT64"',
                    "        }",
                    "      ],",
                    '      "expires": "2027-02-04T12:00:00+00:00",',
                    '      "rows": 1,',
                    '      "table": "observations__0123456789ab",',
                    '      "type": "TABLE"',
                    "    }",
                    "  ],",
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "query-plan": {
            "argv": [
                "query-plan",
                "--sql",
                "SELECT 2",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-3', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-3.query('SELECT 2', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                "bigquery-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 4096,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [',
                '      "example-project-1.example_dataset.observations"',
                "    ],",
                '    "share_of_free_monthly_queries": 4e-09,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "status": "planned",',
                '  "warnings": []',
                "}",
            ],
        },
        "query-plan with positional parameters": {
            "argv": [
                "query-plan",
                "--sql",
                "SELECT ?, ?, ?, ?",
                "--params",
                '[1, 2.5, true, "x"]',
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-4', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-4.query('SELECT ?, ?, ?, ?', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'INT64', 1), "
                    "ScalarQueryParameter(None, 'FLOAT64', 2.5), ScalarQueryParameter(None, "
                    "'BOOL', True), ScalarQueryParameter(None, 'STRING', 'x')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                "bigquery-4.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "status": "planned",',
                '  "warnings": []',
                "}",
            ],
        },
        "query with named parameters and a row bound": {
            "argv": [
                "query",
                "--sql",
                "SELECT n FROM UNNEST([@a, @b]) AS n",
                "--params",
                '{"a": 1, "b": 2}',
                "--max-rows",
                "1",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-5', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-5.query('SELECT n FROM UNNEST([@a, @b]) AS n', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('a', 'INT64', 1), "
                    "ScalarQueryParameter('b', 'INT64', 2)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-5.query('SELECT n FROM UNNEST([@a, @b]) AS n', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter('a', 'INT64', 1), "
                    "ScalarQueryParameter('b', 'INT64', 2)], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=2)",
                "bigquery-5.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "n"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 0,',
                '    "bytes_processed": 0,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-4",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                "      1",
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": true,',
                '  "warnings": []',
                "}",
            ],
        },
        "query with positional parameters": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?, ?, ?, ?",
                "--params",
                '[1, 2.5, true, "x"]',
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-6', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-6.query('SELECT ?, ?, ?, ?', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'INT64', 1), "
                    "ScalarQueryParameter(None, 'FLOAT64', 2.5), ScalarQueryParameter(None, "
                    "'BOOL', True), ScalarQueryParameter(None, 'STRING', 'x')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-6.query('SELECT ?, ?, ?, ?', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[ScalarQueryParameter(None, 'INT64', 1), "
                    "ScalarQueryParameter(None, 'FLOAT64', 2.5), ScalarQueryParameter(None, "
                    "'BOOL', True), ScalarQueryParameter(None, 'STRING', 'x')], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=101)",
                "bigquery-6.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "a",',
                '    "b",',
                '    "c",',
                '    "d"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 10485760,',
                '    "bytes_processed": 0,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-6",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                "      1,",
                "      2.5,",
                "      true,",
                '      "x"',
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": false,',
                '  "warnings": []',
                "}",
            ],
        },
        "query of values JSON cannot hold": {
            "argv": [
                "query",
                "--sql",
                "SELECT CURRENT_DATE(), NUMERIC '1.5', b''",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-7', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-7.query(\"SELECT CURRENT_DATE(), NUMERIC '1.5', b''\", "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-7.query(\"SELECT CURRENT_DATE(), NUMERIC '1.5', b''\", "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
                ),
                "job-8.result(timeout=120.0, max_results=101)",
                "bigquery-7.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "day",',
                '    "amount",',
                '    "raw",',
                '    "nothing"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 0,',
                '    "bytes_processed": 0,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-8",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                '      "2026-12-07",',
                '      "1.5",',
                "      \"b'\\\\x00\\\\xff'\",",
                '      "None"',
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": false,',
                '  "warnings": []',
                "}",
            ],
        },
        "query of DML in the Sandbox": {
            "argv": [
                "query",
                "--sql",
                "DELETE FROM t WHERE true",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "DELETE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query-plan of DML behind a comment": {
            "argv": [
                "query-plan",
                "--sql",
                "-- a comment\nUPDATE t SET a = 1 WHERE true",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "UPDATE statements are not available in the BigQuery '
                    'Sandbox; refused before execution (upgrading is not an option here).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query of a statement BigQuery reports as MERGE": {
            "argv": [
                "query",
                "--sql",
                "MERGE INTO t USING s ON FALSE",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "MERGE statements are not available in the BigQuery Sandbox; '
                    'refused before execution (upgrading is not an option here).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query of a script": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1; SELECT 2",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-8', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-8.query('SELECT 1; SELECT 2', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                "bigquery-8.close()",
            ],
            "exit": 4,
            "stdout": [
                '{"error": "query accepts SELECT only, not SCRIPT.", "status": "failed"}',
            ],
        },
        "query above the byte ceiling": {
            "argv": [
                "query",
                "--sql",
                "SELECT * FROM big",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-9', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-9.query('SELECT * FROM big', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                "bigquery-9.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The dry run estimates 20000000 bytes, above the ceiling of '
                    '10485760; refused before execution.", "status": "failed"}'
                ),
            ],
        },
        "query that BigQuery fails": {
            "argv": [
                "query",
                "--sql",
                "SELECT broken",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-10', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-10.query('SELECT broken', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-10.query('SELECT broken', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'query'}), location='US')"
                ),
                "job-12.result(timeout=120.0, max_results=101)",
                "bigquery-10.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the query would exceed the maximum bytes billed", '
                    '"error": "query failed: the query would exceed the maximum bytes '
                    'billed (HTTP 400, reason bytesBilledLimitExceeded).", "http_status": '
                    '400, "operation": "query", "reason": "bytesBilledLimitExceeded", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query with a null parameter": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?",
                "--params",
                "[null]",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--params must be a JSON array or object of non-null '
                    'scalars.", "status": "failed"}'
                ),
            ],
        },
        "query with a nested parameter": {
            "argv": [
                "query",
                "--sql",
                "SELECT @a",
                "--params",
                '{"a": [1]}',
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--params must be a JSON array or object of non-null '
                    'scalars.", "status": "failed"}'
                ),
            ],
        },
        "query with a scalar for parameters": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--params",
                '"x"',
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--params must be a JSON array or object of non-null '
                    'scalars.", "status": "failed"}'
                ),
            ],
        },
        "query with parameters that are not JSON": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--params",
                "nope",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                ('{"error": "Expecting value: line 1 column 1 (char 0)", "status": "failed"}'),
            ],
        },
        "query with no rows allowed": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "0",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                '{"error": "--max-rows must be from 1 to 10000.", "status": "failed"}',
            ],
        },
        "query with too many rows allowed": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "10001",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                '{"error": "--max-rows must be from 1 to 10000.", "status": "failed"}',
            ],
        },
        "query with the most rows allowed": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "10000",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-11', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-11.query('SELECT 1', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-11.query('SELECT 1', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'query'}), location='US')"
                ),
                "job-14.result(timeout=120.0, max_results=10001)",
                "bigquery-11.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "f0_"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 0,',
                '    "bytes_processed": 0,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-14",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                "      1",
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": false,',
                '  "warnings": []',
                "}",
            ],
        },
        "query into a file": {
            "argv": [
                "query",
                "--sql",
                "SELECT 2",
                "--output",
                "<root>/query.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-12', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-12.query('SELECT 2', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-12.query('SELECT 2', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'query'}), location='US')"
                ),
                "job-16.result(timeout=120.0, max_results=101)",
                "bigquery-12.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "f0_"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 0,',
                '    "bytes_processed": 4096,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-16",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 4096,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [',
                '      "example-project-1.example_dataset.observations"',
                "    ],",
                '    "share_of_free_monthly_queries": 4e-09,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                "      1",
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": false,',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "query.json": [
                    "{",
                    '  "billing": "disabled",',
                    '  "columns": [',
                    '    "f0_"',
                    "  ],",
                    '  "dataset": "example_dataset",',
                    '  "job": {',
                    '    "bytes_billed": 0,',
                    '    "bytes_processed": 4096,',
                    '    "cache_hit": false,',
                    '    "duration_ms": 250.0,',
                    '    "error_reason": null,',
                    '    "job_id": "job-16",',
                    '    "location": "US",',
                    '    "slot_ms": 3,',
                    '    "state": "DONE",',
                    '    "statement_type": "SELECT"',
                    "  },",
                    '  "location": "US",',
                    '  "mode": "sandbox",',
                    '  "plan": {',
                    (
                        '    "cost_basis": "estimate from a dry run; BigQuery bills at '
                        'least 10 MiB per table",'
                    ),
                    '    "estimated_bytes_processed": 4096,',
                    '    "location": "US",',
                    '    "max_bytes_billed": 10485760,',
                    '    "referenced_tables": [',
                    '      "example-project-1.example_dataset.observations"',
                    "    ],",
                    '    "share_of_free_monthly_queries": 4e-09,',
                    '    "statement_type": "SELECT",',
                    '    "within_ceiling": true',
                    "  },",
                    '  "project": "example-project-1",',
                    '  "rows": [',
                    "    [",
                    "      1",
                    "    ]",
                    "  ],",
                    '  "status": "queried",',
                    '  "truncated": false,',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "query in standard mode without billing allowed": {
            "argv": [
                "query",
                "--sql",
                "SELECT * FROM big",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "BigQuery settings are incomplete, invalid or '
                    'conflicting.", "invalid": ["BIGQUERY_MODE", "GCP_ALLOW_BILLING"], '
                    '"missing": [], "status": "failed"}'
                ),
            ],
        },
        "query of DML in standard mode": {
            "argv": [
                "query",
                "--sql",
                "MERGE INTO t USING s ON FALSE",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='standard', "
                    "max_bytes_billed=1073741824, credential='user')"
                ),
                (
                    "bigquery-1.query('MERGE INTO t USING s ON FALSE', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=1073741824, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                '{"error": "query accepts SELECT only, not MERGE.", "status": "failed"}',
            ],
        },
        "query in standard mode": {
            "argv": [
                "query",
                "--sql",
                "SELECT * FROM big",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-2', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='standard', "
                    "max_bytes_billed=1073741824, credential='user')"
                ),
                (
                    "bigquery-2.query('SELECT * FROM big', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=1073741824, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-2.query('SELECT * FROM big', QueryJobConfig(dry_run=False, "
                    "use_query_cache=False, maximum_bytes_billed=1073741824, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'query'}), location='US')"
                ),
                "job-3.result(timeout=120.0, max_results=101)",
                "bigquery-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "columns": [',
                '    "f0_"',
                "  ],",
                '  "dataset": "example_dataset",',
                '  "job": {',
                '    "bytes_billed": 0,',
                '    "bytes_processed": 20000000,',
                '    "cache_hit": false,',
                '    "duration_ms": 250.0,',
                '    "error_reason": null,',
                '    "job_id": "job-3",',
                '    "location": "US",',
                '    "slot_ms": 3,',
                '    "state": "DONE",',
                '    "statement_type": "SELECT"',
                "  },",
                '  "location": "US",',
                '  "mode": "standard",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 20000000,',
                '    "location": "US",',
                '    "max_bytes_billed": 1073741824,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 1.819e-05,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "rows": [',
                "    [",
                "      1",
                "    ]",
                "  ],",
                '  "status": "queried",',
                '  "truncated": false,',
                '  "warnings": []',
                "}",
            ],
        },
        "inspect with billing enabled": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "query-plan with the billing state unknown": {
            "argv": [
                "query-plan",
                "--sql",
                "SELECT 2",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 2', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                "bigquery-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "unknown",',
                '  "billing_error": {',
                '    "category": "permission denied",',
                (
                    '    "error": "read billing state failed: permission denied (HTTP 403, '
                    'reason IAM_PERMISSION_DENIED).",'
                ),
                '    "http_status": 403,',
                '    "operation": "read billing state",',
                '    "reason": "IAM_PERMISSION_DENIED"',
                "  },",
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "plan": {',
                (
                    '    "cost_basis": "estimate from a dry run; BigQuery bills at least 10 '
                    'MiB per table",'
                ),
                '    "estimated_bytes_processed": 0,',
                '    "location": "US",',
                '    "max_bytes_billed": 10485760,',
                '    "referenced_tables": [],',
                '    "share_of_free_monthly_queries": 0.0,',
                '    "statement_type": "SELECT",',
                '    "within_ceiling": true',
                "  },",
                '  "project": "example-project-1",',
                '  "status": "planned",',
                '  "warnings": [',
                '    "billing state unknown: hosted writes are refused until it can be read"',
                "  ]",
                "}",
            ],
        },
        "inspect with the dataset elsewhere": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                "bigquery-1.get_dataset('example-project-1.example_dataset')",
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The dataset\'s actual location differs from '
                    'BIGQUERY_LOCATION; refusing an ambiguous target.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "inspect without settings": {
            "argv": [
                "inspect",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "BigQuery settings are incomplete, invalid or '
                    'conflicting.", "invalid": [], "missing": '
                    '["GOOGLE_CLOUD_PROJECT_NUMBER", "BIGQUERY_DATASET", '
                    '"BIGQUERY_LOCATION"], "status": "failed"}'
                ),
            ],
        },
    },
    "bigquery_publication": {
        "publish plan": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "location": "US",',
                '  "next": "add --apply to load, verify and accept (needs credentials)",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "rows": 5,',
                '  "status": "planned",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
        },
        "publish": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
                "--receipt",
                "<root>/receipts/bigquery.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "import_module('pyarrow')",
                "import_module('pyarrow.parquet')",
                "pyarrow.array(['AAA', 'AAA', 'BBB', 'BBB', 'CCC'], type=string())",
                "pyarrow.array([2020, 2021, 2020, 2021, 2020], type=int64())",
                "pyarrow.array([1.5, 2.5, None, 4.0, -0.5], type=float64())",
                "pyarrow.Table.from_arrays(3, names=['geo', 'year', 'value'])",
                (
                    "pyarrow.parquet.write_table(Table(names=['geo', 'year', 'value']), "
                    "compression='zstd')"
                ),
                (
                    "bigquery-1.load_table_from_file(<193 bytes of stand-in Parquet, sha256 "
                    "7b7026dc5ba62f0a56b6ff8e25bcc759f1093a0a1e29409095545c477228a564>, "
                    "'example-project-1.example_dataset.observations__0123456789ab', "
                    "job_config=LoadJobConfig(source_format='PARQUET', "
                    "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                    "schema=[SchemaField('geo', 'STRING', mode='REQUIRED'), "
                    "SchemaField('year', 'INT64', mode='REQUIRED'), SchemaField('value', "
                    "'FLOAT64', mode='NULLABLE')], labels={'dpl': 'data-platform-lab', "
                    "'dpl-dataset': 'example-dataset-observations', 'dpl-parquet': "
                    "'0123456789ab'}), location='US', rewind=True)"
                ),
                "load-1.result(timeout=120.0)",
                (
                    "open BigQuery client('bigquery-3', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'verify-publication'}), "
                    "location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.list_rows('observations__0123456789ab', [SchemaField('geo', "
                    "'STRING', mode='REQUIRED'), SchemaField('year', 'INTEGER', "
                    "mode='REQUIRED'), SchemaField('value', 'FLOAT', mode='NULLABLE')], "
                    "max_results=6)"
                ),
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-1.update_table('observations__0123456789ab', ['labels', "
                    "'description'], {'dpl-dataset': 'example-dataset-observations', "
                    "'dpl-parquet': '0123456789ab', 'dpl-status': 'accepted'}, "
                    '\'{"catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                    '"content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b", '
                    '"dataset_id": "example-dataset.observations", "key": ["geo", '
                    '"year"], "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", '
                    '"publisher": "data-platform-lab"}\')'
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "open Firestore client('firestore-4', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-4.create('dpl_bigquery_publications/example-dataset.observations"
                    "@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', <682 "
                    "characters, sha256 "
                    "767e4794ddee0aff6777f9ac34b820c36d46c16951729fc4f61db4d3e2ae3635>)"
                ),
                (
                    "firestore-2.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "bigquery-1.close()",
                "bigquery-3.close()",
                "firestore-4.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "expiry-recorded": "passed",',
                '    "key-uniqueness": "passed",',
                '    "ledger": "passed",',
                '    "null-counts": "passed",',
                '    "row-count": "passed",',
                '    "schema": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "load_job": {',
                '    "bytes_billed": null,',
                '    "bytes_processed": null,',
                '    "cache_hit": null,',
                '    "duration_ms": 2000.0,',
                '    "error_reason": null,',
                '    "job_id": "load-1",',
                '    "location": "US",',
                '    "slot_ms": null,',
                '    "state": "DONE",',
                '    "statement_type": null',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "num_bytes of 0 current table(s); expired or deleted '
                    "tables still count against the lifetime allowance; plus this "
                    "publication's logical bytes\","
                ),
                '        "metric": "storage-lifetime",',
                '        "period": "lifetime",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 97.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 1099511627776,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "bytes billed by 0 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '        "metric": "query-bytes",',
                '        "period": "month",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 0.0',
                "      }",
                "    ],",
                '    "essential": false,',
                '    "large": false',
                "  },",
                '  "rows": 5,',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "published",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "table_metadata": {',
                '    "bytes": 50,',
                '    "created": "2026-12-06T12:00:00+00:00",',
                '    "expires": "2027-02-04T12:00:00+00:00",',
                '    "labels": {',
                '      "dpl-dataset": "example-dataset-observations",',
                '      "dpl-parquet": "0123456789ab",',
                '      "dpl-status": "accepted"',
                "    },",
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "warnings": [],',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
            "files": {
                "receipts/bigquery.json": [
                    "{",
                    '  "billing": "disabled",',
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo STRING REQUIRED",',
                    '    "year INT64 REQUIRED",',
                    '    "value FLOAT64 NULLABLE"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset": "example_dataset",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "estimated_logical_bytes": 97,',
                    (
                        '  "expiry": "60 days after creation (Sandbox); never recreated '
                        'automatically",'
                    ),
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "expiry-recorded": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "null-counts": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    (
                        '  "ledger": "Firestore '
                        "dpl_bigquery_publications/example-dataset.observations@0123456789abcde"
                        'f0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "load_job": {',
                    '    "bytes_billed": null,',
                    '    "bytes_processed": null,',
                    '    "cache_hit": null,',
                    '    "duration_ms": 2000.0,',
                    '    "error_reason": null,',
                    '    "job_id": "load-1",',
                    '    "location": "US",',
                    '    "slot_ms": null,',
                    '    "state": "DONE",',
                    '    "statement_type": null',
                    "  },",
                    '  "location": "US",',
                    '  "mode": "sandbox",',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "project": "example-project-1",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10737418240,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "num_bytes of 0 current table(s); expired or '
                        "deleted tables still count against the lifetime allowance; plus this "
                        "publication's logical bytes\","
                    ),
                    '        "metric": "storage-lifetime",',
                    '        "period": "lifetime",',
                    '        "provider": "bigquery",',
                    '        "ratio": 0.0,',
                    '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                    '        "unit": "bytes",',
                    '        "used": 97.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 1099511627776,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "bytes billed by 0 job(s) of this principal '
                        'since 2026-12-01T00:00:00Z",'
                    ),
                    '        "metric": "query-bytes",',
                    '        "period": "month",',
                    '        "provider": "bigquery",',
                    '        "ratio": 0.0,',
                    '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                    '        "unit": "bytes",',
                    '        "used": 0.0',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    (
                        '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                        'allowance; deleting or expiring the table does not restore it",'
                    ),
                    '  "table": "observations__0123456789ab",',
                    '  "table_metadata": {',
                    '    "bytes": 50,',
                    '    "created": "2026-12-06T12:00:00+00:00",',
                    '    "expires": "2027-02-04T12:00:00+00:00",',
                    '    "labels": {',
                    '      "dpl-dataset": "example-dataset-observations",',
                    '      "dpl-parquet": "0123456789ab",',
                    '      "dpl-status": "accepted"',
                    "    },",
                    '    "rows": 5,',
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "warnings": [],',
                    '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                    "}",
                ],
            },
        },
        "verify": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-5', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-5.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "open BigQuery client('bigquery-6', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-6.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-6.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-6.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-6.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-6.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'verify-publication'}), "
                    "location='US')"
                ),
                "job-4.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-6.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-6.list_rows('observations__0123456789ab', [SchemaField('geo', "
                    "'STRING', mode='REQUIRED'), SchemaField('year', 'INTEGER', "
                    "mode='REQUIRED'), SchemaField('value', 'FLOAT', mode='NULLABLE')], "
                    "max_results=6)"
                ),
                "bigquery-6.close()",
                "firestore-5.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                '  "billing": "disabled",',
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "expires": "2027-02-04T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "expiry-recorded": "passed",',
                '    "key-uniqueness": "passed",',
                '    "null-counts": "passed",',
                '    "row-count": "passed",',
                '    "schema": "passed"',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "rows": 5,',
                '  "status": "verified",',
                '  "table": "observations__0123456789ab",',
                '  "warnings": []',
                "}",
            ],
        },
        "publications": {
            "argv": [
                "publications",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-7', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-7.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "open BigQuery client('bigquery-8', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-8.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "bigquery-8.close()",
                "firestore-7.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "publications": [',
                "    {",
                (
                    '      "_id": '
                    '"example-dataset.observations@0123456789abcdef0123456789abcdef0123456789a'
                    'bcdef0123456789abcdef",'
                ),
                '      "accepted_at": "2026-12-07T12:00:00+00:00",',
                '      "bytes": 50,',
                (
                    '      "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                (
                    '      "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "dataset_id": "example-dataset.observations",',
                '      "expires": "2027-02-04T12:00:00+00:00",',
                '      "load_job_id": "load-1",',
                (
                    '      "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '      "project": "example-project-1",',
                '      "rows": 5,',
                '      "table": "observations__0123456789ab",',
                '      "table_status": "present"',
                "    }",
                "  ],",
                '  "status": "listed",',
                '  "warnings": []',
                "}",
            ],
        },
        "publish again": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-9', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-9.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-9.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-9.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-10', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-10.get('dpl_bigquery_publications/example-dataset.observations@0"
                    "123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-9.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "open BigQuery client('bigquery-11', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-11.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                (
                    "bigquery-11.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                (
                    "bigquery-11.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-11.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'verify-publication'}), "
                    "location='US')"
                ),
                "job-6.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-11.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                (
                    "bigquery-11.list_rows('observations__0123456789ab', [SchemaField('geo', "
                    "'STRING', mode='REQUIRED'), SchemaField('year', 'INTEGER', "
                    "mode='REQUIRED'), SchemaField('value', 'FLOAT', mode='NULLABLE')], "
                    "max_results=6)"
                ),
                "bigquery-9.close()",
                "bigquery-11.close()",
                "firestore-10.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "expiry-recorded": "passed",',
                '    "key-uniqueness": "passed",',
                '    "null-counts": "passed",',
                '    "row-count": "passed",',
                '    "schema": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "load_job": null,',
                '  "location": "US",',
                '  "mode": "sandbox",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "num_bytes of 1 current table(s); expired or deleted '
                    "tables still count against the lifetime allowance; plus this "
                    "publication's logical bytes\","
                ),
                '        "metric": "storage-lifetime",',
                '        "period": "lifetime",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 147.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 1099511627776,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "bytes billed by 2 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '        "metric": "query-bytes",',
                '        "period": "month",',
                '        "provider": "bigquery",',
                '        "ratio": 1.9e-05,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 20971520.0',
                "      }",
                "    ],",
                '    "essential": false,',
                '    "large": false',
                "  },",
                '  "rows": 5,',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "reused",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "table_metadata": {',
                '    "bytes": 50,',
                '    "created": "2026-12-06T12:00:00+00:00",',
                '    "expires": "2027-02-04T12:00:00+00:00",',
                '    "labels": {',
                '      "dpl-dataset": "example-dataset-observations",',
                '      "dpl-parquet": "0123456789ab",',
                '      "dpl-status": "accepted"',
                "    },",
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "warnings": [],',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
        },
        "verify after expiry": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-12', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-12.get('dpl_bigquery_publications/example-dataset.observations@0"
                    "123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "open BigQuery client('bigquery-13', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-13.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                "bigquery-13.close()",
                "firestore-12.close()",
            ],
            "exit": 4,
            "stdout": [
                "{",
                '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "expires": "2027-02-04T12:00:00+00:00",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "note": "never recreated automatically",',
                '  "project": "example-project-1",',
                '  "status": "expired",',
                '  "table": "observations__0123456789ab",',
                '  "warnings": []',
                "}",
            ],
        },
        "publish after expiry": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-14', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-14.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-14.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-15', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-15.get('dpl_bigquery_publications/example-dataset.observations@0"
                    "123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-14.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                "bigquery-14.close()",
                "firestore-15.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "observations__0123456789ab was accepted (expiry '
                    "2027-02-04T12:00:00+00:00) and no longer exists. Expired tables are never "
                    'recreated automatically; the lifetime storage it used is not restored.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publications after expiry": {
            "argv": [
                "publications",
                "--output",
                "<root>/publications.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-16', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-16.query('dpl_bigquery_publications', filters=[], "
                    "order_by=None, limit=1000, after=None)"
                ),
                (
                    "open BigQuery client('bigquery-17', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-17.get_table('example-project-1.example_dataset.observations__012"
                    "3456789ab')"
                ),
                "bigquery-17.close()",
                "firestore-16.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "publications": [',
                "    {",
                (
                    '      "_id": '
                    '"example-dataset.observations@0123456789abcdef0123456789abcdef0123456789a'
                    'bcdef0123456789abcdef",'
                ),
                '      "accepted_at": "2026-12-07T12:00:00+00:00",',
                '      "bytes": 50,',
                (
                    '      "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                (
                    '      "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '      "created": "2026-12-06T12:00:00+00:00",',
                '      "dataset": "example_dataset",',
                '      "dataset_id": "example-dataset.observations",',
                '      "expires": "2027-02-04T12:00:00+00:00",',
                '      "load_job_id": "load-1",',
                (
                    '      "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '      "project": "example-project-1",',
                '      "rows": 5,',
                '      "table": "observations__0123456789ab",',
                '      "table_status": "expired-or-deleted"',
                "    }",
                "  ],",
                '  "status": "listed",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "publications.json": [
                    "{",
                    '  "billing": "disabled",',
                    '  "dataset": "example_dataset",',
                    '  "location": "US",',
                    '  "mode": "sandbox",',
                    '  "project": "example-project-1",',
                    '  "publications": [',
                    "    {",
                    (
                        '      "_id": '
                        '"example-dataset.observations@0123456789abcdef0123456789abcdef0123456'
                        '789abcdef0123456789abcdef",'
                    ),
                    '      "accepted_at": "2026-12-07T12:00:00+00:00",',
                    '      "bytes": 50,',
                    (
                        '      "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '      "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '      "created": "2026-12-06T12:00:00+00:00",',
                    '      "dataset": "example_dataset",',
                    '      "dataset_id": "example-dataset.observations",',
                    '      "expires": "2027-02-04T12:00:00+00:00",',
                    '      "load_job_id": "load-1",',
                    (
                        '      "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '      "project": "example-project-1",',
                    '      "rows": 5,',
                    '      "table": "observations__0123456789ab",',
                    '      "table_status": "expired-or-deleted"',
                    "    }",
                    "  ],",
                    '  "status": "listed",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "verify without a publication": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "No accepted BigQuery publication exists for these pins.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publications without any": {
            "argv": [
                "publications",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "dataset": "example_dataset",',
                '  "location": "US",',
                '  "mode": "sandbox",',
                '  "project": "example-project-1",',
                '  "publications": [],',
                '  "status": "listed",',
                '  "warnings": []',
                "}",
            ],
        },
        "publish plan into a receipt": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--backend",
                "r2",
                "--cache-root",
                "cache",
                "--receipt",
                "<root>/plan.json",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='r2', cache_root=cache, environ=['BIGQUERY_DATASET', "
                    "'BIGQUERY_LOCATION', 'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', "
                    "'FIRESTORE_DATABASE', 'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', "
                    "'GCP_AUTH_MODE', 'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "location": "US",',
                '  "next": "add --apply to load, verify and accept (needs credentials)",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "rows": 5,',
                '  "status": "planned",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
            "files": {
                "plan.json": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo STRING REQUIRED",',
                    '    "year INT64 REQUIRED",',
                    '    "value FLOAT64 NULLABLE"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset": "example_dataset",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "estimated_logical_bytes": 97,',
                    (
                        '  "expiry": "60 days after creation (Sandbox); never recreated '
                        'automatically",'
                    ),
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    '  "large": false,',
                    (
                        '  "ledger": "Firestore '
                        "dpl_bigquery_publications/example-dataset.observations@0123456789abcde"
                        'f0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "location": "US",',
                    '  "next": "add --apply to load, verify and accept (needs credentials)",',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "project": "example-project-1",',
                    '  "rows": 5,',
                    '  "status": "planned",',
                    (
                        '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                        'allowance; deleting or expiring the table does not restore it",'
                    ),
                    '  "table": "observations__0123456789ab",',
                    '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                    "}",
                ],
            },
        },
        "publish of a table loaded by an earlier run": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "open BigQuery client('bigquery-3', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-3.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'verify-publication'}), "
                    "location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-3.list_rows('observations__0123456789ab', [SchemaField('geo', "
                    "'STRING', mode='REQUIRED'), SchemaField('year', 'INTEGER', "
                    "mode='REQUIRED'), SchemaField('value', 'FLOAT', mode='NULLABLE')], "
                    "max_results=6)"
                ),
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-1.update_table('observations__0123456789ab', ['labels', "
                    "'description'], {'dpl-dataset': 'example-dataset-observations', "
                    "'dpl-parquet': '0123456789ab', 'dpl-status': 'accepted'}, "
                    '\'{"catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                    '"content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b", '
                    '"dataset_id": "example-dataset.observations", "key": ["geo", '
                    '"year"], "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", '
                    '"publisher": "data-platform-lab"}\')'
                ),
                (
                    "bigquery-3.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "open Firestore client('firestore-4', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-4.create('dpl_bigquery_publications/example-dataset.observations"
                    "@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', <678 "
                    "characters, sha256 "
                    "484298738793bbd73ae99a04f4102088f206a86d67f9843e07a1037737ac708d>)"
                ),
                (
                    "firestore-2.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "bigquery-1.close()",
                "bigquery-3.close()",
                "firestore-4.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "expiry-recorded": "passed",',
                '    "key-uniqueness": "passed",',
                '    "ledger": "passed",',
                '    "null-counts": "passed",',
                '    "row-count": "passed",',
                '    "schema": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "load_job": null,',
                '  "location": "US",',
                '  "mode": "sandbox",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "num_bytes of 1 current table(s); expired or deleted '
                    "tables still count against the lifetime allowance; plus this "
                    "publication's logical bytes\","
                ),
                '        "metric": "storage-lifetime",',
                '        "period": "lifetime",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 147.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 1099511627776,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "bytes billed by 0 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '        "metric": "query-bytes",',
                '        "period": "month",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 0.0',
                "      }",
                "    ],",
                '    "essential": false,',
                '    "large": false',
                "  },",
                '  "rows": 5,',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "recovered",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "table_metadata": {',
                '    "bytes": 50,',
                '    "created": "2026-12-06T12:00:00+00:00",',
                '    "expires": "2027-02-04T12:00:00+00:00",',
                '    "labels": {',
                '      "dpl-dataset": "example-dataset-observations",',
                '      "dpl-parquet": "0123456789ab",',
                '      "dpl-status": "accepted"',
                "    },",
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "warnings": [],',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
        },
        "publish with billing enabled": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "publish with billing unknown": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The project\'s billing state could not be established; '
                    'hosted writes fail closed until it can be read.", "status": "failed"}'
                ),
            ],
        },
        "publish near the lifetime storage allowance": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                "bigquery-1.get_table('example-project-1.example_dataset.older')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (stop-non-essential).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "essential publish near the lifetime storage allowance": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
                "--essential",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-2', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-2.list_tables('example-project-1.example_dataset')",
                "bigquery-2.get_table('example-project-1.example_dataset.older')",
                (
                    "bigquery-2.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-3', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-3.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-2.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "import_module('pyarrow')",
                "import_module('pyarrow.parquet')",
                "pyarrow.array(['AAA', 'AAA', 'BBB', 'BBB', 'CCC'], type=string())",
                "pyarrow.array([2020, 2021, 2020, 2021, 2020], type=int64())",
                "pyarrow.array([1.5, 2.5, None, 4.0, -0.5], type=float64())",
                "pyarrow.Table.from_arrays(3, names=['geo', 'year', 'value'])",
                (
                    "pyarrow.parquet.write_table(Table(names=['geo', 'year', 'value']), "
                    "compression='zstd')"
                ),
                (
                    "bigquery-2.load_table_from_file(<193 bytes of stand-in Parquet, sha256 "
                    "7b7026dc5ba62f0a56b6ff8e25bcc759f1093a0a1e29409095545c477228a564>, "
                    "'example-project-1.example_dataset.observations__0123456789ab', "
                    "job_config=LoadJobConfig(source_format='PARQUET', "
                    "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                    "schema=[SchemaField('geo', 'STRING', mode='REQUIRED'), "
                    "SchemaField('year', 'INT64', mode='REQUIRED'), SchemaField('value', "
                    "'FLOAT64', mode='NULLABLE')], labels={'dpl': 'data-platform-lab', "
                    "'dpl-dataset': 'example-dataset-observations', 'dpl-parquet': "
                    "'0123456789ab'}), location='US', rewind=True)"
                ),
                "load-1.result(timeout=120.0)",
                (
                    "open BigQuery client('bigquery-4', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-4.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-4.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-4.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=True, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
                ),
                (
                    "bigquery-4.query('SELECT COUNT(*), COUNT(DISTINCT "
                    "TO_JSON_STRING(STRUCT(`geo`, `year`))), COUNTIF(`geo` IS NULL), "
                    "COUNTIF(`year` IS NULL), COUNTIF(`value` IS NULL) FROM "
                    "`example-project-1.example_dataset.observations__0123456789ab`', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'verify-publication'}), "
                    "location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                (
                    "bigquery-4.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-4.list_rows('observations__0123456789ab', [SchemaField('geo', "
                    "'STRING', mode='REQUIRED'), SchemaField('year', 'INTEGER', "
                    "mode='REQUIRED'), SchemaField('value', 'FLOAT', mode='NULLABLE')], "
                    "max_results=6)"
                ),
                (
                    "bigquery-2.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "bigquery-2.update_table('observations__0123456789ab', ['labels', "
                    "'description'], {'dpl-dataset': 'example-dataset-observations', "
                    "'dpl-parquet': '0123456789ab', 'dpl-status': 'accepted'}, "
                    '\'{"catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", '
                    '"content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b", '
                    '"dataset_id": "example-dataset.observations", "key": ["geo", '
                    '"year"], "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", '
                    '"publisher": "data-platform-lab"}\')'
                ),
                (
                    "bigquery-4.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                (
                    "open Firestore client('firestore-5', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-5.create('dpl_bigquery_publications/example-dataset.observations"
                    "@0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', <682 "
                    "characters, sha256 "
                    "767e4794ddee0aff6777f9ac34b820c36d46c16951729fc4f61db4d3e2ae3635>)"
                ),
                (
                    "firestore-3.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "bigquery-2.close()",
                "bigquery-4.close()",
                "firestore-5.close()",
                "firestore-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "expiry-recorded": "passed",',
                '    "key-uniqueness": "passed",',
                '    "ledger": "passed",',
                '    "null-counts": "passed",',
                '    "row-count": "passed",',
                '    "schema": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "load_job": {',
                '    "bytes_billed": null,',
                '    "bytes_processed": null,',
                '    "cache_hit": null,',
                '    "duration_ms": 2000.0,',
                '    "error_reason": null,',
                '    "job_id": "load-1",',
                '    "location": "US",',
                '    "slot_ms": null,',
                '    "state": "DONE",',
                '    "statement_type": null',
                "  },",
                '  "location": "US",',
                '  "mode": "sandbox",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "stop-non-essential",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "num_bytes of 1 current table(s); expired or deleted '
                    "tables still count against the lifetime allowance; plus this "
                    "publication's logical bytes\","
                ),
                '        "metric": "storage-lifetime",',
                '        "period": "lifetime",',
                '        "provider": "bigquery",',
                '        "ratio": 0.96,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 10307921607.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 1099511627776,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "bytes billed by 0 job(s) of this principal since '
                    '2026-12-01T00:00:00Z",'
                ),
                '        "metric": "query-bytes",',
                '        "period": "month",',
                '        "provider": "bigquery",',
                '        "ratio": 0.0,',
                '        "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",',
                '        "unit": "bytes",',
                '        "used": 0.0',
                "      }",
                "    ],",
                '    "essential": true,',
                '    "large": false',
                "  },",
                '  "rows": 5,',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "published",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "table_metadata": {',
                '    "bytes": 50,',
                '    "created": "2026-12-06T12:00:00+00:00",',
                '    "expires": "2027-02-04T12:00:00+00:00",',
                '    "labels": {',
                '      "dpl-dataset": "example-dataset-observations",',
                '      "dpl-parquet": "0123456789ab",',
                '      "dpl-status": "accepted"',
                "    },",
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "warnings": [],',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
        },
        "publish of a large table": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (restrict-large).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish plan of a large table": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "columns": [',
                '    "geo STRING REQUIRED",',
                '    "year INT64 REQUIRED",',
                '    "value FLOAT64 NULLABLE"',
                "  ],",
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "dataset": "example_dataset",',
                '  "dataset_id": "example-dataset.observations",',
                '  "estimated_logical_bytes": 97,',
                ('  "expiry": "60 days after creation (Sandbox); never recreated automatically",'),
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": true,',
                (
                    '  "ledger": "Firestore '
                    "dpl_bigquery_publications/example-dataset.observations@0123456789abcdef012"
                    '3456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "location": "US",',
                '  "next": "add --apply to load, verify and accept (needs credentials)",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "rows": 5,',
                '  "status": "planned",',
                (
                    '  "storage_note": "counts against the 10 GiB lifetime Sandbox '
                    'allowance; deleting or expiring the table does not restore it",'
                ),
                '  "table": "observations__0123456789ab",',
                '  "write": "one load job from Parquet, WRITE_EMPTY (no DML)"',
                "}",
            ],
        },
        "publish when the stored bytes cannot be measured": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                "bigquery-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate: storage-lifetime could not be measured; hosted '
                    'publication fails closed until it can be.", "status": "failed"}'
                ),
            ],
        },
        "publish when the load fails": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.get('dpl_bigquery_publications/example-dataset.observations@01"
                    "23456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "bigquery-1.get_table('example-project-1.example_dataset.observations__0123"
                    "456789ab')"
                ),
                "import_module('pyarrow')",
                "import_module('pyarrow.parquet')",
                "pyarrow.array(['AAA', 'AAA', 'BBB', 'BBB', 'CCC'], type=string())",
                "pyarrow.array([2020, 2021, 2020, 2021, 2020], type=int64())",
                "pyarrow.array([1.5, 2.5, None, 4.0, -0.5], type=float64())",
                "pyarrow.Table.from_arrays(3, names=['geo', 'year', 'value'])",
                (
                    "pyarrow.parquet.write_table(Table(names=['geo', 'year', 'value']), "
                    "compression='zstd')"
                ),
                (
                    "bigquery-1.load_table_from_file(<193 bytes of stand-in Parquet, sha256 "
                    "7b7026dc5ba62f0a56b6ff8e25bcc759f1093a0a1e29409095545c477228a564>, "
                    "'example-project-1.example_dataset.observations__0123456789ab', "
                    "job_config=LoadJobConfig(source_format='PARQUET', "
                    "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
                    "schema=[SchemaField('geo', 'STRING', mode='REQUIRED'), "
                    "SchemaField('year', 'INT64', mode='REQUIRED'), SchemaField('value', "
                    "'FLOAT64', mode='NULLABLE')], labels={'dpl': 'data-platform-lab', "
                    "'dpl-dataset': 'example-dataset-observations', 'dpl-parquet': "
                    "'0123456789ab'}), location='US', rewind=True)"
                ),
                "bigquery-1.close()",
                "firestore-2.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the request was rejected as invalid", "error": "load '
                    "table failed: the request was rejected as invalid (HTTP 400, reason "
                    'invalid).", "http_status": 400, "operation": "load table", '
                    '"reason": "invalid", "status": "failed"}'
                ),
            ],
        },
        "publish without a resolver": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [],
            "exit": (
                "raised RuntimeError: No source resolver is installed; the data-platform-lab "
                "entry point installs one."
            ),
            "stdout": [],
        },
        "publish with a refused pin": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "Expected a complete SHA-256.", "status": "failed"}',
            ],
        },
        "verify with a missing catalogue setting": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Missing settings for the research catalogue.", '
                    '"invalid": [], "missing": ["DPL_RESEARCH_BUCKET"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "publish of a column BigQuery cannot hold": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                ('{"error": "No BigQuery mapping for column value (BLOB).", "status": "failed"}'),
            ],
        },
        "publish of duplicate keys": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The source has duplicate keys.", "status": "failed"}',
            ],
        },
        "publish with no provider registered": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                "bigquery-1.list_tables('example-project-1.example_dataset')",
                (
                    "bigquery-1.list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, "
                    "0, tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
                    "max_results=10001)"
                ),
                "bigquery-1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'bigquery' in measurements.\"",
            "stdout": [],
        },
    },
    "bigquery_arguments": {
        "no command": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab bigquery [-h] "
                    "{inspect,query-plan,query,publish,verify,publications} ..."
                ),
                "data-platform-lab bigquery: error: the following arguments are required: command",
            ],
        },
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab bigquery [-h] "
                    "{inspect,query-plan,query,publish,verify,publications} ..."
                ),
                "",
                "positional arguments:",
                "  {inspect,query-plan,query,publish,verify,publications}",
                "    inspect             Dataset metadata, tables and schemas.",
                "    query-plan          Dry run: statement type and byte estimate.",
                "    query               Run one read-only SELECT under the byte ceiling.",
                (
                    "    publish             Plan, or with --apply load, verify and accept, "
                    "one pinned table."
                ),
                "    verify              Re-verify an accepted publication (read-only).",
                (
                    "    publications        Accepted publications and whether each table "
                    "still exists."
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "inspect help": {
            "argv": [
                "inspect",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab bigquery inspect [-h] [--schemas] [--output OUTPUT]",
                "",
                "options:",
                "  -h, --help       show this help message and exit",
                "  --schemas        Include each table's columns.",
                "  --output OUTPUT",
            ],
        },
        "query-plan help": {
            "argv": [
                "query-plan",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab bigquery query-plan [-h] --sql SQL [--params PARAMS]",
                "",
                "options:",
                "  -h, --help       show this help message and exit",
                "  --sql SQL",
                "  --params PARAMS  JSON array (?) or object (@name) of scalar values.",
            ],
        },
        "query help": {
            "argv": [
                "query",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab bigquery query [-h] --sql SQL [--params PARAMS] "
                    "[--max-rows MAX_ROWS] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help           show this help message and exit",
                "  --sql SQL",
                "  --params PARAMS      JSON array (?) or object (@name) of scalar values.",
                "  --max-rows MAX_ROWS",
                "  --output OUTPUT",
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
                    "usage: data-platform-lab bigquery publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --apply               Write. Without it, print the plan (no credentials).",
                "  --essential           Allowed at 95% of a quota (still not above).",
                "  --receipt RECEIPT",
            ],
        },
        "verify help": {
            "argv": [
                "verify",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab bigquery verify [-h] --dataset DATASET --catalog "
                    "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --output OUTPUT",
            ],
        },
        "publications help": {
            "argv": [
                "publications",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab bigquery publications [-h] [--output OUTPUT]",
                "",
                "options:",
                "  -h, --help       show this help message and exit",
                "  --output OUTPUT",
            ],
        },
        "query without SQL": {
            "argv": [
                "query",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab bigquery query [-h] --sql SQL [--params PARAMS] "
                    "[--max-rows MAX_ROWS] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab bigquery query: error: the following arguments are "
                    "required: --sql"
                ),
            ],
        },
        "publish without pins": {
            "argv": [
                "publish",
                "--apply",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab bigquery publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT]"
                ),
                (
                    "data-platform-lab bigquery publish: error: the following arguments are "
                    "required: --dataset, --catalog, --parquet"
                ),
            ],
        },
        "publish with an unknown backend": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--backend",
                "s3",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab bigquery publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT]"
                ),
                (
                    "data-platform-lab bigquery publish: error: argument --backend: invalid "
                    "choice: 's3' (choose from r2, cache)"
                ),
            ],
        },
        "query with rows that are not a number": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "x",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab bigquery query [-h] --sql SQL [--params PARAMS] "
                    "[--max-rows MAX_ROWS] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab bigquery query: error: argument --max-rows: invalid int "
                    "value: 'x'"
                ),
            ],
        },
    },
    "firestore_reads": {
        "inspect an empty database": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-1.collections()",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "collections": [],',
                '  "database": "(default)",',
                '  "metadata": {',
                '    "database": "(default)",',
                '    "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '    "edition": "STANDARD",',
                '    "free_tier": true,',
                '    "location": "nam5",',
                '    "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '    "type": "FIRESTORE_NATIVE",',
                '    "warnings": []',
                "  },",
                '  "project": "example-project-1",',
                '  "publications": [],',
                '  "status": "inspected",',
                '  "warnings": []',
                "}",
            ],
        },
        "inspect with counts into a file": {
            "argv": [
                "inspect",
                "--counts",
                "--output",
                "<root>/inspect.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-1.collections()",
                "firestore-1.count('dpl_contracts', filters=[])",
                "firestore-1.count('dpl_publications', filters=[])",
                "firestore-1.count('example_items', filters=[])",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "collections": [',
                "    {",
                '      "collection": "dpl_contracts",',
                '      "documents": 1',
                "    },",
                "    {",
                '      "collection": "dpl_publications",',
                '      "documents": 1',
                "    },",
                "    {",
                '      "collection": "example_items",',
                '      "documents": 5',
                "    }",
                "  ],",
                '  "database": "(default)",',
                '  "metadata": {',
                '    "database": "(default)",',
                '    "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '    "edition": "STANDARD",',
                '    "free_tier": true,',
                '    "location": "nam5",',
                '    "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '    "type": "FIRESTORE_NATIVE",',
                '    "warnings": []',
                "  },",
                '  "project": "example-project-1",',
                '  "publications": [',
                "    {",
                (
                    '      "_id": '
                    '"example-dataset.items@0123456789abcdef0123456789abcdef0123456789abcdef01'
                    '23456789abcdef",'
                ),
                '      "accepted_at": "2026-12-06T12:00:00+00:00",',
                '      "collection": "items__0123456789ab",',
                '      "estimated_storage_bytes": 2048',
                "    }",
                "  ],",
                '  "status": "inspected",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "inspect.json": [
                    "{",
                    '  "billing": "disabled",',
                    '  "collections": [',
                    "    {",
                    '      "collection": "dpl_contracts",',
                    '      "documents": 1',
                    "    },",
                    "    {",
                    '      "collection": "dpl_publications",',
                    '      "documents": 1',
                    "    },",
                    "    {",
                    '      "collection": "example_items",',
                    '      "documents": 5',
                    "    }",
                    "  ],",
                    '  "database": "(default)",',
                    '  "metadata": {',
                    '    "database": "(default)",',
                    '    "delete_protection": "DELETE_PROTECTION_ENABLED",',
                    '    "edition": "STANDARD",',
                    '    "free_tier": true,',
                    '    "location": "nam5",',
                    '    "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                    '    "type": "FIRESTORE_NATIVE",',
                    '    "warnings": []',
                    "  },",
                    '  "project": "example-project-1",',
                    '  "publications": [',
                    "    {",
                    (
                        '      "_id": '
                        '"example-dataset.items@0123456789abcdef0123456789abcdef0123456789abcd'
                        'ef0123456789abcdef",'
                    ),
                    '      "accepted_at": "2026-12-06T12:00:00+00:00",',
                    '      "collection": "items__0123456789ab",',
                    '      "estimated_storage_bytes": 2048',
                    "    }",
                    "  ],",
                    '  "status": "inspected",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "query a first page": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "n",
                ">=",
                "1",
                "--order-by",
                "n",
                "--limit",
                "2",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-2.query('example_items', filters=[FieldFilter('n', '>=', 1)], "
                    "order_by=('n', 'ASCENDING'), limit=2, after=None)"
                ),
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [',
                "    {",
                '      "data": {',
                '        "kind": "odd",',
                '        "n": 1,',
                '        "seen": "2026-12-02",',
                '        "tags": [',
                '          "a",',
                '          "b"',
                "        ]",
                "      },",
                '      "id": "item-1"',
                "    },",
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 2,',
                '        "seen": "2026-12-03",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-2"',
                "    }",
                "  ],",
                '  "next_after": "item-2",',
                '  "project": "example-project-1",',
                '  "returned": 2,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query the next page": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "n",
                ">=",
                "1",
                "--order-by",
                "n",
                "--limit",
                "2",
                "--after",
                "item-2",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-3', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-3.get('example_items/item-2')",
                (
                    "firestore-3.query('example_items', filters=[FieldFilter('n', '>=', 1)], "
                    "order_by=('n', 'ASCENDING'), limit=2, after='item-2')"
                ),
                "firestore-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [',
                "    {",
                '      "data": {',
                '        "kind": "odd",',
                '        "n": 3,',
                '        "seen": "2026-12-04",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-3"',
                "    },",
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 4,',
                '        "seen": "2026-12-05",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-4"',
                "    }",
                "  ],",
                '  "next_after": "item-4",',
                '  "project": "example-project-1",',
                '  "returned": 2,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query the last page": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "n",
                ">=",
                "1",
                "--order-by",
                "n",
                "--limit",
                "2",
                "--after",
                "item-4",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-4', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-4.get('example_items/item-4')",
                (
                    "firestore-4.query('example_items', filters=[FieldFilter('n', '>=', 1)], "
                    "order_by=('n', 'ASCENDING'), limit=2, after='item-4')"
                ),
                "firestore-4.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [],',
                '  "next_after": null,',
                '  "project": "example-project-1",',
                '  "returned": 0,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query in descending order": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--order-by",
                "n",
                "--descending",
                "--limit",
                "3",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-5', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-5.query('example_items', filters=[], order_by=('n', "
                    "'DESCENDING'), limit=3, after=None)"
                ),
                "firestore-5.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [',
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 4,',
                '        "seen": "2026-12-05",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-4"',
                "    },",
                "    {",
                '      "data": {',
                '        "kind": "odd",',
                '        "n": 3,',
                '        "seen": "2026-12-04",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-3"',
                "    },",
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 2,',
                '        "seen": "2026-12-03",',
                '        "tags": [',
                '          "c"',
                "        ]",
                "      },",
                '      "id": "item-2"',
                "    }",
                "  ],",
                '  "next_after": "item-2",',
                '  "project": "example-project-1",',
                '  "returned": 3,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query with several filters": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "kind",
                "==",
                '"even"',
                "--where",
                "tags",
                "array-contains",
                '"a"',
                "--where",
                "n",
                "in",
                "[0, 1, 2]",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-6', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-6.query('example_items', filters=[FieldFilter('kind', '==', "
                    "'even'), FieldFilter('tags', 'array-contains', 'a'), FieldFilter('n', "
                    "'in', [0, 1, 2])], order_by=None, limit=20, after=None)"
                ),
                "firestore-6.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [',
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 0,',
                '        "seen": "2026-12-01",',
                '        "tags": [',
                '          "a",',
                '          "b"',
                "        ]",
                "      },",
                '      "id": "item-0"',
                "    }",
                "  ],",
                '  "next_after": null,',
                '  "project": "example-project-1",',
                '  "returned": 1,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query with no match": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "kind",
                "==",
                '"none"',
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-7', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-7.query('example_items', filters=[FieldFilter('kind', '==', "
                    "'none')], order_by=None, limit=20, after=None)"
                ),
                "firestore-7.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [],',
                '  "next_after": null,',
                '  "project": "example-project-1",',
                '  "returned": 0,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
        },
        "query an unknown operator": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "n",
                "LIKE",
                "1",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "--where operator must be one of !=, <, <=, ==, >, >=, '
                    'array-contains, array-contains-any, in, not-in.", "status": "failed"}'
                ),
            ],
        },
        "query with a value that is not JSON": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--where",
                "kind",
                "==",
                "even",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                ('{"error": "Expecting value: line 1 column 1 (char 0)", "status": "failed"}'),
            ],
        },
        "query with no documents allowed": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--limit",
                "0",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                '{"error": "--limit must be from 1 to 1000.", "status": "failed"}',
            ],
        },
        "query with too many documents allowed": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--limit",
                "1001",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 2,
            "stdout": [
                '{"error": "--limit must be from 1 to 1000.", "status": "failed"}',
            ],
        },
        "query after a document that does not exist": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--after",
                "item-9",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-8', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-8.get('example_items/item-9')",
                "firestore-8.close()",
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The pagination cursor names no document.", "status": "failed"}',
            ],
        },
        "query into a file": {
            "argv": [
                "query",
                "--collection",
                "example_items",
                "--limit",
                "1",
                "--output",
                "<root>/page.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-9', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-9.query('example_items', filters=[], order_by=None, limit=1, "
                    "after=None)"
                ),
                "firestore-9.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "database": "(default)",',
                '  "documents": [',
                "    {",
                '      "data": {',
                '        "kind": "even",',
                '        "n": 0,',
                '        "seen": "2026-12-01",',
                '        "tags": [',
                '          "a",',
                '          "b"',
                "        ]",
                "      },",
                '      "id": "item-0"',
                "    }",
                "  ],",
                '  "next_after": "item-0",',
                '  "project": "example-project-1",',
                '  "returned": 1,',
                '  "status": "queried",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "page.json": [
                    "{",
                    '  "billing": "disabled",',
                    '  "database": "(default)",',
                    '  "documents": [',
                    "    {",
                    '      "data": {',
                    '        "kind": "even",',
                    '        "n": 0,',
                    '        "seen": "2026-12-01",',
                    '        "tags": [',
                    '          "a",',
                    '          "b"',
                    "        ]",
                    "      },",
                    '      "id": "item-0"',
                    "    }",
                    "  ],",
                    '  "next_after": "item-0",',
                    '  "project": "example-project-1",',
                    '  "returned": 1,',
                    '  "status": "queried",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "query when Firestore refuses": {
            "argv": [
                "query",
                "--collection",
                "example_items",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('example_items', filters=[], order_by=None, limit=20, "
                    "after=None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "permission denied", "error": "query failed: '
                    'permission denied (HTTP 403, reason IAM_PERMISSION_DENIED).", '
                    '"http_status": 403, "operation": "query", "reason": '
                    '"IAM_PERMISSION_DENIED", "status": "failed"}'
                ),
            ],
        },
        "inspect with billing enabled": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "inspect with the billing state unknown": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-1.collections()",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "unknown",',
                '  "billing_error": {',
                '    "category": "permission denied",',
                (
                    '    "error": "read billing state failed: permission denied (HTTP 403, '
                    'reason IAM_PERMISSION_DENIED).",'
                ),
                '    "http_status": 403,',
                '    "operation": "read billing state",',
                '    "reason": "IAM_PERMISSION_DENIED"',
                "  },",
                '  "collections": [],',
                '  "database": "(default)",',
                '  "metadata": {',
                '    "database": "(default)",',
                '    "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '    "edition": "STANDARD",',
                '    "free_tier": true,',
                '    "location": "nam5",',
                '    "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '    "type": "FIRESTORE_NATIVE",',
                '    "warnings": []',
                "  },",
                '  "project": "example-project-1",',
                '  "publications": [],',
                '  "status": "inspected",',
                '  "warnings": [',
                '    "billing state unknown: hosted writes are refused until it can be read"',
                "  ]",
                "}",
            ],
        },
        "inspect with the database elsewhere": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-1.collections()",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The database\'s actual location differs from '
                    'FIRESTORE_LOCATION; refusing an ambiguous target.", "status": '
                    '"failed"}'
                ),
            ],
        },
    },
    "firestore_publication": {
        "publish plan": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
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
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "contract_version": 1,',
                '  "dataset_id": "example-dataset.observations",',
                '  "documents": 5,',
                '  "estimated_storage_bytes": 8139,',
                '  "estimated_writes": 7,',
                '  "example_id": "[\\"AAA\\",2020]",',
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                '  "next": "add --apply to write, verify and accept (needs credentials)",',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "schema_enforcement": "client: contract recorded in dpl_contracts",',
                '  "status": "planned"',
                "}",
            ],
        },
        "publish": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
                "--batch-size",
                "2",
                "--receipt",
                "<root>/receipts/firestore.json",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-1.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.get('dpl_contracts/observations__0123456789ab')",
                (
                    "firestore-1.create('dpl_contracts/observations__0123456789ab', "
                    "{'collection': 'observations__0123456789ab', 'schema_json': "
                    '\'{"additionalProperties":false,"bsonType":"object","properties":{'
                    '"_id":{"bsonType":"string"},"geo":{"bsonType":"string"},"valu'
                    'e":{"bsonType":["double","null"]},"year":{"bsonType":["int",'
                    '"long"]}},"required":["_id","geo","year","value"],"title":"'
                    "example-dataset.observations contract v1\"}', 'enforced_by': "
                    "'data-platform-lab'})"
                ),
                "firestore-1.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/03e4e0a31809aeb42329"
                    "c238c92200a8f1d76c1a78968ea1b0739a9015ef58c3', "
                    "'observations__0123456789ab/b466f189b341a2099d0cc952e7b7e770d05c02581b2e9c"
                    "b26975239338298e94'])"
                ),
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/166ad546fc95a2a51cab"
                    "e414b1ddc3ed8fd1e65021f43299a30c7a4a94f67a53', "
                    "'observations__0123456789ab/2b8a07ec5fc0315e2293f914196cebc4ca4e5cf5b3ff5a"
                    "6e32615523e0d644d9'])"
                ),
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/156f757b8d4c5a97b4f6"
                    "911be2c2b4807d7c67759da9a42339bc52e484f7f7c7'])"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-2.get('dpl_contracts/observations__0123456789ab')",
                "firestore-2.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-2.query('observations__0123456789ab', filters=[], "
                    "order_by=None, limit=6, after=None)"
                ),
                (
                    "firestore-1.create('dpl_publications/example-dataset.observations@01234567"
                    "89abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "{'estimated_storage_bytes': 8139, '_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef', 'dataset_id': 'example-dataset.observations', "
                    "'catalog_sha256': "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'parquet_sha256': "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "'content_sha256': "
                    "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                    "'collection': 'observations__0123456789ab', 'documents': 5, "
                    "'contract_version': 1, 'accepted_at': '2026-12-07T12:00:00+00:00'})"
                ),
                (
                    "firestore-2.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "collection": "observations__0123456789ab",',
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "contract_version": 1,',
                '  "database": "(default)",',
                '  "dataset_id": "example-dataset.observations",',
                '  "documents": 5,',
                '  "estimated_storage_bytes": 8139,',
                '  "estimated_writes": 7,',
                '  "example_id": "[\\"AAA\\",2020]",',
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "contract": "passed",',
                '    "count": "passed",',
                '    "ledger": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "ok",',
                '        "basis": "estimated",',
                '        "confirms_capacity": false,',
                '        "limit": 1073741824,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "estimate of platform-written data: 0 publication(s) '
                    "with a recorded estimate, plus ledgers and contracts (Cloud Monitoring "
                    "requires billing); plus this publication's estimate\","
                ),
                '        "metric": "storage",',
                '        "period": "instant",',
                '        "provider": "firestore",',
                '        "ratio": 8e-06,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": 8139.0',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 50000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-reads",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-writes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-deletes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                '        "method": "not read",',
                '        "metric": "outbound-transfer",',
                '        "period": "month",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": null',
                "      }",
                "    ],",
                '    "essential": false,',
                '    "large": false',
                "  },",
                '  "schema_enforcement": "client: contract recorded in dpl_contracts",',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "published",',
                '  "warnings": [],',
                '  "written": 5',
                "}",
            ],
            "files": {
                "receipts/firestore.json": [
                    "{",
                    '  "billing": "disabled",',
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "contract_version": 1,',
                    '  "database": "(default)",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "documents": 5,',
                    '  "estimated_storage_bytes": 8139,',
                    '  "estimated_writes": 7,',
                    '  "example_id": "[\\"AAA\\",2020]",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "contract": "passed",',
                    '    "count": "passed",',
                    '    "ledger": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "year"',
                    "  ],",
                    '  "large": false,',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "project": "example-project-1",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 1073741824,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "estimate of platform-written data: 0 '
                        "publication(s) with a recorded estimate, plus ledgers and contracts "
                        "(Cloud Monitoring requires billing); plus this publication's "
                        'estimate",'
                    ),
                    '        "metric": "storage",',
                    '        "period": "instant",',
                    '        "provider": "firestore",',
                    '        "ratio": 8e-06,',
                    '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 8139.0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "the operation requires billing, which is '
                        'disabled (blocked by policy)",'
                    ),
                    '        "metric": "document-reads",',
                    '        "period": "day-pacific",',
                    '        "provider": "firestore",',
                    '        "ratio": null,',
                    '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 20000,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "the operation requires billing, which is '
                        'disabled (blocked by policy)",'
                    ),
                    '        "metric": "document-writes",',
                    '        "period": "day-pacific",',
                    '        "provider": "firestore",',
                    '        "ratio": null,',
                    '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 20000,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    (
                        '        "method": "the operation requires billing, which is '
                        'disabled (blocked by policy)",'
                    ),
                    '        "metric": "document-deletes",',
                    '        "period": "day-pacific",',
                    '        "provider": "firestore",',
                    '        "ratio": null,',
                    '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '        "unit": "operations",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 10737418240,',
                    '        "measured_at": "2026-12-07T12:00:00Z",',
                    '        "method": "not read",',
                    '        "metric": "outbound-transfer",',
                    '        "period": "month",',
                    '        "provider": "firestore",',
                    '        "ratio": null,',
                    '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                    '        "unit": "bytes",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "schema_enforcement": "client: contract recorded in dpl_contracts",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "warnings": [],',
                    '  "written": 5',
                    "}",
                ],
            },
        },
        "verify": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--output",
                "<root>/verify.json",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-3', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-3.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-3.get('dpl_contracts/observations__0123456789ab')",
                "firestore-3.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-3.query('observations__0123456789ab', filters=[], "
                    "order_by=None, limit=6, after=None)"
                ),
                "firestore-3.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                '  "billing": "disabled",',
                '  "collection": "observations__0123456789ab",',
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "database": "(default)",',
                '  "documents": 5,',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "contract": "passed",',
                '    "count": "passed"',
                "  },",
                '  "project": "example-project-1",',
                '  "status": "verified",',
                '  "warnings": []',
                "}",
            ],
            "files": {
                "verify.json": [
                    "{",
                    '  "accepted_at": "2026-12-07T12:00:00+00:00",',
                    '  "billing": "disabled",',
                    '  "collection": "observations__0123456789ab",',
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "database": "(default)",',
                    '  "documents": 5,',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "contract": "passed",',
                    '    "count": "passed"',
                    "  },",
                    '  "project": "example-project-1",',
                    '  "status": "verified",',
                    '  "warnings": []',
                    "}",
                ],
            },
        },
        "publish again": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-4', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-4.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-4.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-4.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-4.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                (
                    "open Firestore client('firestore-5', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-5.get('dpl_contracts/observations__0123456789ab')",
                "firestore-5.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-5.query('observations__0123456789ab', filters=[], "
                    "order_by=None, limit=6, after=None)"
                ),
                "firestore-4.close()",
                "firestore-5.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "collection": "observations__0123456789ab",',
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "contract_version": 1,',
                '  "database": "(default)",',
                '  "dataset_id": "example-dataset.observations",',
                '  "documents": 5,',
                '  "estimated_storage_bytes": 8139,',
                '  "estimated_writes": 7,',
                '  "example_id": "[\\"AAA\\",2020]",',
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "contract": "passed",',
                '    "count": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "ok",',
                '        "basis": "estimated",',
                '        "confirms_capacity": false,',
                '        "limit": 1073741824,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "estimate of platform-written data: 1 publication(s) '
                    "with a recorded estimate, plus ledgers and contracts (Cloud Monitoring "
                    "requires billing); plus this publication's estimate\","
                ),
                '        "metric": "storage",',
                '        "period": "instant",',
                '        "provider": "firestore",',
                '        "ratio": 2.2e-05,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": 23498.0',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 50000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-reads",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-writes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "the operation requires billing, which is disabled '
                    '(blocked by policy)",'
                ),
                '        "metric": "document-deletes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": null',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                '        "method": "not read",',
                '        "metric": "outbound-transfer",',
                '        "period": "month",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": null',
                "      }",
                "    ],",
                '    "essential": false,',
                '    "large": false',
                "  },",
                '  "schema_enforcement": "client: contract recorded in dpl_contracts",',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "reused",',
                '  "warnings": [],',
                '  "written": 0',
                "}",
            ],
        },
        "inspect after publishing": {
            "argv": [
                "inspect",
                "--counts",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open Firestore client('firestore-6', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-6.collections()",
                "firestore-6.count('dpl_contracts', filters=[])",
                "firestore-6.count('dpl_publications', filters=[])",
                "firestore-6.count('observations__0123456789ab', filters=[])",
                (
                    "rest('GET', "
                    "'https://firestore.googleapis.com/v1/projects/example-project-1/databases/"
                    "(default)', None)"
                ),
                (
                    "firestore-6.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "firestore-6.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                '  "collections": [',
                "    {",
                '      "collection": "dpl_contracts",',
                '      "documents": 1',
                "    },",
                "    {",
                '      "collection": "dpl_publications",',
                '      "documents": 1',
                "    },",
                "    {",
                '      "collection": "observations__0123456789ab",',
                '      "documents": 5',
                "    }",
                "  ],",
                '  "database": "(default)",',
                '  "metadata": {',
                '    "database": "(default)",',
                '    "delete_protection": "DELETE_PROTECTION_ENABLED",',
                '    "edition": "STANDARD",',
                '    "free_tier": true,',
                '    "location": "nam5",',
                '    "point_in_time_recovery": "POINT_IN_TIME_RECOVERY_DISABLED",',
                '    "type": "FIRESTORE_NATIVE",',
                '    "warnings": []',
                "  },",
                '  "project": "example-project-1",',
                '  "publications": [',
                "    {",
                (
                    '      "_id": '
                    '"example-dataset.observations@0123456789abcdef0123456789abcdef0123456789a'
                    'bcdef0123456789abcdef",'
                ),
                '      "accepted_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '      "collection": "observations__0123456789ab",',
                (
                    '      "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '      "contract_version": 1,',
                '      "dataset_id": "example-dataset.observations",',
                '      "documents": 5,',
                '      "estimated_storage_bytes": 8139,',
                (
                    '      "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"'
                ),
                "    }",
                "  ],",
                '  "status": "inspected",',
                '  "warnings": []',
                "}",
            ],
        },
        "verify with other content in the ledger": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-7', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-7.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-7.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The ledger records different content for these pins.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish with another collection in the ledger": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-8', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-8.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-8.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-8.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-8.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-8.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The ledger records different content for this Parquet '
                    'pin.", "status": "failed"}'
                ),
            ],
        },
        "verify without a publication": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.close()",
            ],
            "exit": 4,
            "stdout": [
                ('{"error": "No accepted publication exists for these pins.", "status": "failed"}'),
            ],
        },
        "publish with a batch size of 0": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--batch-size",
                "0",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                '{"error": "--batch-size must be from 1 to 500.", "status": "failed"}',
            ],
        },
        "publish with a batch size of 501": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--batch-size",
                "501",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                '{"error": "--batch-size must be from 1 to 500.", "status": "failed"}',
            ],
        },
        "publish with billing enabled": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Billing is enabled on the project but '
                    "GCP_ALLOW_BILLING=false: hosted operations stop. Investigate the "
                    'discrepancy; the platform never changes billing settings.", "status": '
                    '"failed"}'
                ),
            ],
        },
        "publish with billing unknown": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The project\'s billing state could not be established; '
                    'hosted writes fail closed until it can be read.", "status": "failed"}'
                ),
            ],
        },
        "publish near the storage quota": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (stop-non-essential).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "essential publish near the storage quota": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
                "--essential",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.get('dpl_contracts/observations__0123456789ab')",
                (
                    "firestore-1.create('dpl_contracts/observations__0123456789ab', "
                    "{'collection': 'observations__0123456789ab', 'schema_json': "
                    '\'{"additionalProperties":false,"bsonType":"object","properties":{'
                    '"_id":{"bsonType":"string"},"geo":{"bsonType":"string"},"valu'
                    'e":{"bsonType":["double","null"]},"year":{"bsonType":["int",'
                    '"long"]}},"required":["_id","geo","year","value"],"title":"'
                    "example-dataset.observations contract v1\"}', 'enforced_by': "
                    "'data-platform-lab'})"
                ),
                "firestore-1.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/03e4e0a31809aeb42329"
                    "c238c92200a8f1d76c1a78968ea1b0739a9015ef58c3', "
                    "'observations__0123456789ab/b466f189b341a2099d0cc952e7b7e770d05c02581b2e9c"
                    "b26975239338298e94', "
                    "'observations__0123456789ab/166ad546fc95a2a51cabe414b1ddc3ed8fd1e65021f432"
                    "99a30c7a4a94f67a53', "
                    "'observations__0123456789ab/2b8a07ec5fc0315e2293f914196cebc4ca4e5cf5b3ff5a"
                    "6e32615523e0d644d9', "
                    "'observations__0123456789ab/156f757b8d4c5a97b4f6911be2c2b4807d7c67759da9a4"
                    "2339bc52e484f7f7c7'])"
                ),
                (
                    "open Firestore client('firestore-2', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                "firestore-2.get('dpl_contracts/observations__0123456789ab')",
                "firestore-2.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-2.query('observations__0123456789ab', filters=[], "
                    "order_by=None, limit=6, after=None)"
                ),
                (
                    "firestore-1.create('dpl_publications/example-dataset.observations@01234567"
                    "89abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "{'estimated_storage_bytes': 8139, '_id': "
                    "'example-dataset.observations@0123456789abcdef0123456789abcdef0123456789ab"
                    "cdef0123456789abcdef', 'dataset_id': 'example-dataset.observations', "
                    "'catalog_sha256': "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'parquet_sha256': "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "'content_sha256': "
                    "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                    "'collection': 'observations__0123456789ab', 'documents': 5, "
                    "'contract_version': 1, 'accepted_at': '2026-12-07T12:00:00+00:00'})"
                ),
                (
                    "firestore-2.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.close()",
                "firestore-2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "billing": "disabled",',
                (
                    '  "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                '  "collection": "observations__0123456789ab",',
                (
                    '  "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '  "contract_version": 1,',
                '  "database": "(default)",',
                '  "dataset_id": "example-dataset.observations",',
                '  "documents": 5,',
                '  "estimated_storage_bytes": 8139,',
                '  "estimated_writes": 7,',
                '  "example_id": "[\\"AAA\\",2020]",',
                '  "finished_at": "2026-12-07T12:00:00+00:00",',
                '  "gates": {',
                '    "content-sha256": "passed",',
                '    "contract": "passed",',
                '    "count": "passed",',
                '    "ledger": "passed"',
                "  },",
                '  "key": [',
                '    "geo",',
                '    "year"',
                "  ],",
                '  "large": false,',
                (
                    '  "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '  "project": "example-project-1",',
                '  "quota_gate": {',
                '    "action": "ok",',
                '    "assessments": [',
                "      {",
                '        "action": "stop-non-essential",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 1073741824,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "Cloud Monitoring data_and_index_storage_bytes, '
                    "latest sample; plus this publication's estimate\","
                ),
                '        "metric": "storage",',
                '        "period": "instant",',
                '        "provider": "firestore",',
                '        "ratio": 0.970008,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": 1041537708.28',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 50000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "Cloud Monitoring read_ops_count since '
                    '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                ),
                '        "metric": "document-reads",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": 0.003,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": 150.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "Cloud Monitoring write_ops_count since '
                    "2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes; plus "
                    "this publication's writes\","
                ),
                '        "metric": "document-writes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": 0.00095,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": 19.0',
                "      },",
                "      {",
                '        "action": "ok",',
                '        "basis": "lower-bound",',
                '        "confirms_capacity": false,',
                '        "limit": 20000,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                (
                    '        "method": "Cloud Monitoring delete_ops_count since '
                    '2026-12-07T08:00:00Z (midnight Pacific); delayed by a few minutes",'
                ),
                '        "metric": "document-deletes",',
                '        "period": "day-pacific",',
                '        "provider": "firestore",',
                '        "ratio": 0.0,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "operations",',
                '        "used": 0',
                "      },",
                "      {",
                '        "action": "unknown",',
                '        "basis": null,',
                '        "confirms_capacity": false,',
                '        "limit": 10737418240,',
                '        "measured_at": "2026-12-07T12:00:00Z",',
                '        "method": "not read",',
                '        "metric": "outbound-transfer",',
                '        "period": "month",',
                '        "provider": "firestore",',
                '        "ratio": null,',
                '        "source": "https://firebase.google.com/docs/firestore/pricing",',
                '        "unit": "bytes",',
                '        "used": null',
                "      }",
                "    ],",
                '    "essential": true,',
                '    "large": false',
                "  },",
                '  "schema_enforcement": "client: contract recorded in dpl_contracts",',
                '  "started_at": "2026-12-07T12:00:00+00:00",',
                '  "status": "published",',
                '  "warnings": [],',
                '  "written": 5',
                "}",
            ],
        },
        "publish of a large table, measured by Cloud Monitoring": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (restrict-large).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish when the storage cannot be measured": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                "firestore-1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate: storage could not be measured; hosted '
                    'publication fails closed until it can be.", "status": "failed"}'
                ),
            ],
        },
        "publish when a batch fails": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
                "--batch-size",
                "2",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-1.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.get('dpl_publications/example-dataset.observations@0123456789a"
                    "bcdef0123456789abcdef0123456789abcdef0123456789abcdef')"
                ),
                "firestore-1.get('dpl_contracts/observations__0123456789ab')",
                (
                    "firestore-1.create('dpl_contracts/observations__0123456789ab', "
                    "{'collection': 'observations__0123456789ab', 'schema_json': "
                    '\'{"additionalProperties":false,"bsonType":"object","properties":{'
                    '"_id":{"bsonType":"string"},"geo":{"bsonType":"string"},"valu'
                    'e":{"bsonType":["double","null"]},"year":{"bsonType":["int",'
                    '"long"]}},"required":["_id","geo","year","value"],"title":"'
                    "example-dataset.observations contract v1\"}', 'enforced_by': "
                    "'data-platform-lab'})"
                ),
                "firestore-1.count('observations__0123456789ab', filters=[])",
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/03e4e0a31809aeb42329"
                    "c238c92200a8f1d76c1a78968ea1b0739a9015ef58c3', "
                    "'observations__0123456789ab/b466f189b341a2099d0cc952e7b7e770d05c02581b2e9c"
                    "b26975239338298e94'])"
                ),
                (
                    "firestore-1.batch.commit(['observations__0123456789ab/166ad546fc95a2a51cab"
                    "e414b1ddc3ed8fd1e65021f43299a30c7a4a94f67a53', "
                    "'observations__0123456789ab/2b8a07ec5fc0315e2293f914196cebc4ca4e5cf5b3ff5a"
                    "6e32615523e0d644d9'])"
                ),
                "firestore-1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"category": "the service is unavailable; 2 of 5 documents were '
                    "committed before the failure (each batch is atomic, the publication is "
                    'not; replay to converge)", "error": "batch write failed: the service '
                    "is unavailable; 2 of 5 documents were committed before the failure (each "
                    "batch is atomic, the publication is not; replay to converge) (HTTP "
                    '503).", "http_status": 503, "operation": "batch write", '
                    '"reason": null, "status": "failed"}'
                ),
            ],
        },
        "publish without a resolver": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [],
            "exit": (
                "raised RuntimeError: No source resolver is installed; the data-platform-lab "
                "entry point installs one."
            ),
            "stdout": [],
        },
        "verify with a refused pin": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "Expected a complete SHA-256.", "status": "failed"}',
            ],
        },
        "publish of duplicate keys": {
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
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The source has duplicate keys.", "status": "failed"}',
            ],
        },
        "publish with no provider registered": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['BIGQUERY_DATASET', 'BIGQUERY_LOCATION', "
                    "'BIGQUERY_MAX_BYTES_BILLED', 'BIGQUERY_MODE', 'FIRESTORE_DATABASE', "
                    "'FIRESTORE_LOCATION', 'GCP_ALLOW_BILLING', 'GCP_AUTH_MODE', "
                    "'GCP_SERVICE_ACCOUNT', 'GCP_WORKLOAD_IDENTITY_PROVIDER', "
                    "'GOOGLE_CLOUD_PROJECT', 'GOOGLE_CLOUD_PROJECT_NUMBER'], root=None)"
                ),
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fread_ops"
                    "_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=202"
                    "6-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fwrite_op"
                    "s_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=20"
                    "26-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fdocument%2Fdelete_o"
                    "ps_count%22&interval.startTime=2026-12-07T08%3A00%3A00Z&interval.endTime=2"
                    "026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "rest('GET', "
                    "'https://monitoring.googleapis.com/v3/projects/example-project-1/timeSerie"
                    "s?filter=metric.type+%3D+%22firestore.googleapis.com%2Fstorage%2Fdata_and_"
                    "index_storage_bytes%22&interval.startTime=2026-12-05T12%3A00%3A00Z&interva"
                    "l.endTime=2026-12-07T12%3A00%3A00Z&view=FULL', None)"
                ),
                (
                    "open Firestore client('firestore-1', project='example-project-1', "
                    "database='(default)', location='nam5', credential='user')"
                ),
                (
                    "firestore-1.query('dpl_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                (
                    "firestore-1.query('dpl_contracts', filters=[], order_by=None, limit=1000, "
                    "after=None)"
                ),
                (
                    "firestore-1.query('dpl_bigquery_publications', filters=[], order_by=None, "
                    "limit=1000, after=None)"
                ),
                "firestore-1.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'firestore' in measurements.\"",
            "stdout": [],
        },
    },
    "firestore_arguments": {
        "no command": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab firestore [-h] {inspect,query,publish,verify} ...",
                "data-platform-lab firestore: error: the following arguments are required: command",
            ],
        },
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab firestore [-h] {inspect,query,publish,verify} ...",
                "",
                "positional arguments:",
                "  {inspect,query,publish,verify}",
                "    inspect             Database metadata, collections, publications.",
                "    query               One bounded, filtered, ordered page.",
                (
                    "    publish             Plan, or with --apply write, verify and accept, "
                    "one pinned table."
                ),
                "    verify              Re-verify an accepted publication (read-only).",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "inspect help": {
            "argv": [
                "inspect",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab firestore inspect [-h] [--counts] [--output OUTPUT]",
                "",
                "options:",
                "  -h, --help       show this help message and exit",
                (
                    "  --counts         Count documents per collection (one read per 1,000 "
                    "index entries each)."
                ),
                "  --output OUTPUT",
            ],
        },
        "query help": {
            "argv": [
                "query",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab firestore query [-h] --collection COLLECTION "
                    "[--where FIELD OP JSON] [--order-by ORDER_BY] [--descending] [--limit "
                    "LIMIT] [--after AFTER] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --collection COLLECTION",
                "  --where FIELD OP JSON",
                "  --order-by ORDER_BY",
                "  --descending",
                "  --limit LIMIT",
                "  --after AFTER         The last document ID of the previous page.",
                "  --output OUTPUT",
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
                    "usage: data-platform-lab firestore publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT] [--batch-size "
                    "BATCH_SIZE]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --apply               Write. Without it, print the plan (no credentials).",
                "  --essential           Allowed at 95% of a quota (still not above).",
                "  --receipt RECEIPT",
                "  --batch-size BATCH_SIZE",
            ],
        },
        "verify help": {
            "argv": [
                "verify",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab firestore verify [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --output OUTPUT",
            ],
        },
        "query without a collection": {
            "argv": [
                "query",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab firestore query [-h] --collection COLLECTION "
                    "[--where FIELD OP JSON] [--order-by ORDER_BY] [--descending] [--limit "
                    "LIMIT] [--after AFTER] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab firestore query: error: the following arguments are "
                    "required: --collection"
                ),
            ],
        },
        "query with an incomplete filter": {
            "argv": [
                "query",
                "--collection",
                "c",
                "--where",
                "n",
                "==",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab firestore query [-h] --collection COLLECTION "
                    "[--where FIELD OP JSON] [--order-by ORDER_BY] [--descending] [--limit "
                    "LIMIT] [--after AFTER] [--output OUTPUT]"
                ),
                "data-platform-lab firestore query: error: argument --where: expected 3 arguments",
            ],
        },
        "publish with a batch size that is not a number": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--batch-size",
                "many",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab firestore publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT] [--batch-size "
                    "BATCH_SIZE]"
                ),
                (
                    "data-platform-lab firestore publish: error: argument --batch-size: "
                    "invalid int value: 'many'"
                ),
            ],
        },
    },
    "quota_gate": {
        "unknown required figure": (
            "raised Rejected: Quota gate: storage could not be measured; hosted publication "
            "fails closed until it can be."
        ),
        "unknown figure not required": {
            "essential": False,
            "large": False,
            "assessments": [
                {
                    "provider": "firestore",
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": "requires billing",
                    "measured_at": "t",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-writes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-deletes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "outbound-transfer",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
            ],
            "action": "ok",
        },
        "near the allowance": (
            "raised Rejected: Quota gate refused the publication (stop-non-essential)."
        ),
        "near the allowance, essential": {
            "essential": True,
            "large": False,
            "assessments": [
                {
                    "provider": "bigquery",
                    "metric": "storage-lifetime",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "lifetime",
                    "used": 10307921510.4,
                    "basis": "measured",
                    "ratio": 0.96,
                    "action": "stop-non-essential",
                    "confirms_capacity": False,
                    "method": "m",
                    "measured_at": "t",
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                },
                {
                    "provider": "bigquery",
                    "metric": "query-bytes",
                    "limit": 1099511627776,
                    "unit": "bytes",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                },
            ],
            "action": "ok",
        },
        "near the allowance, large": (
            "raised Rejected: Quota gate refused the publication (restrict-large)."
        ),
        "small": {
            "essential": False,
            "large": False,
            "assessments": [
                {
                    "provider": "bigquery",
                    "metric": "storage-lifetime",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "lifetime",
                    "used": 1.0,
                    "basis": "lower-bound",
                    "ratio": 0.0,
                    "action": "ok",
                    "confirms_capacity": False,
                    "method": "m",
                    "measured_at": "t",
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                },
                {
                    "provider": "bigquery",
                    "metric": "query-bytes",
                    "limit": 1099511627776,
                    "unit": "bytes",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                },
            ],
            "action": "ok",
        },
        "small, large": "raised Rejected: Quota gate refused the publication (restrict-large).",
        "small, essential and large": (
            "raised Rejected: Quota gate refused the publication (restrict-large)."
        ),
        "half, an unknown daily figure": {
            "essential": False,
            "large": False,
            "assessments": [
                {
                    "provider": "firestore",
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "used": 536870912.0,
                    "basis": "estimated",
                    "ratio": 0.5,
                    "action": "ok",
                    "confirms_capacity": False,
                    "method": "m",
                    "measured_at": "t",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-writes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": "unknown",
                    "measured_at": "t",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "document-deletes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
                {
                    "provider": "firestore",
                    "metric": "outbound-transfer",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
            ],
            "action": "ok",
        },
        "half, an unknown required daily figure": (
            "raised Rejected: Quota gate: document-writes could not be measured; hosted "
            "publication fails closed until it can be."
        ),
        "another provider's figures": (
            "raised Rejected: Quota gate: storage could not be measured; hosted publication "
            "fails closed until it can be."
        ),
        "no provider registered": (
            "raised KeyError: \"Unknown provider 'bigquery' in measurements.\""
        ),
    },
    "runtime": {
        "configuration": {
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Missing Google Cloud settings.", "invalid": [], '
                    '"missing": ["GOOGLE_CLOUD_PROJECT"], "status": "failed"}'
                ),
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "Google Cloud": {
            "exit": 3,
            "stdout": [
                (
                    '{"category": "permission denied", "error": "read table failed: '
                    'permission denied (HTTP 403, reason accessDenied).", "http_status": '
                    '403, "operation": "read table", "reason": "accessDenied", '
                    '"status": "failed"}'
                ),
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "policy": {
            "exit": 4,
            "stdout": [
                '{"error": "Refused by policy.", "status": "failed"}',
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "rejected": {
            "exit": 4,
            "stdout": [
                ('{"error": "Quota gate refused the publication (stop).", "status": "failed"}'),
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "publication": {
            "exit": 4,
            "stdout": [
                '{"error": "Expected a complete SHA-256.", "status": "failed"}',
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "value": {
            "exit": 2,
            "stdout": [
                '{"error": "--limit must be from 1 to 1000.", "status": "failed"}',
            ],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "another exception": {
            "exit": "raised KeyError: \"Unknown provider 'bigquery' in measurements.\"",
            "stdout": [],
            "closed": [
                "closed",
                "closed",
            ],
        },
        "success": [
            "done",
        ],
        "fail": {
            "exit": 3,
            "stdout": [
                '{"a": [1], "error": "x", "status": "failed", "when": "2026-12-07"}',
            ],
        },
        "default hooks": {
            "loader": None,
            "request_factory": True,
            "transport_factory": True,
            "bigquery_client": True,
            "firestore_client": True,
            "bigquery_module": None,
            "firestore_module": None,
            "fields": [
                "loader",
                "request_factory",
                "transport_factory",
                "bigquery_client",
                "firestore_client",
                "bigquery_module",
                "firestore_module",
            ],
            "frozen": True,
        },
        "session": {
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
                (
                    "open BigQuery client('bigquery-1', project='example-project-1', "
                    "dataset='example_dataset', location='US', mode='sandbox', "
                    "max_bytes_billed=10485760, credential='user')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', QueryJobConfig(dry_run=True, "
                    "use_query_cache=False, maximum_bytes_billed=10485760, "
                    "query_parameters=[], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
                    "'dry-run'}), location='US')"
                ),
                (
                    "bigquery-1.query('SELECT 1 AS health_check', "
                    "QueryJobConfig(dry_run=False, use_query_cache=False, "
                    "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
                    "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
                ),
                "job-2.result(timeout=120.0, max_results=2)",
                "bigquery-1.close()",
            ],
            "billing": [
                {
                    "billing": "disabled",
                },
                [],
                [],
                True,
            ],
            "write": "allowed",
            "fields": [
                "project",
                "hooks",
                "adc",
                "transport",
                "_billing",
                "_adapters",
            ],
        },
        "session with the billing state unknown": {
            "calls": [
                (
                    "google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platfor"
                    "m'], quota_project_id='example-project-1')"
                ),
                (
                    "open transport({'credential_kind': 'user', 'principal': None, "
                    "'quota_project': 'example-project-1'})"
                ),
                (
                    "rest('GET', "
                    "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billing"
                    "Info', None)"
                ),
            ],
            "write": (
                "raised BillingPolicyError: The project's billing state could not be "
                "established; hosted writes fail closed until it can be read."
            ),
            "read": [
                "billing state unknown: hosted writes are refused until it can be read",
            ],
        },
    },
    "constants": {
        "SERVICES": (
            "bigquery",
            "firestore",
        ),
        "exit codes": [
            2,
            3,
            4,
        ],
        "parameters": [
            None,
            [
                1,
                2.5,
                True,
                "x",
            ],
            {
                "a": 1,
            },
            {},
            [],
        ],
        "rows": [
            [
                1,
                2.5,
                True,
                "x",
                "None",
                "2026-12-07",
                "1.5",
                "b'\\x00'",
            ],
        ],
        "filters": [
            [],
            [
                (
                    "n",
                    ">=",
                    1,
                ),
                (
                    "tags",
                    "array-contains-any",
                    [
                        "a",
                        "b",
                    ],
                ),
            ],
        ],
        "now": "UTC",
    },
}


CLI_MODULES = SimpleNamespace(
    cli=connectors_google_cli,
    runtime=connectors_google_runtime,
    support=connectors_cli_support,
    auth=google_auth,
    bigquery=google_bigquery,
    firestore=google_firestore,
    capabilities=google_capabilities,
    publication=google_publication,
    documents=document_publication,
    settings=google_settings,
    model=core_providers,
    tables=core_tables,
    errors=core_errors,
)
"""This package's modules, in the roles the scenarios give the lab's."""
CLI_CASES = [(scenario, case) for scenario, cases in CLI_FROZEN.items() for case in cases]
LAB_CACHE = Path.home() / ".cache/data-platform-lab/research"
"""The lab's research cache: what the lab's root sets ``DEFAULT_CACHE`` to."""


@pytest.fixture(scope="module")
def cli_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once on this package's modules in lab mode; all is restored afterwards.

    Lab mode sets ``DEFAULT_CACHE`` to the lab's research cache, as the lab's root does.
    ``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does.
    """
    root = tmp_path_factory.mktemp("cli")
    saved = provider_registry.REGISTRATIONS, provider_registry._registered
    cache = connectors_cli_support.DEFAULT_CACHE

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    connectors_cli_support.DEFAULT_CACHE = LAB_CACHE
    try:
        return {
            name: run(CLI_MODULES, root / name, register) for name, run in CLI_SCENARIOS.items()
        }
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved
        connectors_cli_support.DEFAULT_CACHE = cache


@pytest.mark.parametrize(("scenario", "case"), CLI_CASES)
def test_cli_calls_output_and_exit_codes_are_frozen(
    cli_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert cli_reports[scenario][case] == CLI_FROZEN[scenario][case]


def test_every_cli_case_is_frozen(cli_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: list(cases) for name, cases in cli_reports.items()} == {
        name: list(cases) for name, cases in CLI_FROZEN.items()
    }


def test_the_registry_and_the_cache_are_restored(cli_reports: dict[str, dict[str, Any]]) -> None:
    neutral = Path.home() / ".cache/data-platform-connectors/sources"
    assert neutral == connectors_cli_support.DEFAULT_CACHE
    assert provider_registry.REGISTRATIONS.name != "test providers"


def test_no_secret_or_token_is_frozen() -> None:
    """No raw error message, access token, home directory or scratch directory was frozen."""
    text = repr(CLI_FROZEN)
    for value in (SECRET, TOKEN, str(Path.home()), Path.home().as_posix()):
        assert value not in text


def test_the_scenario_providers_are_the_documented_profiles() -> None:
    """The assessments and capability reports above were built over the documented profiles."""
    assert bigquery_provider(core_providers) == documented_providers.BIGQUERY
    assert firestore_provider(core_providers) == documented_providers.FIRESTORE


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
