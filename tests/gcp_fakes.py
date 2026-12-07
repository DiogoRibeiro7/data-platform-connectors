"""Google Cloud identifiers and in-memory stand-ins shared by the Google tests.

Every identifier is an obvious placeholder: no real project, project number, service account,
workload identity pool or location. The stand-ins for google-auth, the Google REST APIs and
google-cloud-bigquery and google-cloud-firestore implement only what the adapters call, record
every request, and never need credentials or the Google libraries.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

TOKEN = "ya29.fake-access-token-never-printed"
PROJECT = "example-project-1"
NUMBER = "123456789012"
SERVICE_ACCOUNT = f"example-ci@{PROJECT}.iam.gserviceaccount.com"
PROVIDER = (
    f"projects/{NUMBER}/locations/global/workloadIdentityPools/example-pool"
    "/providers/example-provider"
)

ENVIRON = {
    "GOOGLE_CLOUD_PROJECT": PROJECT,
    "GOOGLE_CLOUD_PROJECT_NUMBER": NUMBER,
    "GCP_AUTH_MODE": "adc",
    "GCP_WORKLOAD_IDENTITY_PROVIDER": PROVIDER,
    "GCP_SERVICE_ACCOUNT": SERVICE_ACCOUNT,
    "BIGQUERY_DATASET": "example_dataset",
    "BIGQUERY_LOCATION": "US",
    "BIGQUERY_MODE": "sandbox",
    "BIGQUERY_MAX_BYTES_BILLED": "10485760",
    "FIRESTORE_DATABASE": "(default)",
    "FIRESTORE_LOCATION": "nam5",
    "GCP_ALLOW_BILLING": "false",
}


# Errors ---------------------------------------------------------------------------------


class GoogleAPICallError(Exception):
    """Shaped like google.api_core exceptions: ``code``, ``errors`` and ``reason``."""

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        errors: list[dict[str, object]] | None = None,
        reason: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.errors = errors or []
        self.reason = reason


def named_error(name: str, message: str, **attributes: Any) -> Exception:
    """An exception whose class name mimics a Google one (e.g. ``Conflict``)."""
    cls = type(name, (GoogleAPICallError,), {})
    error: Exception = cls(message, **attributes)
    return error


# Credentials ----------------------------------------------------------------------------


class _Credentials:
    def __init__(self, *, service_account_email: str | None = None) -> None:
        self.token: str | None = None
        self.expiry: datetime | None = None
        self.quota_project_id: str | None = None
        self.refreshed = 0
        if service_account_email is not None:
            self.service_account_email = service_account_email

    def with_quota_project(self, quota_project_id: str | None) -> _Credentials:
        """A copy with ``quota_project_id`` replaced, as google-auth returns."""
        changed = type(self).__new__(type(self))
        changed.__dict__.update(self.__dict__)
        changed.quota_project_id = quota_project_id
        return changed

    def refresh(self, request: object) -> None:
        self.refreshed += 1
        self.token = TOKEN
        self.expiry = (datetime.now(UTC) + timedelta(hours=1)).replace(tzinfo=None)


def credentials(module: str, **kwargs: Any) -> _Credentials:
    """Credentials whose class identifies as ``<module>.Credentials``."""
    cls = type("Credentials", (_Credentials,), {})
    cls.__module__ = module
    cls.__qualname__ = "Credentials"
    created: _Credentials = cls(**kwargs)
    return created


def user_credentials() -> _Credentials:
    return credentials("google.oauth2.credentials")


def federated_credentials() -> _Credentials:
    return credentials("google.auth.identity_pool", service_account_email=SERVICE_ACCOUNT)


def key_credentials() -> _Credentials:
    return credentials("google.oauth2.service_account")


def loader_for(found: _Credentials | Exception) -> Callable[..., tuple[Any, str | None]]:
    def load(*, scopes: list[str], quota_project_id: str) -> tuple[Any, str | None]:
        if isinstance(found, Exception):
            raise found
        found.quota_project_id = quota_project_id
        return found, None

    return load


# REST transport -------------------------------------------------------------------------


@dataclass
class FakeTransport:
    """Answers by URL fragment; records requests."""

    billing_enabled: bool | None = False
    billing_status: int = 200
    project_number: str = NUMBER
    database: dict[str, object] = field(
        default_factory=lambda: {
            "type": "FIRESTORE_NATIVE",
            "locationId": "nam5",
            "databaseEdition": "STANDARD",
            "freeTier": True,
            "deleteProtectionState": "DELETE_PROTECTION_ENABLED",
            "pointInTimeRecoveryEnablement": "POINT_IN_TIME_RECOVERY_DISABLED",
        }
    )
    requests: list[str] = field(default_factory=list)
    # Monitoring answers by metric type; None answers as observed without billing (403).
    monitoring: dict[str, list[dict[str, object]]] | None = None

    def __call__(
        self, method: str, url: str, body: Mapping[str, object] | None
    ) -> tuple[int, Mapping[str, object]]:
        self.requests.append(url)
        if "cloudbilling" in url:
            if self.billing_status != 200:
                return self.billing_status, {
                    "error": {
                        "status": "PERMISSION_DENIED",
                        "message": f"Permission denied for {SERVICE_ACCOUNT}",
                        "details": [{"reason": "IAM_PERMISSION_DENIED"}],
                    }
                }
            return 200, (
                {}
                if self.billing_enabled is None
                else {"billingEnabled": self.billing_enabled, "projectId": PROJECT}
            )
        if "cloudresourcemanager" in url:
            return 200, {"name": f"projects/{self.project_number}", "state": "ACTIVE"}
        if "monitoring.googleapis.com" in url:
            if self.monitoring is None:
                return 403, {
                    "error": {
                        "code": 403,
                        "status": "PERMISSION_DENIED",
                        "message": f"This API method requires billing to be enabled. Please "
                        f"enable billing on project #{NUMBER} by visiting https://console...",
                    }
                }
            query = parse_qs(urlsplit(url).query)
            metric = re.findall(r'"([^"]+)"', query["filter"][0])[0]
            return 200, {"timeSeries": self.monitoring.get(metric, [])}
        if "firestore.googleapis.com" in url:
            return 200, dict(self.database)
        return 404, {"error": {"status": "NOT_FOUND", "message": "nothing here"}}


# BigQuery -------------------------------------------------------------------------------


class ScalarQueryParameter:
    def __init__(self, name: str | None, type_: str, value: object) -> None:
        self.name = name
        self.type_ = type_
        self.value = value


class QueryJobConfig:
    def __init__(
        self,
        *,
        dry_run: bool = False,
        use_query_cache: bool = True,
        maximum_bytes_billed: int | None = None,
        query_parameters: list[ScalarQueryParameter] | None = None,
        labels: dict[str, str] | None = None,
    ) -> None:
        self.dry_run = dry_run
        self.use_query_cache = use_query_cache
        self.maximum_bytes_billed = maximum_bytes_billed
        self.query_parameters = query_parameters or []
        self.labels = labels or {}


@dataclass
class SchemaField:
    name: str
    field_type: str
    mode: str = "NULLABLE"


class LoadJobConfig:
    def __init__(
        self,
        *,
        source_format: str,
        write_disposition: str,
        create_disposition: str,
        schema: list[SchemaField],
        labels: dict[str, str],
    ) -> None:
        self.source_format = source_format
        self.write_disposition = write_disposition
        self.create_disposition = create_disposition
        self.schema = schema
        self.labels = labels


class FakeBigQueryModule:
    ScalarQueryParameter = ScalarQueryParameter
    QueryJobConfig = QueryJobConfig
    LoadJobConfig = LoadJobConfig
    SchemaField = SchemaField


# BigQuery stores standard types under legacy names (observed: INT64 reads back as INTEGER).
LEGACY_TYPES = {"INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN"}
CREATED = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)


@dataclass
class Answer:
    """How the fake answers one statement."""

    statement_type: str = "SELECT"
    columns: tuple[str, ...] = ("f0_",)
    rows: tuple[tuple[object, ...], ...] = ((1,),)
    bytes_processed: int = 0
    bytes_billed: int = 0
    error: Exception | None = None  # raised when the real job runs


class _Row:
    def __init__(self, values: tuple[object, ...]) -> None:
        self._values = values

    def values(self) -> tuple[object, ...]:
        return self._values


class _Iterator:
    def __init__(self, answer: Answer, max_results: int | None) -> None:
        self.schema = [SchemaField(name, "INTEGER") for name in answer.columns]
        rows = answer.rows if max_results is None else answer.rows[:max_results]
        self._rows = [_Row(row) for row in rows]

    def __iter__(self) -> Any:
        return iter(self._rows)


class FakeJob:
    def __init__(self, answer: Answer, config: QueryJobConfig, number: int) -> None:
        self.answer = answer
        self.config = config
        self.job_id = f"job-{number}"
        self.location = "US"
        self.statement_type = answer.statement_type
        self.total_bytes_processed = answer.bytes_processed
        self.total_bytes_billed = None if config.dry_run else answer.bytes_billed
        self.referenced_tables: list[Any] = []
        self.state = "DONE"
        self.cache_hit = False
        self.slot_millis = 3
        self.created = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
        self.ended = self.created + timedelta(milliseconds=250)
        self.error_result = None

    def result(self, timeout: float | None = None, max_results: int | None = None) -> _Iterator:
        if self.answer.error is not None:
            raise self.answer.error
        return _Iterator(self.answer, max_results)

    def to_arrow(self, create_bqstorage_client: bool = True) -> Any:
        import pyarrow as pa  # type: ignore[import-untyped]

        columns = list(zip(*self.answer.rows, strict=True)) if self.answer.rows else []
        return pa.table(
            {name: list(values) for name, values in zip(self.answer.columns, columns, strict=True)}
        )


@dataclass
class FakeTable:
    table_id: str
    num_rows: int
    num_bytes: int
    schema: list[SchemaField]
    table_type: str = "TABLE"
    expires: datetime | None = None
    rows: list[tuple[object, ...]] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)
    description: str | None = None
    created: datetime | None = None

    @property
    def reference(self) -> str:
        return self.table_id


class FakeLoadJob:
    def __init__(self, number: int, rows: int) -> None:
        self.job_id = f"load-{number}"
        self.location = "US"
        self.state = "DONE"
        self.output_rows = rows
        self.created = CREATED
        self.ended = CREATED + timedelta(seconds=2)
        self.error_result = None

    def result(self, timeout: float | None = None) -> FakeLoadJob:
        return self


_AGGREGATE = re.compile(
    r"^SELECT COUNT\(\*\), COUNT\(DISTINCT TO_JSON_STRING\(STRUCT\((?P<keys>[^)]*)\)\)\), "
    r"(?P<nulls>.*) FROM `(?P<table>[^`]+)`$",
    re.DOTALL,
)


class FakeBigQueryClient:
    def __init__(self, *, location: str = "US") -> None:
        self.answers: dict[str, Answer] = {"SELECT 1 AS health_check": Answer()}
        self.queries: list[tuple[str, QueryJobConfig]] = []
        self.jobs: dict[str, FakeJob] = {}
        self.dataset_location = location
        self.tables: dict[str, FakeTable] = {}
        self.loads: list[tuple[str, LoadJobConfig]] = []
        self.updates: list[list[str]] = []
        self.list_jobs_error: Exception | None = None
        self.closed = False

    def _aggregate(self, sql: str) -> Answer | None:
        """Answer the publication verification aggregate from the stored rows."""
        match = _AGGREGATE.match(sql)
        if match is None:
            return None
        table = self.tables.get(match["table"].rsplit(".", 1)[-1])
        if table is None:
            return Answer(error=named_error("NotFound", "Not found: Table", code=404))
        names = [item.name for item in table.schema]
        keys = [names.index(key.strip().strip("`")) for key in match["keys"].split(",")]
        nulls = [names.index(name) for name in re.findall(r"COUNTIF\(`([^`]+)` IS NULL\)", sql)]
        distinct = {tuple(row[index] for index in keys) for row in table.rows}
        counts = [sum(1 for row in table.rows if row[index] is None) for index in nulls]
        return Answer(
            columns=tuple(f"f{index}_" for index in range(2 + len(nulls))),
            rows=((len(table.rows), len(distinct), *counts),),
            bytes_processed=8 * len(table.rows),
            bytes_billed=10_485_760,  # BigQuery's minimum per referenced table.
        )

    def query(self, sql: str, job_config: QueryJobConfig, location: str | None = None) -> FakeJob:
        self.queries.append((sql, job_config))
        answer = self.answers.get(sql) or self._aggregate(sql) or Answer()
        job = FakeJob(answer, job_config, len(self.queries))
        self.jobs[job.job_id] = job
        return job

    def get_job(self, job_id: str, location: str | None = None) -> FakeJob:
        return self.jobs[job_id]

    def get_dataset(self, reference: str) -> Any:
        return type(
            "Dataset",
            (),
            {
                "location": self.dataset_location,
                "default_table_expiration_ms": 5_184_000_000,
                "created": datetime(2026, 12, 6, tzinfo=UTC),
            },
        )()

    def list_tables(self, reference: str) -> list[FakeTable]:
        return list(self.tables.values())

    def get_table(self, reference: object) -> FakeTable:
        name = str(reference).rsplit(".", 1)[-1]
        if name not in self.tables:
            raise named_error("NotFound", f"Not found: Table {PROJECT}:x.{name}", code=404)
        return self.tables[name]

    def load_table_from_file(
        self,
        file: Any,
        destination: str,
        job_config: LoadJobConfig,
        location: str | None = None,
        rewind: bool = False,
    ) -> FakeLoadJob:
        import pyarrow.parquet as pq  # type: ignore[import-untyped]

        self.loads.append((destination, job_config))
        name = destination.rsplit(".", 1)[-1]
        existing = self.tables.get(name)
        if existing is not None and existing.rows and job_config.write_disposition == "WRITE_EMPTY":
            raise named_error("BadRequest", f"Already Exists: Table {destination}", code=400)
        table = pq.read_table(file)
        names = [item.name for item in job_config.schema]
        rows = list(zip(*(table.column(name).to_pylist() for name in names), strict=True))
        for index, item in enumerate(job_config.schema):
            if item.mode == "REQUIRED" and any(row[index] is None for row in rows):
                raise named_error("BadRequest", "Required field cannot be null", code=400)
        schema = [
            SchemaField(item.name, LEGACY_TYPES.get(item.field_type, item.field_type), item.mode)
            for item in job_config.schema
        ]
        self.tables[name] = FakeTable(
            name,
            len(rows),
            10 * len(rows),
            schema,
            expires=CREATED + timedelta(days=60),
            rows=rows,
            created=CREATED,
        )
        return FakeLoadJob(len(self.loads), len(rows))

    def list_rows(
        self, table: FakeTable, selected_fields: list[SchemaField], max_results: int
    ) -> list[_Row]:
        names = [item.name for item in table.schema]
        indexes = [names.index(item.name) for item in selected_fields]
        return [_Row(tuple(row[i] for i in indexes)) for row in table.rows[:max_results]]

    def update_table(self, table: FakeTable, fields: list[str]) -> FakeTable:
        self.updates.append(fields)
        return table

    def list_jobs(
        self,
        min_creation_time: datetime,
        all_users: bool,
        state_filter: str,
        max_results: int,
    ) -> list[FakeJob]:
        if self.list_jobs_error is not None:
            raise self.list_jobs_error
        return [job for job in self.jobs.values() if not job.config.dry_run][:max_results]

    def close(self) -> None:
        self.closed = True


# Firestore ------------------------------------------------------------------------------


class FieldFilter:
    def __init__(self, field_path: str, op_string: str, value: object) -> None:
        self.field_path = field_path
        self.op_string = op_string
        self.value = value


_OPERATIONS: dict[str, Callable[[Any, Any], bool]] = {
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
    "<": lambda a, b: a is not None and a < b,
    "<=": lambda a, b: a is not None and a <= b,
    ">": lambda a, b: a is not None and a > b,
    ">=": lambda a, b: a is not None and a >= b,
    "in": lambda a, b: a in b,
}


class FakeFirestoreModule:
    FieldFilter = FieldFilter

    class Query:
        ASCENDING = "ASCENDING"
        DESCENDING = "DESCENDING"

    @staticmethod
    def transactional(function: Callable[[Any], Any]) -> Callable[[Any], Any]:
        def run(transaction: Any) -> Any:
            result = function(transaction)
            transaction.commit()
            return result

        return run


class Snapshot:
    def __init__(self, identifier: str, data: dict[str, object] | None) -> None:
        self.id = identifier
        self.exists = data is not None
        self._data = data

    def to_dict(self) -> dict[str, object] | None:
        return None if self._data is None else dict(self._data)


class FakeFirestoreClient:
    def __init__(self) -> None:
        self.store: dict[str, dict[str, dict[str, object]]] = {}
        self.reads = 0
        self.writes = 0
        self.fail_commit_at: int | None = None  # 1-based batch commit number that fails
        self.commits = 0
        self.closed = False

    def collection(self, path: str) -> _Query:
        return _Query(self, path)

    def collections(self) -> list[Any]:
        roots = sorted({path.split("/")[0] for path, docs in self.store.items() if docs})
        return [type("Ref", (), {"id": name})() for name in roots if "/" not in name]

    def batch(self) -> _Batch:
        return _Batch(self)

    def transaction(self) -> _Batch:
        return _Batch(self)

    def close(self) -> None:
        self.closed = True


@dataclass
class _Query:
    client: FakeFirestoreClient
    path: str
    filters: tuple[FieldFilter, ...] = ()
    ordering: tuple[str, str] | None = None
    limit_to: int | None = None
    after: Snapshot | None = None

    def document(self, identifier: str) -> _Document:
        return _Document(self.client, self.path, identifier)

    def where(self, *, filter: FieldFilter) -> _Query:
        return _Query(self.client, self.path, (*self.filters, filter), self.ordering, self.limit_to)

    def order_by(self, field_path: str, direction: str = "ASCENDING") -> _Query:
        return _Query(self.client, self.path, self.filters, (field_path, direction), self.limit_to)

    def limit(self, count: int) -> _Query:
        return _Query(self.client, self.path, self.filters, self.ordering, count, self.after)

    def start_after(self, snapshot: Snapshot) -> _Query:
        return _Query(self.client, self.path, self.filters, self.ordering, self.limit_to, snapshot)

    def _matching(self) -> list[tuple[str, dict[str, object]]]:
        items = sorted(self.client.store.get(self.path, {}).items())
        for item in self.filters:
            compare = _OPERATIONS[item.op_string]
            items = [
                (key, data) for key, data in items if compare(data.get(item.field_path), item.value)
            ]
        if self.ordering is not None:
            name, direction = self.ordering
            items = [(key, data) for key, data in items if name in data]
            items.sort(key=lambda pair: cast(Any, pair[1][name]), reverse=direction == "DESCENDING")
        if self.after is not None:
            keys = [key for key, _ in items]
            items = items[keys.index(self.after.id) + 1 :] if self.after.id in keys else []
        return items

    def get(self) -> list[Snapshot]:
        items = self._matching()
        if self.limit_to is not None:
            items = items[: self.limit_to]
        self.client.reads += max(1, len(items))
        return [Snapshot(key, dict(data)) for key, data in items]

    def count(self, alias: str = "count") -> _Aggregation:
        return _Aggregation(lambda: float(len(self._matching())))

    def sum(self, field_path: str, alias: str = "sum") -> _Aggregation:
        def total() -> float:
            return sum(float(cast(Any, d.get(field_path, 0))) for _, d in self._matching())

        return _Aggregation(total)

    def avg(self, field_path: str, alias: str = "avg") -> _Aggregation:
        def average() -> float:
            matching = [d[field_path] for _, d in self._matching() if field_path in d]
            values = [float(cast(Any, value)) for value in matching]
            return sum(values) / len(values)

        return _Aggregation(average)


@dataclass
class _Aggregation:
    compute: Callable[[], float]

    def get(self) -> list[list[Any]]:
        return [[type("AggregationResult", (), {"value": self.compute()})()]]


@dataclass
class _Document:
    client: FakeFirestoreClient
    path: str
    identifier: str

    def get(self, transaction: object | None = None) -> Snapshot:
        self.client.reads += 1
        found = self.client.store.get(self.path, {}).get(self.identifier)
        return Snapshot(self.identifier, None if found is None else dict(found))

    def set(self, data: Mapping[str, object], merge: bool = False) -> None:
        documents = self.client.store.setdefault(self.path, {})
        current = documents.get(self.identifier, {}) if merge else {}
        documents[self.identifier] = {**current, **dict(data)}
        self.client.writes += 1

    def create(self, data: Mapping[str, object]) -> None:
        if self.identifier in self.client.store.get(self.path, {}):
            raise named_error("Conflict", "Document already exists: projects/x", code=409)
        self.set(data)

    def delete(self) -> None:
        self.client.store.get(self.path, {}).pop(self.identifier, None)


class _Batch:
    def __init__(self, client: FakeFirestoreClient) -> None:
        self.client = client
        self.pending: list[tuple[_Document, dict[str, object], bool]] = []

    def set(self, reference: _Document, data: Mapping[str, object], merge: bool = False) -> None:
        self.pending.append((reference, dict(data), merge))

    def commit(self) -> None:
        self.client.commits += 1
        if self.client.fail_commit_at == self.client.commits:
            raise named_error("ServiceUnavailable", "The service is unavailable", code=503)
        for reference, data, merge in self.pending:
            reference.set(data, merge=merge)
        self.pending.clear()
