"""BigQuery analytical adapter: explicit project, dataset and location, bounded bytes.

Uses the official ``google-cloud-bigquery`` client, imported on first use (``poetry install
--extras bigquery``); tests inject a client factory instead. Credentials come from ADC
(:mod:`data_platform_connectors.google.auth`). GoogleSQL is its own dialect: nothing here relies on
PostgreSQL or DuckDB compatibility.

Cost and Sandbox controls, applied to every query:

1. **Local refusal.** In Sandbox mode, statements that the Sandbox does not support (DML,
   transactions, ``EXPORT``/``LOAD DATA``) are refused before any API call.
2. **Dry run.** The statement is dry-run first (free: nothing is processed or billed). Its
   statement type and processed-byte estimate decide whether it may run: read-only callers
   accept only ``SELECT``; an estimate above the byte ceiling is refused.
3. **Server ceiling.** The real job carries ``maximum_bytes_billed``, so BigQuery itself
   fails the job rather than bill more than the ceiling.

Query values are always bound as parameters; identifiers are validated, never interpolated
from user input.
"""

from __future__ import annotations

import io
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from importlib import import_module
from typing import Any

from data_platform_connectors.google.auth import AdcCredentials
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, guard
from data_platform_connectors.google.settings import BigQuerySettings

FREE_QUERY_BYTES_PER_MONTH = 1 << 40  # 1 TiB of processed query data per month.
MAX_ROWS = 10_000
JOB_TIMEOUT_SECONDS = 120.0
_TABLE = re.compile(r"[A-Za-z0-9_]{1,1024}")
_LABEL = re.compile(r"[a-z][a-z0-9_-]{0,62}")
_LABEL_VALUE = re.compile(r"[a-z0-9_-]{0,63}")
# Statement types the Sandbox refuses (dry-run ``statement_type`` values).
SANDBOX_REFUSED_TYPES = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "TRUNCATE_TABLE",
        "BEGIN_TRANSACTION",
        "COMMIT_TRANSACTION",
        "ROLLBACK_TRANSACTION",
        "EXPORT_DATA",
        "LOAD_DATA",
    }
)
# Leading keywords refused locally in Sandbox mode, before any request is sent.
_SANDBOX_KEYWORDS = re.compile(
    r"^\s*(?:--[^\n]*\n\s*|/\*.*?\*/\s*)*"
    r"(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|BEGIN|COMMIT|ROLLBACK|EXPORT|LOAD)\b",
    re.IGNORECASE | re.DOTALL,
)
READ_ONLY_TYPES = frozenset({"SELECT"})
# BigQuery reports legacy type names for standard types (observed: INT64 is read back as
# INTEGER and FLOAT64 as FLOAT); schemas are compared in standard GoogleSQL names.
_STANDARD_TYPES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "RECORD": "STRUCT"}

ClientFactory = Callable[[BigQuerySettings, AdcCredentials | None], Any]
Parameters = Sequence[object] | Mapping[str, object] | None


class SandboxRestrictionError(GcpPolicyError):
    """The operation is not available in the BigQuery Sandbox; nothing was sent."""


class QueryRefusedError(GcpPolicyError):
    """The dry run showed the statement may not run under the requested policy."""


def _module() -> Any:
    try:
        return import_module("google.cloud.bigquery")
    except ImportError:
        raise GcpError(
            "connect", "google-cloud-bigquery is not installed (poetry install --extras bigquery)"
        ) from None


def default_client(settings: BigQuerySettings, adc: AdcCredentials | None) -> Any:
    """A client pinned to the configured project and location (never the ADC default)."""
    module = _module()
    return module.Client(
        project=settings.project.project_id,
        location=settings.location,
        credentials=None if adc is None else adc.credentials,
    )


def table_name(name: str) -> str:
    """A validated table ID (letters, digits, underscores)."""
    if not _TABLE.fullmatch(name):
        raise ValueError("Table names may contain only letters, digits and underscores.")
    return name


def _parameter_type(value: object) -> str:
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "FLOAT64"
    if isinstance(value, Decimal):
        return "NUMERIC"
    if isinstance(value, str):
        return "STRING"
    if isinstance(value, datetime):
        return "TIMESTAMP" if value.tzinfo is not None else "DATETIME"
    if isinstance(value, date):
        return "DATE"
    if isinstance(value, bytes):
        return "BYTES"
    raise ValueError(f"Unsupported query parameter type {type(value).__name__}.")


@dataclass(frozen=True, slots=True)
class QueryPlan:
    """A dry run's evidence: what would run and how much it would process."""

    statement_type: str
    bytes_processed: int
    referenced_tables: tuple[str, ...]
    max_bytes_billed: int
    location: str | None

    @property
    def within_ceiling(self) -> bool:
        return self.bytes_processed <= self.max_bytes_billed

    def describe(self) -> dict[str, object]:
        return {
            "statement_type": self.statement_type,
            "estimated_bytes_processed": self.bytes_processed,
            "referenced_tables": list(self.referenced_tables),
            "max_bytes_billed": self.max_bytes_billed,
            "within_ceiling": self.within_ceiling,
            "share_of_free_monthly_queries": round(
                self.bytes_processed / FREE_QUERY_BYTES_PER_MONTH, 9
            ),
            "cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per table",
            "location": self.location,
        }


@dataclass(frozen=True, slots=True)
class JobInfo:
    """A finished (or polled) job's status and resource figures."""

    job_id: str | None
    location: str | None
    state: str | None
    statement_type: str | None
    bytes_processed: int | None
    bytes_billed: int | None
    cache_hit: bool | None
    slot_ms: int | None
    duration_ms: float | None
    error: str | None = None

    @classmethod
    def from_job(cls, job: Any) -> JobInfo:
        created, ended = getattr(job, "created", None), getattr(job, "ended", None)
        duration = None
        if isinstance(created, datetime) and isinstance(ended, datetime):
            duration = round((ended - created).total_seconds() * 1000, 1)
        error_result = getattr(job, "error_result", None)
        reason = error_result.get("reason") if isinstance(error_result, Mapping) else None
        return cls(
            job_id=getattr(job, "job_id", None),
            location=getattr(job, "location", None),
            state=getattr(job, "state", None),
            statement_type=getattr(job, "statement_type", None),
            bytes_processed=getattr(job, "total_bytes_processed", None),
            bytes_billed=getattr(job, "total_bytes_billed", None),
            cache_hit=getattr(job, "cache_hit", None),
            slot_ms=getattr(job, "slot_millis", None),
            duration_ms=duration,
            error=reason if isinstance(reason, str) else None,
        )

    def describe(self) -> dict[str, object]:
        return {
            "job_id": self.job_id,
            "location": self.location,
            "state": self.state,
            "statement_type": self.statement_type,
            "bytes_processed": self.bytes_processed,
            "bytes_billed": self.bytes_billed,
            "cache_hit": self.cache_hit,
            "slot_ms": self.slot_ms,
            "duration_ms": self.duration_ms,
            "error_reason": self.error,
        }


@dataclass(frozen=True, slots=True)
class QueryResult:
    columns: tuple[str, ...]
    rows: tuple[tuple[object, ...], ...] = field(repr=False)
    truncated: bool
    plan: QueryPlan
    job: JobInfo


class BigQueryAdapter:
    """One dataset through one client; every query is dry-run and byte-capped."""

    def __init__(
        self,
        settings: BigQuerySettings,
        *,
        adc: AdcCredentials | None = None,
        client_factory: ClientFactory = default_client,
        module: Any | None = None,
        timeout: float = JOB_TIMEOUT_SECONDS,
    ) -> None:
        self._settings = settings
        self._adc = adc
        self._factory = client_factory
        self._module = module
        self._client: Any = None
        self._timeout = timeout

    @property
    def settings(self) -> BigQuerySettings:
        return self._settings

    @property
    def module(self) -> Any:
        if self._module is None:
            self._module = _module()
        return self._module

    @property
    def client(self) -> Any:
        if self._client is None:
            with guard("connect to BigQuery"):
                self._client = self._factory(self._settings, self._adc)
        return self._client

    def close(self) -> None:
        if self._client is not None:
            close = getattr(self._client, "close", None)
            if callable(close):
                with guard("close BigQuery client"):
                    close()
            self._client = None

    def __enter__(self) -> BigQueryAdapter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # Statements ---------------------------------------------------------------------

    def _parameters(self, parameters: Parameters) -> list[Any]:
        if parameters is None:
            return []
        scalar = self.module.ScalarQueryParameter
        if isinstance(parameters, Mapping):
            return [
                scalar(str(name), _parameter_type(value), value)
                for name, value in parameters.items()
            ]
        return [scalar(None, _parameter_type(value), value) for value in parameters]

    def _config(
        self, parameters: Parameters, *, dry_run: bool, operation: str, max_bytes: int | None
    ) -> Any:
        label = operation.lower().replace(" ", "-")
        return self.module.QueryJobConfig(
            dry_run=dry_run,
            use_query_cache=False,
            maximum_bytes_billed=max_bytes or self._settings.max_bytes_billed,
            query_parameters=self._parameters(parameters),
            labels={"dpl": "data-platform-lab", "dpl-operation": label}
            if _LABEL.fullmatch(label)
            else {"dpl": "data-platform-lab"},
        )

    def refuse_in_sandbox(self, sql: str) -> None:
        """Local refusal of statements the Sandbox does not support (no request is sent)."""
        if self._settings.sandbox and (match := _SANDBOX_KEYWORDS.match(sql)):
            raise SandboxRestrictionError(
                f"{match.group(1).upper()} statements are not available in the BigQuery "
                "Sandbox; refused before execution (upgrading is not an option here)."
            )

    def dry_run(
        self, sql: str, parameters: Parameters = None, *, max_bytes: int | None = None
    ) -> QueryPlan:
        """Validate and estimate a statement without running it (free)."""
        self.refuse_in_sandbox(sql)
        config = self._config(parameters, dry_run=True, operation="dry-run", max_bytes=max_bytes)
        with guard("dry run"):
            job = self.client.query(sql, job_config=config, location=self._settings.location)
        statement = str(getattr(job, "statement_type", None) or "UNKNOWN")
        tables = tuple(
            f"{getattr(ref, 'project', '')}.{getattr(ref, 'dataset_id', '')}."
            f"{getattr(ref, 'table_id', '')}"
            for ref in (getattr(job, "referenced_tables", None) or ())
        )
        plan = QueryPlan(
            statement,
            int(getattr(job, "total_bytes_processed", 0) or 0),
            tables,
            max_bytes or self._settings.max_bytes_billed,
            getattr(job, "location", None),
        )
        if self._settings.sandbox and statement in SANDBOX_REFUSED_TYPES:
            raise SandboxRestrictionError(
                f"{statement} is not available in the BigQuery Sandbox; refused before execution."
            )
        return plan

    def _run(
        self,
        sql: str,
        parameters: Parameters,
        *,
        operation: str,
        allowed: frozenset[str],
        max_bytes: int | None = None,
    ) -> tuple[Any, QueryPlan]:
        plan = self.dry_run(sql, parameters, max_bytes=max_bytes)
        if plan.statement_type not in allowed:
            raise QueryRefusedError(
                f"{operation} accepts {', '.join(sorted(allowed))} only, not {plan.statement_type}."
            )
        if not plan.within_ceiling:
            raise QueryRefusedError(
                f"The dry run estimates {plan.bytes_processed} bytes, above the ceiling of "
                f"{plan.max_bytes_billed}; refused before execution."
            )
        config = self._config(parameters, dry_run=False, operation=operation, max_bytes=max_bytes)
        with guard(operation):
            job = self.client.query(sql, job_config=config, location=self._settings.location)
        return job, plan

    def query(
        self,
        sql: str,
        parameters: Parameters = None,
        *,
        max_rows: int = MAX_ROWS,
        operation: str = "query",
        allowed: frozenset[str] = READ_ONLY_TYPES,
        max_bytes: int | None = None,
    ) -> QueryResult:
        """Run a read-only statement and return at most ``max_rows`` rows.

        ``max_bytes`` lowers (never raises) the configured ceiling for this one query.
        """
        if not 1 <= max_rows <= MAX_ROWS:
            raise ValueError(f"max_rows must be from 1 to {MAX_ROWS}.")
        if max_bytes is not None and not 0 < max_bytes <= self._settings.max_bytes_billed:
            raise ValueError("max_bytes may only lower the configured ceiling.")
        job, plan = self._run(
            sql, parameters, operation=operation, allowed=allowed, max_bytes=max_bytes
        )
        with guard(operation):
            iterator = job.result(timeout=self._timeout, max_results=max_rows + 1)
            columns = tuple(item.name for item in (getattr(iterator, "schema", None) or ()))
            rows = tuple(tuple(row.values()) for row in iterator)
        return QueryResult(
            columns, rows[:max_rows], len(rows) > max_rows, plan, JobInfo.from_job(job)
        )

    def scalar(self, sql: str, parameters: Parameters = None, *, operation: str = "query") -> Any:
        result = self.query(sql, parameters, max_rows=2, operation=operation)
        if len(result.rows) != 1 or len(result.rows[0]) != 1:
            raise GcpError(operation, "expected exactly one value")
        return result.rows[0][0]

    def arrow(self, sql: str, parameters: Parameters = None, *, operation: str = "query") -> Any:
        """A read-only statement's full result as an Arrow table (REST download)."""
        job, _ = self._run(sql, parameters, operation=operation, allowed=READ_ONLY_TYPES)
        with guard(operation):
            job.result(timeout=self._timeout)
            return job.to_arrow(create_bqstorage_client=False)

    def job(self, job_id: str) -> JobInfo:
        """A job's current status (monitoring), by ID in the configured location."""
        with guard("read job"):
            return JobInfo.from_job(self.client.get_job(job_id, location=self._settings.location))

    # Inspection ---------------------------------------------------------------------

    def health(self) -> dict[str, object]:
        """``SELECT 1 AS health_check`` under the byte ceiling, timed end to end."""
        started = time.perf_counter()
        result = self.query("SELECT 1 AS health_check", operation="health", max_rows=1)
        if result.rows != ((1,),):
            raise GcpError("health", "the health query returned an unexpected result")
        return {
            "status": "healthy",
            "round_trip_ms": round((time.perf_counter() - started) * 1000, 1),
            "job": result.job.describe(),
        }

    def dataset(self) -> dict[str, object]:
        """The configured dataset's metadata; a location mismatch is refused."""
        with guard("read dataset"):
            found = self.client.get_dataset(self._settings.dataset_ref)
        location = getattr(found, "location", None)
        if location != self._settings.location:
            raise GcpPolicyError(
                "The dataset's actual location differs from BIGQUERY_LOCATION; refusing an "
                "ambiguous target."
            )
        table_ms = getattr(found, "default_table_expiration_ms", None)
        created = getattr(found, "created", None)
        return {
            "dataset": self._settings.dataset,
            "location": location,
            "default_table_expiration_days": None
            if table_ms is None
            else round(int(table_ms) / 86_400_000, 2),
            "created": created.isoformat() if isinstance(created, datetime) else None,
        }

    def tables(self) -> list[dict[str, object]]:
        """Tables in the dataset with rows, bytes and expiry (metadata calls; no query)."""
        with guard("list tables"):
            listed = list(self.client.list_tables(self._settings.dataset_ref))
        result: list[dict[str, object]] = []
        for item in listed:
            with guard("read table"):
                table = self.client.get_table(item.reference)
            expires = getattr(table, "expires", None)
            result.append(
                {
                    "table": getattr(table, "table_id", None),
                    "type": getattr(table, "table_type", None),
                    "rows": getattr(table, "num_rows", None),
                    "bytes": getattr(table, "num_bytes", None),
                    "expires": expires.isoformat() if isinstance(expires, datetime) else None,
                }
            )
        return sorted(result, key=lambda item: str(item["table"]))

    def schema(self, table: str) -> list[tuple[str, str, str]]:
        """A table's columns as (name, standard type, mode)."""
        with guard("read schema"):
            found = self.client.get_table(self.table_ref(table))
        result: list[tuple[str, str, str]] = []
        for column in found.schema:
            kind = str(column.field_type).upper()
            mode = str(column.mode or "NULLABLE").upper()
            result.append((column.name, _STANDARD_TYPES.get(kind, kind), mode))
        return result

    # Tables -------------------------------------------------------------------------

    def table_ref(self, table: str) -> str:
        return f"{self._settings.dataset_ref}.{table_name(table)}"

    def table_info(self, table: str) -> dict[str, object] | None:
        """A table's metadata, or ``None`` when it does not exist (or has expired)."""
        try:
            with guard("read table"):
                found = self.client.get_table(self.table_ref(table))
        except GcpError as error:
            if error.status == 404:
                return None
            raise
        created, expires = getattr(found, "created", None), getattr(found, "expires", None)
        return {
            "table": getattr(found, "table_id", table),
            "rows": getattr(found, "num_rows", None),
            "bytes": getattr(found, "num_bytes", None),
            "created": created.isoformat() if isinstance(created, datetime) else None,
            "expires": expires.isoformat() if isinstance(expires, datetime) else None,
            "labels": dict(getattr(found, "labels", None) or {}),
        }

    def load_parquet(
        self,
        table: str,
        data: bytes,
        schema: Sequence[tuple[str, str, str]],
        *,
        labels: Mapping[str, str],
    ) -> JobInfo:
        """One load job from in-memory Parquet into a new table (``WRITE_EMPTY``).

        Load jobs from local data are free and available in the Sandbox (DML is not).
        ``WRITE_EMPTY`` makes BigQuery itself refuse to write into a table that holds data.
        """
        module = self.module
        config = module.LoadJobConfig(
            source_format="PARQUET",
            write_disposition="WRITE_EMPTY",
            create_disposition="CREATE_IF_NEEDED",
            schema=[module.SchemaField(name, kind, mode=mode) for name, kind, mode in schema],
            labels={"dpl": "data-platform-lab", **labels},
        )
        with guard("load table"):
            job = self.client.load_table_from_file(
                io.BytesIO(data),
                self.table_ref(table),
                job_config=config,
                location=self._settings.location,
                rewind=True,
            )
            job.result(timeout=self._timeout)
        return JobInfo.from_job(job)

    def read_rows(
        self, table: str, columns: Sequence[str], *, max_rows: int
    ) -> tuple[tuple[object, ...], ...]:
        """Rows in ``columns`` order through ``tabledata.list``: no query job, nothing billed.

        More than ``max_rows`` rows is an error, never a silent truncation.
        """
        with guard("read rows"):
            found = self.client.get_table(self.table_ref(table))
            fields = {field.name: field for field in found.schema}
            if set(columns) - set(fields):
                raise GcpPolicyError("The table lacks a requested column.")
            iterator = self.client.list_rows(
                found,
                selected_fields=[fields[name] for name in columns],
                max_results=max_rows + 1,
            )
            rows = tuple(tuple(row.values()) for row in iterator)
        if len(rows) > max_rows:
            raise GcpPolicyError("The table holds more rows than expected.")
        return rows

    def label_table(self, table: str, labels: Mapping[str, str], description: str) -> None:
        """Set labels and the description (a metadata update; no data is touched)."""
        for key, value in labels.items():
            if not _LABEL.fullmatch(key) or not _LABEL_VALUE.fullmatch(value):
                raise ValueError("Label keys and values must be lowercase identifiers.")
        with guard("label table"):
            found = self.client.get_table(self.table_ref(table))
            found.labels = {**dict(getattr(found, "labels", None) or {}), **labels}
            found.description = description
            self.client.update_table(found, ["labels", "description"])

    def billed_since(self, since: datetime, *, limit: int = 10_000) -> tuple[int, int, bool]:
        """Bytes billed by this principal's finished jobs since ``since`` (``jobs.list``).

        Returns the total, the job count and whether the listing hit ``limit`` (in which
        case the total is a lower bound even for this principal).
        """
        with guard("list jobs"):
            jobs = list(
                self.client.list_jobs(
                    min_creation_time=since,
                    all_users=False,
                    state_filter="done",
                    max_results=limit + 1,
                )
            )
        total = sum(int(getattr(job, "total_bytes_billed", None) or 0) for job in jobs[:limit])
        return total, min(len(jobs), limit), len(jobs) > limit
