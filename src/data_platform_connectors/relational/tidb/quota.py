"""Free-tier usage figures that SQL can see on TiDB Cloud Starter, with an honest basis.

* ``row-storage`` - ``DATA_LENGTH + INDEX_LENGTH`` of the tables this identity can see.
  TiDB derives these from statistics, so the basis is ``estimated``.
* ``columnar-storage`` - the row-storage estimate of each table with a TiFlash replica,
  times its replica count: ``estimated``.
* ``connections`` - sessions visible in ``PROCESSLIST``. Without the ``PROCESS`` privilege
  only this identity's sessions are listed, so the basis is ``lower-bound``.
* ``request-units`` - not exposed through SQL; reported as unknown (read the console).

Unknown is never zero: :func:`data_platform_connectors.providers.registry.assess` reports it
as such.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from data_platform_core.config.providers import Basis, Measurement

from data_platform_connectors.relational.mysql.client import MySQLClient, MySQLError, as_int
from data_platform_connectors.relational.tidb.settings import PROVIDER_ID

_SYSTEM = ("mysql", "sys", "INFORMATION_SCHEMA", "PERFORMANCE_SCHEMA", "METRICS_SCHEMA")


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _figure(read: Callable[[], int]) -> tuple[int | None, str | None]:
    try:
        return read(), None
    except MySQLError as error:
        return None, f"not measured: {error.category}"


def measure(client: MySQLClient, *, clock: Callable[[], str] = _now) -> list[Measurement]:
    """Collect every figure SQL exposes; anything unavailable is ``None`` with a reason."""
    at = clock()
    placeholders = ", ".join("%s" for _ in _SYSTEM)

    def row_storage() -> int:
        rows = client.query(
            "SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM information_schema.TABLES "
            f"WHERE TABLE_SCHEMA NOT IN ({placeholders})",
            _SYSTEM,
        )
        return as_int(rows[0][0])

    def columnar_storage() -> int:
        rows = client.query(
            "SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * r.REPLICA_COUNT), 0) "
            "FROM information_schema.TIFLASH_REPLICA r JOIN information_schema.TABLES t "
            "ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND t.TABLE_NAME = r.TABLE_NAME"
        )
        return as_int(rows[0][0])

    def connections() -> int:
        return as_int(client.query("SELECT COUNT(*) FROM information_schema.PROCESSLIST")[0][0])

    storage, storage_note = _figure(row_storage)
    columnar, columnar_note = _figure(columnar_storage)
    sessions, sessions_note = _figure(connections)
    return [
        Measurement(
            PROVIDER_ID,
            "row-storage",
            storage,
            "bytes",
            storage_note or "information_schema.TABLES DATA_LENGTH + INDEX_LENGTH (statistics)",
            at,
            Basis.ESTIMATED,
        ),
        Measurement(
            PROVIDER_ID,
            "columnar-storage",
            columnar,
            "bytes",
            columnar_note or "row-storage estimate x TiFlash REPLICA_COUNT per replicated table",
            at,
            Basis.ESTIMATED,
        ),
        Measurement(
            PROVIDER_ID,
            "request-units",
            None,
            "request-units",
            "not exposed through SQL on Starter; read the console's usage page",
            at,
        ),
        Measurement(
            PROVIDER_ID,
            "connections",
            sessions,
            "connections",
            sessions_note or "information_schema.PROCESSLIST (this identity's sessions)",
            at,
            Basis.LOWER_BOUND,
        ),
    ]
