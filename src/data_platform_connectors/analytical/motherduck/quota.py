"""Lite-plan consumption that SQL exposes, each figure with its basis.

* ``storage`` - ``md_information_schema.storage_info``: active, historical, clone-retained
  and failsafe bytes of every database this login owns. Other members' databases are not
  listed, so it is a *lower bound* for the organisation's allowance.
* ``compute`` - ``md_information_schema.compute_usage`` for the current calendar month:
  ``uptime_seconds * duckling_size_multiplier`` in hours. MotherDuck meters Pulse per query,
  so this is *estimated*. On Lite, MotherDuck refuses ``compute_usage`` and
  ``query_history`` ("not available on your plan"), so compute is *unknown* there and has
  to be read in the console.
* ``users`` and ``service-accounts`` - not exposed over SQL: *unknown* (see the MotherDuck UI).

:func:`activity` adds observations from ``md_information_schema.query_history`` for the
month: query count, execution time and bytes moved between client and service. Those are
wall-clock and transfer figures, not metered compute, and never stand in for it.

A figure that cannot be read is reported as unknown, never as zero.
"""

from __future__ import annotations

from datetime import UTC, datetime

from data_platform_core.config.providers import Basis, Measurement

from data_platform_connectors.analytical.engine import AnalyticalEngine, AnalyticalError
from data_platform_connectors.analytical.motherduck.settings import PROVIDER_ID

STORAGE_SQL = (
    "SELECT coalesce(sum(coalesce(active_bytes, 0) + coalesce(historical_bytes, 0) "
    "+ coalesce(retained_for_clone_bytes, 0) + coalesce(failsafe_bytes, 0)), 0), count(*) "
    "FROM md_information_schema.storage_info"
)
ACTIVITY_SQL = (
    "SELECT count(*), coalesce(sum(epoch(execution_time)), 0), "
    "coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
    "FROM md_information_schema.query_history WHERE start_time >= date_trunc('month', now())"
)
COMPUTE_SQL = (
    "SELECT coalesce(sum(uptime_seconds * duckling_size_multiplier), 0) / 3600.0, "
    "count(*), list(DISTINCT duckling_size) "
    "FROM md_information_schema.compute_usage WHERE start_time >= date_trunc('month', now())"
)


def measure(engine: AnalyticalEngine) -> tuple[list[Measurement], dict[str, object]]:
    """Measurements for the registry, and value-free observations for the report."""
    now = datetime.now(UTC).isoformat(timespec="seconds")
    observations: dict[str, object] = {}
    measurements: list[Measurement] = []
    try:
        ((storage, databases),) = engine.query(STORAGE_SQL).rows
        measurements.append(
            Measurement(
                PROVIDER_ID,
                "storage",
                float(storage),
                "bytes",
                f"storage_info over {databases} owned database(s)",
                now,
                Basis.LOWER_BOUND,
            )
        )
    except AnalyticalError as error:
        measurements.append(Measurement(PROVIDER_ID, "storage", None, "bytes", error.category, now))
    try:
        ((hours, sessions, sizes),) = engine.query(COMPUTE_SQL).rows
        measurements.append(
            Measurement(
                PROVIDER_ID,
                "compute",
                float(hours),
                "cu-hours",
                f"compute_usage uptime x size multiplier, {sessions} session(s) this month",
                now,
                Basis.ESTIMATED,
            )
        )
        observations["duckling_sizes_this_month"] = sorted(str(item) for item in sizes or [])
    except AnalyticalError as error:
        measurements.append(
            Measurement(PROVIDER_ID, "compute", None, "cu-hours", error.category, now)
        )
    measurements.append(
        Measurement(PROVIDER_ID, "users", None, "users", "not exposed over SQL", now)
    )
    measurements.append(
        Measurement(PROVIDER_ID, "service-accounts", None, "accounts", "not exposed over SQL", now)
    )
    return measurements, observations


def activity(engine: AnalyticalEngine) -> dict[str, object]:
    """This month's query count, execution time and transfer (observed, not metered)."""
    try:
        ((queries, seconds, uploaded, downloaded),) = engine.query(ACTIVITY_SQL).rows
    except AnalyticalError as error:
        return {"status": "unknown", "error": error.category, "error_kind": error.kind}
    return {
        "status": "observed",
        "queries": int(queries),
        "execution_seconds": round(float(seconds), 3),
        "bytes_uploaded": int(uploaded),
        "bytes_downloaded": int(downloaded),
        "basis": "query_history: wall-clock time and client transfer, not metered compute",
    }
