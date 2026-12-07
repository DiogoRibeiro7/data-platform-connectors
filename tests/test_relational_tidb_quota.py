"""Quota figures: what SQL measures fits the documented quotas, and unknown is never zero."""

from __future__ import annotations

import re
from typing import Any, cast

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Action, Basis

from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import TIDB_STARTER
from data_platform_connectors.relational.mysql.client import MySQLError
from data_platform_connectors.relational.tidb import quota


class _Server:
    """Answers each figure's query with one row; ``refused`` names queries that fail."""

    def __init__(self, refused: str = "") -> None:
        self.refused = refused

    def query(self, sql: str, params: object = None) -> list[tuple[object]]:
        if self.refused and self.refused in sql:
            raise MySQLError("query", "permission denied", 1142)
        return [(4 if "PROCESSLIST" in sql else 1 << 30,)]


@pytest.fixture(autouse=True)
def profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """The documented TiDB Cloud Starter profile registered; the registry restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({TIDB_STARTER.provider_id: TIDB_STARTER})


def test_measurements_fit_the_documented_quotas() -> None:
    """Every metric and unit is a quota of the profile, so ``assess`` accepts them all."""
    measured = quota.measure(cast(Any, _Server()))
    assessed = {item.quota.metric: item for item in registry.assess(measured)}
    assert set(assessed) == {item.metric for item in TIDB_STARTER.quotas}
    assert assessed["row-storage"].ratio == pytest.approx(0.2)
    assert assessed["connections"].ratio == pytest.approx(0.01)
    assert assessed["request-units"].action is Action.UNKNOWN
    assert [item.basis for item in measured] == [
        Basis.ESTIMATED,
        Basis.ESTIMATED,
        Basis.MEASURED,
        Basis.LOWER_BOUND,
    ]


def test_a_figure_sql_cannot_read_stays_unknown() -> None:
    measured = quota.measure(cast(Any, _Server(refused="TIFLASH_REPLICA")))
    columnar = next(item for item in measured if item.metric == "columnar-storage")
    assert columnar.value is None and columnar.method == "not measured: permission denied"
    assessed = {item.quota.metric: item for item in registry.assess(measured)}
    assert assessed["columnar-storage"].action is Action.UNKNOWN


def test_the_default_clock_is_utc_to_the_second() -> None:
    stamps = {item.measured_at for item in quota.measure(cast(Any, _Server()))}
    assert len(stamps) == 1
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00", stamps.pop() or "")
