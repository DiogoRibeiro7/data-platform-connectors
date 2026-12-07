"""Capability probes and reports without a live cluster."""

from __future__ import annotations

from dataclasses import replace

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Capability, Evidence

from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import TIDB_STARTER
from data_platform_connectors.relational.mysql.client import MySQLError
from data_platform_connectors.relational.tidb.capabilities import (
    CapabilityReport,
    ProbeResult,
    probe_read_only,
)

DEPLOYED = replace(
    TIDB_STARTER,
    capabilities={capability: Evidence.VERIFIED for capability in TIDB_STARTER.capabilities},
)
"""A deployment's provider built from the documented profile; its probes verified everything."""


@pytest.fixture(autouse=True)
def deployed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry holds ``DEPLOYED`` only, as a deployment registers it; restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({DEPLOYED.provider_id: DEPLOYED})


class _Refusing:
    read_only = True

    def __init__(self, code: int | None) -> None:
        self.code = code

    def without_statement_check(self) -> _Refusing:
        return self

    def execute(self, sql: str) -> int:
        if self.code is not None:
            raise MySQLError("statement", "permission denied", self.code)
        return 0

    def close(self) -> None:
        return None


def test_reader_write_probe() -> None:
    refused = probe_read_only(_Refusing(1142))  # type: ignore[arg-type]
    assert refused.status == "verified" and "1142" in refused.detail
    allowed = probe_read_only(_Refusing(None))  # type: ignore[arg-type]
    assert allowed.status == "failed"


def test_report_keeps_documented_and_observed_apart() -> None:
    report = CapabilityReport(
        (
            ProbeResult(Capability.VECTOR_INDEX, "hnsw-index", "verified", "ok"),
            ProbeResult(Capability.FULL_TEXT_SEARCH, "fulltext-index", "failed", "x", 1105),
            ProbeResult(Capability.FULL_TEXT_SEARCH, "other", "verified", "ok"),
        )
    )
    described = report.describe()["capabilities"]
    assert isinstance(described, dict)
    assert described["vector-index"] == {"documented": "verified", "observed": "verified"}
    assert described["full-text-search"]["observed"] == "failed"
    assert described["transactions"]["observed"] == "skipped"


def test_a_report_needs_the_provider_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """Probes and ``observed`` need no registry; ``describe`` fails as the lab's lookup does."""
    monkeypatch.setattr(registry, "_registered", {})
    report = CapabilityReport(
        (ProbeResult(Capability.VECTOR_INDEX, "hnsw-index", "verified", "ok"),)
    )
    assert report.observed(Capability.VECTOR_INDEX) == "verified"
    with pytest.raises(KeyError, match=r"Unknown provider 'tidb-starter'; known: \."):
        report.describe()


def test_the_documented_profile_reports_documented_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({TIDB_STARTER.provider_id: TIDB_STARTER})
    described = CapabilityReport(()).describe()
    assert described["capabilities"] == {
        capability.value: {"documented": "documented", "observed": "skipped"}
        for capability in TIDB_STARTER.capabilities
    }
