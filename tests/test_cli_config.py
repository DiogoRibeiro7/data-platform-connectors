"""The config CLI: settings checks that print no values, and the provider catalogues.

The catalogues read the provider registry, so every test runs over a registry like a
deployment's: documented profiles, made operational, two with a verified vector index.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Capability, Evidence, Provider, ProviderStatus

from data_platform_connectors.cli.config import main
from data_platform_connectors.providers import documented, registry

ACCOUNT = "0123456789abcdef0123456789abcdef"
KEY, SECRET = "1" * 32, "2" * 64


def _operational(profile: Provider, *verified: Capability) -> Provider:
    capabilities = {**profile.capabilities, **dict.fromkeys(verified, Evidence.VERIFIED)}
    return replace(profile, status=ProviderStatus.OPERATIONAL, capabilities=capabilities)


@pytest.fixture(autouse=True)
def deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register a deployment's providers in an empty registry; restored after the test."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers(
        {
            "mongodb-atlas": _operational(documented.MONGODB_ATLAS, Capability.VECTOR_INDEX),
            "neon": _operational(documented.NEON),
            "tidb-starter": _operational(documented.TIDB_STARTER, Capability.VECTOR_INDEX),
        }
    )


def _env_dir(tmp_path: Path, text: str) -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.r2").write_text(text, encoding="utf-8")
    return {"DPL_ENV_DIR": str(tmp_path)}


def test_cli_check_valid_role_prints_no_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    environ = _env_dir(
        tmp_path,
        f"R2_ACCOUNT_ID={ACCOUNT}\nDPL_CURATED_BUCKET=example-curated-bucket\n"
        f"DPL_CURATED_ACCESS_KEY_ID={KEY}\nDPL_CURATED_SECRET_ACCESS_KEY={SECRET}\n",
    )
    main(["check", "--role", "curated-publish", "--no-legacy"], environ=environ)
    output = capsys.readouterr().out
    report = json.loads(output)
    assert report["status"] == "valid"
    assert report["sources"]["credentials"] == "DPL_CURATED_ACCESS_KEY_ID (.env.r2)"
    for value in (ACCOUNT, KEY, SECRET):
        assert value not in output
    with pytest.raises(SystemExit) as exit_info:
        main(["check", "--role", "curated-read", "--require-least-privilege"], environ=environ)
    assert exit_info.value.code == 2
    assert json.loads(capsys.readouterr().out)["invalid"] == [
        "DPL_CURATED_ACCESS_KEY_ID",
        "DPL_CURATED_SECRET_ACCESS_KEY",
    ]


def test_cli_check_missing_names(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["check", "--role", "raw-mirror-read"], environ={})
    assert exit_info.value.code == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "invalid"
    assert "DPL_MIRROR_BUCKET" in report["missing"]
    environ = _env_dir(tmp_path, "PRESENT=1\n")
    main(["check", "--names", "PRESENT", "--provider", "r2"], environ=environ)
    assert json.loads(capsys.readouterr().out)["sources"] == {"PRESENT": ".env.r2"}
    with pytest.raises(SystemExit):
        main(["check", "--names", "PRESENT", "ABSENT", "--provider", "r2"], environ=environ)
    assert json.loads(capsys.readouterr().out)["missing"] == ["ABSENT"]


def test_cli_catalogues(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["roles"], environ={})
    assert len(json.loads(capsys.readouterr().out)["roles"]) == 3
    main(["providers", "--capability", "vector-index"], environ={})
    assert json.loads(capsys.readouterr().out)["providers"] == [
        {"provider": "mongodb-atlas", "evidence": "verified"},
        {"provider": "tidb-starter", "evidence": "verified"},
    ]
    measurements = tmp_path / "usage.json"
    measurements.write_text(
        json.dumps(
            [
                {
                    "provider": "neon",
                    "metric": "storage",
                    "value": 9.0e8,
                    "unit": "bytes",
                    "method": "pg_database_size",
                    "measured_at": "2026-12-06T00:00:00Z",
                }
            ]
        ),
        encoding="utf-8",
    )
    main(["quota", "--measurements", str(measurements), "--provider", "neon"], environ={})
    assessments = json.loads(capsys.readouterr().out)["assessments"]
    by_metric = {item["metric"]: item["action"] for item in assessments}
    assert by_metric == {
        "storage": "restrict-large",
        "compute": "unknown",
        "network-transfer": "unknown",
        "branches": "unknown",
    }


def test_the_catalogues_list_only_registered_providers(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Without a deployment's registrations nothing is offered, assessed or selectable."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    main(["providers"], environ={})
    assert json.loads(capsys.readouterr().out) == {"providers": []}
    main(["quota"], environ={})
    assert json.loads(capsys.readouterr().out)["assessments"] == []
    with pytest.raises(SystemExit) as exit_info:
        main(["quota", "--provider", "neon"], environ={})
    assert exit_info.value.code == 2
