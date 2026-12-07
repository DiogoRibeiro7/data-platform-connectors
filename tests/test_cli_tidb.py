"""The tidb CLI without a live cluster: settings checks, refusals and exact pins."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest
from data_platform_core.tables import PublicationError, SourceTable

from data_platform_connectors.cli.support import install_source_resolver
from data_platform_connectors.cli.tidb import main

HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
PREFIX = "Ab12Cd34Ef56Gh7"
WRITER_PASSWORD = "WriterSecretValue2"


def _env(tmp_path: Path, extra: str = "") -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.tidb").write_text(
        f"TIDB_HOST={HOST}\nTIDB_USER={PREFIX}.root\nTIDB_PASSWORD=AdminSecret1\n"
        f"TIDB_WRITER_USER={PREFIX}.dpl_writer\nTIDB_WRITER_PASSWORD={WRITER_PASSWORD}\n" + extra,
        encoding="utf-8",
    )
    return {"DPL_ENV_DIR": str(tmp_path), "TIDB_DATABASE": "example_db"}


@pytest.fixture
def exact_pins() -> Iterator[None]:
    """A resolver that refuses any pin but a complete SHA-256, as a deployment's does.

    It stands in for the resolver a deployment installs; the previous one is put back.
    """

    def resolver(
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Mapping[str, str] | None,
        root: Path | None,
    ) -> tuple[SourceTable, int]:
        for pin in (catalog_sha256, parquet_sha256):
            if not re.fullmatch(r"[0-9a-f]{64}", pin):
                raise PublicationError("Expected a complete SHA-256.")
        raise AssertionError("the pins under test are never both complete")

    previous = install_source_resolver(resolver)
    try:
        yield
    finally:
        install_source_resolver(previous)


def test_check_prints_no_values(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["check", "--role", "writer"], environ=_env(tmp_path))
    output = capsys.readouterr().out
    report = json.loads(output)
    assert report["status"] == "valid" and report["user"] == "***.dpl_writer"
    for value in (HOST, PREFIX, WRITER_PASSWORD, "AdminSecret1"):
        assert value not in output


def test_missing_role_exits_2_naming_settings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["check", "--role", "reader"], environ=_env(tmp_path))
    assert exit_info.value.code == 2
    report = json.loads(capsys.readouterr().out)
    assert report["missing"] == ["TIDB_READER_USER", "TIDB_READER_PASSWORD"]


@pytest.mark.parametrize(
    "argv", [["identities", "--apply"], ["connect", "--role", "admin"], ["identities"]]
)
def test_administrator_is_refused_in_github_actions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    environ = {**_env(tmp_path), "GITHUB_ACTIONS": "true"}
    with pytest.raises(SystemExit) as exit_info:
        main(argv, environ=environ)
    assert exit_info.value.code == 4
    error = json.loads(capsys.readouterr().out)["error"]
    assert "never used in GitHub Actions" in error or "provisioned locally" in error


def test_publish_requires_exact_pins(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], exact_pins: None
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(
            [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "latest",
                "--parquet",
                "0" * 64,
                "--cache-root",
                str(tmp_path),
            ],
            environ=_env(tmp_path),
        )
    assert exit_info.value.code == 4
