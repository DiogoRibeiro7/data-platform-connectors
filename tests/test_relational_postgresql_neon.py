"""The Neon URL reader: database URLs only, and errors that never echo a value."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_platform_connectors.relational.postgresql.neon import (
    NeonEnvironmentError,
    neon_connection_urls,
)

SECRET = "postgresql://user:private-password@private.example.org/database"


def test_reads_only_database_urls(tmp_path: Path) -> None:
    path = tmp_path / ".env.local"
    path.write_text(
        f"DATABASE_URL=pooled\nDATABASE_URL_UNPOOLED='{SECRET}'\nNEON_AUTH_BASE_URL=other\n",
        encoding="utf-8",
    )
    assert neon_connection_urls(path) == {"DATABASE_URL_UNPOOLED": SECRET, "DATABASE_URL": "pooled"}


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (None, "Cannot read the selected Neon environment file."),
        ('DATABASE_URL="unterminated', "Invalid Neon environment file: "),
    ],
)
def test_errors_name_the_problem_never_the_contents(
    tmp_path: Path, contents: str | None, message: str
) -> None:
    path = tmp_path / ".env.local"
    if contents is not None:
        path.write_text(contents + SECRET, encoding="utf-8")
    with pytest.raises(NeonEnvironmentError) as shared:
        neon_connection_urls(path)
    assert isinstance(shared.value, ValueError)
    assert str(shared.value).startswith(message)
    assert SECRET not in str(shared.value) and shared.value.__cause__ is None
    assert shared.value.__suppress_context__
