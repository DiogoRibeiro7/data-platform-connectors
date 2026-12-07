"""Contract-checked Parquet row reader shared by the serving publications.

:func:`read_parquet_rows` reads one Parquet file in the column order of a table contract and
checks the column names, the row count and that every number is finite. pyarrow is imported on
first use, so importing this module needs only the standard library and
:mod:`data_platform_core.tables`.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from importlib import import_module
from pathlib import Path
from typing import Any

from data_platform_core.tables import PublicationError, Row


def read_parquet_rows(
    path: Path, columns: Sequence[tuple[str, str]], expected_rows: int
) -> tuple[Row, ...]:
    """Read every row in contract column order, checking names, count and finite numbers."""
    parquet: Any = import_module("pyarrow.parquet")
    table = parquet.read_table(path)
    names = [name for name, _ in columns]
    if list(table.schema.names) != names:
        raise PublicationError("Parquet columns differ from the table contract.")
    if table.num_rows != expected_rows:
        raise PublicationError("Parquet row count differs from the catalogue.")
    rows = tuple(zip(*(table.column(name).to_pylist() for name in names), strict=True))
    for row in rows:
        for value in row:
            if isinstance(value, float) and not math.isfinite(value):
                raise PublicationError("A non-finite number cannot be published.")
    return rows
