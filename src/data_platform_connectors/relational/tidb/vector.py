"""TiDB vector helpers: validated literals and distance SQL.

The provider-neutral pieces (validation, exact distances, deterministic synthetic vectors) live
in :mod:`data_platform_connectors.vector` and are re-exported here unchanged.
"""

from __future__ import annotations

import re
import struct
from collections.abc import Sequence

from data_platform_connectors.relational.mysql.client import quote_identifier
from data_platform_connectors.vector import (
    MAX_DIMENSIONS,
    Distance,
    Vector,
    check_dimensions,
    cosine_distance,
    distance,
    l2_distance,
    nearest,
    synthetic_vectors,
)
from data_platform_connectors.vector import validate as _validate

__all__ = [
    "MAX_DIMENSIONS",
    "Distance",
    "Vector",
    "column_type",
    "cosine_distance",
    "distance",
    "distance_sql",
    "float32",
    "index_sql",
    "knn_sql",
    "l2_distance",
    "nearest",
    "parse_vector",
    "synthetic_vectors",
    "vector_literal",
]

_FUNCTIONS: dict[str, str] = {"cosine": "VEC_COSINE_DISTANCE", "l2": "VEC_L2_DISTANCE"}
_NUMBER = r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?"
_VECTOR_TEXT = re.compile(rf"\[\s*(?:{_NUMBER}(?:\s*,\s*{_NUMBER})*)?\s*\]")


def vector_literal(values: Sequence[float]) -> str:
    """The text form TiDB accepts for a ``VECTOR`` value, passed as a query parameter."""
    return "[" + ",".join(repr(value) for value in _validate(values)) + "]"


def parse_vector(text: object) -> Vector:
    """Parse the ``[x,y,...]`` text TiDB returns for a ``VECTOR`` column."""
    if isinstance(text, bytes):
        text = text.decode("ascii")
    if not isinstance(text, str) or not _VECTOR_TEXT.fullmatch(text.strip()):
        raise ValueError("Not a vector literal.")
    body = text.strip()[1:-1].strip()
    return _validate([float(item) for item in body.split(",")]) if body else ()


def float32(values: Sequence[float]) -> Vector:
    """Round each component to the nearest float32, as TiDB stores it.

    TiDB prints the shortest text that round-trips to float32, so a stored value must be
    rounded to float32 again before it is compared with the source.
    """
    return tuple(struct.unpack("<f", struct.pack("<f", value))[0] for value in _validate(values))


def column_type(dimensions: int) -> str:
    return f"VECTOR({check_dimensions(dimensions)})"


def distance_sql(kind: Distance, column: str) -> str:
    """``VEC_*_DISTANCE(<column>, %s)``; the query vector is a parameter."""
    return f"{_FUNCTIONS[kind]}({quote_identifier(column)}, %s)"


def knn_sql(table: str, id_column: str, column: str, kind: Distance, k: int) -> str:
    """A k-nearest-neighbour query that a vector index can serve (ORDER BY distance LIMIT k)."""
    if type(k) is not int or not 1 <= k <= 1_000:
        raise ValueError("k must be 1 to 1000.")
    expression = distance_sql(kind, column)
    return (
        f"SELECT {quote_identifier(id_column)}, {expression} AS distance "
        f"FROM {quote_identifier(table)} ORDER BY {expression} LIMIT {k}"
    )


def index_sql(table: str, index: str, column: str, kind: Distance) -> str:
    """Create an HNSW vector index for one distance function."""
    return (
        f"ALTER TABLE {quote_identifier(table)} ADD VECTOR INDEX {quote_identifier(index)} "
        f"(({_FUNCTIONS[kind]}({quote_identifier(column)}))) USING HNSW"
    )
