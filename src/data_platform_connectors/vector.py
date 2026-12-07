"""Provider-neutral vector helpers: validation, exact distances and deterministic test vectors.

No embedding model is called. Probes and tests use :func:`synthetic_vectors`, whose components
are multiples of 1/1024 in [-1, 1] and so survive float32 storage exactly. Literals and SQL for a
particular database live with its connector (for example the TiDB vector module).
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from typing import Literal

Distance = Literal["cosine", "l2"]
MAX_DIMENSIONS = 16_383
"""The dimension bound these helpers enforce (TiDB's limit); each store also checks its own."""

Vector = tuple[float, ...]


def validate(values: Sequence[float]) -> Vector:
    """``values`` as finite floats, with 1 to :data:`MAX_DIMENSIONS` components."""
    if not 1 <= len(values) <= MAX_DIMENSIONS:
        raise ValueError(f"A vector needs 1 to {MAX_DIMENSIONS} dimensions.")
    result: list[float] = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise ValueError("Vector components must be numbers.")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Vector components must be finite.")
        result.append(number)
    return tuple(result)


def check_dimensions(dimensions: int) -> int:
    """``dimensions`` if it is an integer from 1 to :data:`MAX_DIMENSIONS`."""
    if type(dimensions) is not int or not 1 <= dimensions <= MAX_DIMENSIONS:
        raise ValueError(f"Dimensions must be 1 to {MAX_DIMENSIONS}.")
    return dimensions


def synthetic_vectors(count: int, dimensions: int, *, seed: str = "dpl") -> list[Vector]:
    """Deterministic pseudo-random vectors whose components are exact in float32."""
    if not 1 <= count <= 100_000:
        raise ValueError("count must be 1 to 100000.")
    check_dimensions(dimensions)
    vectors: list[Vector] = []
    for row in range(count):
        components: list[float] = []
        for index in range(dimensions):
            digest = hashlib.sha256(f"{seed}:{row}:{index}".encode()).digest()
            components.append((int.from_bytes(digest[:2], "big") % 2049 - 1024) / 1024)
        if not any(components):
            components[0] = 1.0  # cosine distance needs a non-zero vector
        vectors.append(tuple(components))
    return vectors


def cosine_distance(left: Sequence[float], right: Sequence[float]) -> float:
    a, b = validate(left), validate(right)
    if len(a) != len(b):
        raise ValueError("Vectors differ in dimension.")
    norm = math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b))
    if norm == 0:
        raise ValueError("Cosine distance is undefined for a zero vector.")
    return 1.0 - sum(x * y for x, y in zip(a, b, strict=True)) / norm


def l2_distance(left: Sequence[float], right: Sequence[float]) -> float:
    a, b = validate(left), validate(right)
    if len(a) != len(b):
        raise ValueError("Vectors differ in dimension.")
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b, strict=True)))


def distance(kind: Distance, left: Sequence[float], right: Sequence[float]) -> float:
    return cosine_distance(left, right) if kind == "cosine" else l2_distance(left, right)


def nearest(
    query: Sequence[float], vectors: Sequence[Sequence[float]], k: int, kind: Distance
) -> list[tuple[int, float]]:
    """Exact k nearest neighbours as ``(index, distance)``, ties broken by index."""
    if not 1 <= k <= len(vectors):
        raise ValueError("k must be between 1 and the number of vectors.")
    scored = sorted(
        ((index, distance(kind, query, vector)) for index, vector in enumerate(vectors)),
        key=lambda pair: (pair[1], pair[0]),
    )
    return scored[:k]
