"""Vector helpers with synthetic vectors only (no embedding API is ever called)."""

from __future__ import annotations

import hashlib
import math
import struct
from collections.abc import Sequence

import pytest

from data_platform_connectors import vector


def _float32(values: Sequence[float]) -> tuple[float, ...]:
    """``values`` after a round trip through IEEE single precision."""
    layout = f"<{len(values)}f"
    return tuple(struct.unpack(layout, struct.pack(layout, *values)))


@pytest.mark.parametrize("bad", [[], [math.nan], [math.inf], [True], ["1"]])
def test_invalid_vectors_are_rejected(bad: list[object]) -> None:
    with pytest.raises(ValueError):
        vector.validate(bad)  # type: ignore[arg-type]


def test_valid_vectors_become_float_tuples() -> None:
    assert vector.validate([1, 2.5, -0.25]) == (1.0, 2.5, -0.25)
    assert all(type(value) is float for value in vector.validate([1, 2]))
    assert len(vector.validate([0.0] * vector.MAX_DIMENSIONS)) == vector.MAX_DIMENSIONS
    with pytest.raises(ValueError, match=r"^A vector needs 1 to 16383 dimensions\.$"):
        vector.validate([0.0] * (vector.MAX_DIMENSIONS + 1))


@pytest.mark.parametrize("dimensions", [0, 16_384, -1, True, 2.0, "8"])
def test_dimensions_are_integers_from_1_to_the_limit(dimensions: object) -> None:
    with pytest.raises(ValueError, match=r"^Dimensions must be 1 to 16383\.$"):
        vector.check_dimensions(dimensions)  # type: ignore[arg-type]
    assert vector.check_dimensions(1) == 1
    assert vector.check_dimensions(16_383) == 16_383


def test_synthetic_vectors_are_deterministic_and_float32_exact() -> None:
    first = vector.synthetic_vectors(16, 8, seed="s")
    assert first == vector.synthetic_vectors(16, 8, seed="s")
    assert first != vector.synthetic_vectors(16, 8, seed="t")
    for item in first:
        assert len(item) == 8
        assert _float32(item) == item
        assert all(-1.0 <= value <= 1.0 for value in item)
        assert any(item)


@pytest.mark.parametrize(("count", "dimensions"), [(0, 1), (100_001, 1), (1, 0), (1, 16_384)])
def test_synthetic_vectors_are_bounded(count: int, dimensions: int) -> None:
    with pytest.raises(ValueError):
        vector.synthetic_vectors(count, dimensions)


def test_an_all_zero_draw_becomes_a_unit_vector() -> None:
    """Cosine distance needs a non-zero vector, so an all-zero draw is replaced."""
    row = 1105
    digest = hashlib.sha256(f"dpl:{row}:0".encode()).digest()
    assert int.from_bytes(digest[:2], "big") % 2049 == 1024  # this draw is exactly zero
    assert vector.synthetic_vectors(row + 1, 1)[row] == (1.0,)


def test_distances_and_exact_ranking() -> None:
    assert vector.cosine_distance([1, 0], [0, 1]) == pytest.approx(1.0)
    assert vector.cosine_distance([1, 1], [2, 2]) == pytest.approx(0.0)
    assert vector.l2_distance([0, 0], [3, 4]) == pytest.approx(5.0)
    with pytest.raises(ValueError):
        vector.cosine_distance([0, 0], [1, 1])
    with pytest.raises(ValueError):
        vector.l2_distance([1], [1, 2])
    vectors = [(1.0, 0.0), (0.0, 1.0), (1.0, 0.0), (0.7, 0.7)]
    ranked = vector.nearest((1.0, 0.0), vectors, 3, "cosine")
    assert [index for index, _ in ranked] == [0, 2, 3]
    with pytest.raises(ValueError):
        vector.nearest((1.0, 0.0), vectors, 5, "l2")


def test_distance_dispatches_on_the_kind() -> None:
    left, right = [1.0, 2.0, 3.0], [-3.0, -2.0, -1.0]
    assert vector.distance("cosine", left, right) == vector.cosine_distance(left, right)
    assert vector.distance("l2", left, right) == vector.l2_distance(left, right)
