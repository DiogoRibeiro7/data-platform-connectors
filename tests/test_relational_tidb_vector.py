"""Vector helpers with synthetic vectors only (no embedding API is ever called)."""

from __future__ import annotations

import math

import pytest

from data_platform_connectors.relational.tidb import vector


def test_literals_round_trip() -> None:
    values = (0.5, -0.25, 1.0, 0.0)
    literal = vector.vector_literal(values)
    assert literal == "[0.5,-0.25,1.0,0.0]"
    assert vector.parse_vector(literal) == values
    assert vector.parse_vector(b"[1, 2.5e-1]") == (1.0, 0.25)
    assert vector.parse_vector("[]") == ()


@pytest.mark.parametrize("bad", [[], [math.nan], [math.inf], [True], ["1"]])
def test_invalid_vectors_are_rejected(bad: list[object]) -> None:
    with pytest.raises(ValueError):
        vector.vector_literal(bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", ["1,2", "[1,,2]", "[a]", "[1] ; DROP", 7])
def test_parse_rejects_non_vectors(bad: object) -> None:
    with pytest.raises(ValueError):
        vector.parse_vector(bad)


def test_synthetic_vectors_are_deterministic_and_float32_exact() -> None:
    first = vector.synthetic_vectors(16, 8, seed="s")
    assert first == vector.synthetic_vectors(16, 8, seed="s")
    assert first != vector.synthetic_vectors(16, 8, seed="t")
    for item in first:
        assert len(item) == 8
        assert vector.float32(item) == item
        assert all(-1.0 <= value <= 1.0 for value in item)
        assert any(item)


def test_float32_recovers_shortest_float32_text() -> None:
    exact = 341 / 1024
    printed = 0.33300781  # the shortest text that round-trips to float32
    assert printed != exact
    assert vector.float32([printed]) == (exact,)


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


def test_sql_builders_validate_identifiers() -> None:
    assert vector.column_type(8) == "VECTOR(8)"
    sql = vector.knn_sql("dpl_probe_vectors", "id", "embedding", "cosine", 5)
    assert sql == (
        "SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
        "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5"
    )
    assert vector.index_sql("t", "vidx", "embedding", "l2") == (
        "ALTER TABLE `t` ADD VECTOR INDEX `vidx` ((VEC_L2_DISTANCE(`embedding`))) USING HNSW"
    )
    with pytest.raises(ValueError):
        vector.knn_sql("t; DROP", "id", "embedding", "cosine", 5)
    with pytest.raises(ValueError):
        vector.knn_sql("t", "id", "embedding", "cosine", 0)
    with pytest.raises(ValueError):
        vector.column_type(0)
