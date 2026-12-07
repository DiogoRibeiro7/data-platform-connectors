"""The provider CLIs' shared pieces: the installed source resolver and the default cache."""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest
from data_platform_core import tables

from data_platform_connectors.cli import support
from data_platform_connectors.cli.support import install_source_resolver, pinned_source

CATALOG = "c" * 64
PARQUET = "0" * 64
SOURCE = tables.SourceTable(
    dataset_id="example-dataset.sector_year",
    name="sector_year",
    columns=(("geo", "VARCHAR"), ("value", "DOUBLE")),
    keys=("geo",),
    catalog_sha256=CATALOG,
    parquet_sha256=PARQUET,
    rows=(("PT", 1.5),),
)


@pytest.fixture
def no_services() -> Iterator[None]:
    """Remove the installed resolver for one test, then put it back."""
    resolver = install_source_resolver(None)
    try:
        yield
    finally:
        install_source_resolver(resolver)


def test_pinned_source_passes_the_pins_to_the_installed_resolver(no_services: None) -> None:
    calls: list[tuple[object, ...]] = []

    def resolver(
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Mapping[str, str] | None,
        root: Path | None,
    ) -> tuple[tables.SourceTable, int]:
        calls.append((dataset_id, catalog_sha256, parquet_sha256, backend, cache_root))
        calls.append((environ, root))
        return SOURCE, 4096

    install_source_resolver(resolver)
    args = argparse.Namespace(
        dataset=SOURCE.dataset_id,
        catalog=CATALOG,
        parquet=PARQUET,
        backend="r2",
        cache_root=Path("cache"),
    )
    assert pinned_source(args, {"A": "1"}, Path("root")) == (SOURCE, 4096)
    assert calls == [
        (SOURCE.dataset_id, CATALOG, PARQUET, "r2", Path("cache")),
        ({"A": "1"}, Path("root")),
    ]


def test_without_installed_services_the_cli_helpers_fail_loudly(no_services: None) -> None:
    args = argparse.Namespace(
        dataset=SOURCE.dataset_id,
        catalog=CATALOG,
        parquet=PARQUET,
        backend="cache",
        cache_root=Path("cache"),
    )
    with pytest.raises(RuntimeError, match="No source resolver is installed"):
        pinned_source(args, {}, None)


def test_the_default_cache_names_no_deployment() -> None:
    cache = support.DEFAULT_CACHE
    assert cache == Path.home() / ".cache/data-platform-connectors/sources"


def test_the_default_cache_is_read_when_the_arguments_are_added(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deployment sets ``DEFAULT_CACHE`` once at start-up; later parsers use its value."""
    pins = ["--dataset", SOURCE.dataset_id, "--catalog", CATALOG, "--parquet", PARQUET]
    monkeypatch.setattr(support, "DEFAULT_CACHE", tmp_path / "sources")
    parser = argparse.ArgumentParser()
    support.add_pin_arguments(parser)
    assert parser.parse_args(pins).cache_root == tmp_path / "sources"
    assert parser.parse_args([*pins, "--cache-root", "elsewhere"]).cache_root == Path("elsewhere")
