"""Shared pieces of the provider CLIs (tidb, mongodb, motherduck): pins, output, exit codes.

Resolving pins needs the research catalogue, which sits above the provider packages, so
:func:`pinned_source` delegates to a :class:`SourceResolver` that the ``data-platform-lab``
entry point installs with :func:`install_source_resolver`.
"""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol

from data_platform_core.errors import Rejected as Rejected
from data_platform_core.tables import SourceTable

EXIT_CONFIGURATION = 2
EXIT_DATABASE = 3
EXIT_REJECTED = 4
LARGE_BYTES = 64 * 1024 * 1024
LARGE_ROWS = 1_000_000
DEFAULT_CACHE = Path.home() / ".cache/data-platform-connectors/sources"
"""The default ``--cache-root`` of :func:`add_pin_arguments`, read on every call.

A deployment whose resolver keeps its own cache sets this once at start-up.
"""


class SourceResolver(Protocol):
    """Resolves exact catalogue and Parquet pins to a verified table and its size in bytes.

    A resolver refuses invalid pins and unverifiable artifacts with a
    :class:`~data_platform_core.tables.PublicationError` and missing settings with a
    :class:`~data_platform_core.config.errors.ConfigurationError`: the failures every provider
    CLI already reports.
    """

    def __call__(
        self,
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Mapping[str, str] | None,
        root: Path | None,
    ) -> tuple[SourceTable, int]:
        """Return the table these pins select and the size of its Parquet file in bytes."""


_resolver: SourceResolver | None = None


def emit(payload: Mapping[str, object], output: Path | None = None) -> None:
    """Print one JSON document and optionally keep a copy (reports hold no values)."""
    text = json.dumps(payload, indent=2, sort_keys=True, default=str)
    print(text)
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text + "\n", encoding="utf-8")


def in_github_actions(environ: Mapping[str, str] | None) -> bool:
    return (os.environ if environ is None else environ).get("GITHUB_ACTIONS") == "true"


def add_pin_arguments(parser: argparse.ArgumentParser) -> None:
    """Exact catalogue and Parquet pins; the source is never an implicit latest."""
    parser.add_argument("--dataset", required=True, help="e.g. gdp-resilience.wdi_observations")
    parser.add_argument("--catalog", required=True, help="Catalogue SHA-256 (exact pin).")
    parser.add_argument("--parquet", required=True, help="Parquet SHA-256 (exact pin).")
    parser.add_argument("--backend", choices=("r2", "cache"), default="cache")
    parser.add_argument("--cache-root", type=Path, default=DEFAULT_CACHE)


def install_source_resolver(resolver: SourceResolver | None) -> SourceResolver | None:
    """Resolve every later :func:`pinned_source` with ``resolver``; return the one it replaces.

    ``None`` removes the resolver. The ``data-platform-lab`` entry point installs the research
    catalogue's, so the provider packages never import the catalogue themselves.
    """
    global _resolver
    previous, _resolver = _resolver, resolver
    return previous


def pinned_source(
    args: argparse.Namespace, environ: Mapping[str, str] | None, root: Path | None
) -> tuple[SourceTable, int]:
    """Resolve the pins of :func:`add_pin_arguments` through the installed resolver."""
    if _resolver is None:
        raise RuntimeError(
            "No source resolver is installed; the data-platform-lab entry point installs one."
        )
    return _resolver(
        args.dataset,
        args.catalog,
        args.parquet,
        backend=args.backend,
        cache_root=args.cache_root,
        environ=environ,
        root=root,
    )


def is_large(source: SourceTable, size_bytes: int) -> bool:
    return size_bytes > LARGE_BYTES or len(source.rows) > LARGE_ROWS
