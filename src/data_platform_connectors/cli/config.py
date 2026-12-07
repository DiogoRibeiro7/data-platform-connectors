"""Inspect configuration without printing values: files, roles, providers and quotas.

``check`` is the early-validation step for workflows: it resolves exactly the settings an
operation needs, validates their shape, and exits 2 naming what is missing or invalid,
before any client, network connection or write.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from pathlib import Path

from data_platform_core.config.environment import (
    default_root,
    find_environment_root,
    load_settings,
    present_names,
)
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Basis, Capability, Measurement

from data_platform_connectors.object_storage.roles import (
    StorageRole,
    describe_roles,
    resolve_object_store,
)
from data_platform_connectors.providers.registry import PROVIDERS, assess, providers_for

EXIT_CONFIGURATION = 2


def _emit(payload: object) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True))


def _read_measurements(path: Path) -> list[Measurement]:
    """Read ``[{"provider", "metric", "value", "unit", "method", "measured_at"?, "basis"?}]``."""
    try:
        records = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise ConfigurationError(f"Cannot read measurements from {path.name}.") from None
    if not isinstance(records, list):
        raise ConfigurationError("Measurements must be a JSON list.")
    measurements: list[Measurement] = []
    for record in records:
        if not isinstance(record, dict):
            raise ConfigurationError("Each measurement must be a JSON object.")
        value = record.get("value")
        if value is not None and (isinstance(value, bool) or not isinstance(value, int | float)):
            raise ConfigurationError("A measurement value must be a number or null.")
        fields = ("provider", "metric", "unit", "method")
        if not all(isinstance(record.get(name), str) and record[name] for name in fields):
            raise ConfigurationError("Each measurement needs provider, metric, unit and method.")
        measured_at = record.get("measured_at")
        basis = record.get("basis", Basis.MEASURED.value)
        if basis not in {item.value for item in Basis}:
            raise ConfigurationError(
                "A measurement basis must be measured, lower-bound or estimated."
            )
        measurements.append(
            Measurement(
                provider_id=record["provider"],
                metric=record["metric"],
                value=None if value is None else float(value),
                unit=record["unit"],
                method=record["method"],
                measured_at=measured_at if isinstance(measured_at, str) else None,
                basis=Basis(basis),
            )
        )
    return measurements


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Run one value-free configuration inspection."""
    parser = argparse.ArgumentParser(prog="data-platform-lab config", allow_abbrev=False)
    commands = parser.add_subparsers(dest="operation", required=True)
    files = commands.add_parser("files", help="Show which environment files define which names.")
    files.add_argument("--provider", action="append", default=[], help="e.g. r2, neon, tidb")
    check = commands.add_parser("check", help="Validate the settings one operation needs.")
    target = check.add_mutually_exclusive_group(required=True)
    target.add_argument("--role", choices=[role.value for role in StorageRole])
    target.add_argument("--names", nargs="+", metavar="NAME")
    check.add_argument("--provider", action="append", default=[])
    check.add_argument("--bucket")
    check.add_argument("--endpoint")
    check.add_argument(
        "--no-legacy",
        action="store_true",
        help="Reject AWS_* credentials and DPL_S3_* locations (hosted workflows).",
    )
    check.add_argument(
        "--require-least-privilege",
        action="store_true",
        help="Fail when a role would fall back to broader credentials.",
    )
    commands.add_parser("roles", help="List object-storage roles and their setting names.")
    providers = commands.add_parser("providers", help="List providers and capability evidence.")
    providers.add_argument("--capability", choices=[item.value for item in Capability])
    quota = commands.add_parser("quota", help="Compare documented quotas with measurements.")
    quota.add_argument("--measurements", type=Path)
    quota.add_argument("--provider", choices=sorted(PROVIDERS))
    args = parser.parse_args(argv)

    try:
        if args.operation == "files":
            root = find_environment_root(environ=environ)
            listing = present_names(root, args.provider) if root is not None else {}
            _emit({"root": None if root is None else str(root), "files": listing})
        elif args.operation == "check":
            root = default_root(environ)
            if args.role is not None:
                settings = resolve_object_store(
                    StorageRole(args.role),
                    environ=environ,
                    root=root,
                    bucket=args.bucket,
                    endpoint=args.endpoint,
                    allow_legacy_credentials=not args.no_legacy,
                    allow_legacy_locations=not args.no_legacy,
                )
                if args.require_least_privilege and not settings.least_privilege:
                    raise ConfigurationError(
                        f"Role {args.role} would use broader credentials than it needs.",
                        invalid=settings.credential_names,
                    )
                _emit({"status": "valid", **settings.describe()})
            else:
                resolved = load_settings(
                    args.names, providers=args.provider, environ=environ, root=root
                )
                missing = tuple(name for name in args.names if resolved.get(name) is None)
                if missing:
                    raise ConfigurationError("Required settings are missing.", missing=missing)
                _emit({"status": "valid", "sources": resolved.describe()})
        elif args.operation == "roles":
            _emit({"roles": describe_roles()})
        elif args.operation == "providers":
            if args.capability is not None:
                offered = providers_for(Capability(args.capability))
                _emit(
                    {
                        "capability": args.capability,
                        "providers": [
                            {"provider": name, "evidence": evidence.value}
                            for name, evidence in offered
                        ],
                    }
                )
            else:
                _emit({"providers": [item.describe() for item in PROVIDERS.values()]})
        else:
            measurements = _read_measurements(args.measurements) if args.measurements else []
            assessments = [
                item.describe()
                for item in assess(measurements)
                if args.provider is None or item.provider_id == args.provider
            ]
            _emit({"assessments": assessments})
    except ConfigurationError as error:
        print(json.dumps({"status": "invalid", **error.describe()}, sort_keys=True))
        parser.exit(EXIT_CONFIGURATION)
    except (KeyError, ValueError) as error:
        parser.exit(EXIT_CONFIGURATION, f"{error}\n")


if __name__ == "__main__":
    main()
