"""MotherDuck settings: token-only authentication, never in a URI, SQL statement or log.

Names (``.env.motherduck``):

* ``MOTHERDUCK_TOKEN`` - an access token, passed to DuckDB only through the connection's
  ``config`` mapping (never ``md:?motherduck_token=...``, never ``SET motherduck_token``);
* ``MOTHERDUCK_ORGANIZATION`` - informational (the organisation the token belongs to);
* ``MOTHERDUCK_DATABASE`` - required, a plain identifier; ``MOTHERDUCK_SCHEMA`` - default
  ``main``;
* ``MOTHERDUCK_URI`` - optional. ``md:${MOTHERDUCK_DATABASE}`` is a template that documents
  the URI and is never used; a literal ``md:<database>`` must name the same database. Any URI
  that carries or references a token is rejected.

A MotherDuck connection opened without a token starts an interactive browser login and
waits for it, so a missing or malformed token is a configuration error raised before any
connection is attempted.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qsl

from data_platform_core.config.environment import ResolvedSettings, load_settings
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.secrets import Secret

PROVIDER_FILE = "motherduck"
PROVIDER_ID = "motherduck"

TOKEN = "MOTHERDUCK_TOKEN"
ORGANIZATION = "MOTHERDUCK_ORGANIZATION"
DATABASE = "MOTHERDUCK_DATABASE"
SCHEMA = "MOTHERDUCK_SCHEMA"
URI = "MOTHERDUCK_URI"
NAMES = (TOKEN, ORGANIZATION, DATABASE, SCHEMA, URI)
TEMPLATE_REFERENCES = frozenset({DATABASE, SCHEMA, ORGANIZATION})

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
_ORGANIZATION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_TOKEN = re.compile(r"[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}")
_TEMPLATE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RESERVED = frozenset(
    {"memory", "system", "temp", "main", "md_information_schema", "sample_data", "my_db"}
)
_URI_OPTIONS = frozenset({"saas_mode", "attach_mode", "dbinstance_inactivity_ttl"})


@dataclass(frozen=True, slots=True)
class TokenExpiry:
    """``expires`` (with a time), ``no-expiry-claim`` (valid until revoked) or ``unknown``."""

    status: str
    expires_at: datetime | None = None

    def describe(self) -> dict[str, object]:
        return {
            "status": self.status,
            "expires_at": self.expires_at.isoformat(timespec="seconds")
            if self.expires_at
            else None,
        }


@dataclass(frozen=True, slots=True)
class MotherDuckSettings:
    """A validated MotherDuck target; ``repr`` and :meth:`describe` never show the token."""

    token: Secret
    database: str
    schema: str
    organization: str | None
    sources: Mapping[str, str] = field(repr=False)

    def uri(self, *, saas_mode: bool, with_database: bool = True) -> str:
        """``md:<database>`` (or ``md:``); SaaS mode refuses local file and extension access."""
        target = self.database if with_database else ""
        return f"md:{target}" + ("?saas_mode=true" if saas_mode else "")

    def connection_config(self) -> dict[str, str]:
        """The DuckDB ``config`` mapping that carries the token (never a URI parameter)."""
        return {"motherduck_token": self.token.reveal(), "custom_user_agent": "data-platform-lab"}

    def token_expiry(self) -> TokenExpiry:
        """The token's expiry from its JWT ``exp`` claim, decoded locally.

        No signature check and no network call; only the expiry is kept. MotherDuck tokens
        created without a TTL carry no ``exp`` claim and stay valid until revoked.
        """
        try:
            payload = self.token.reveal().split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        except (ValueError, IndexError):
            return TokenExpiry("unknown")  # Not a readable JWT payload.
        if not isinstance(claims, dict):
            return TokenExpiry("unknown")
        expiry = claims.get("exp")
        if expiry is None:
            return TokenExpiry("no-expiry-claim")
        if isinstance(expiry, int) and not isinstance(expiry, bool):
            try:
                return TokenExpiry("expires", datetime.fromtimestamp(expiry, UTC))
            except (OverflowError, OSError, ValueError):
                pass
        return TokenExpiry("unknown")

    def describe(self) -> dict[str, object]:
        return {
            "provider": PROVIDER_ID,
            "organization": self.organization,
            "database": self.database,
            "schema": self.schema,
            "token": "***",
            "token_expiry": self.token_expiry().describe(),
            "sources": dict(self.sources),
        }


def _check_uri(value: str, database: str | None, invalid: list[str]) -> None:
    references = set(_TEMPLATE.findall(value))
    lowered = value.lower()
    if "token" in lowered or TOKEN in references:
        invalid.append(URI)  # A URI never carries or references a token.
        return
    if references:
        if not references <= TEMPLATE_REFERENCES:
            invalid.append(URI)
        return
    if not lowered.startswith("md:"):
        invalid.append(URI)
        return
    path, _, query = value[3:].partition("?")
    try:
        options = dict(parse_qsl(query, strict_parsing=bool(query)))
    except ValueError:
        invalid.append(URI)
        return
    if set(options) - _URI_OPTIONS or (path and path != database):
        invalid.append(URI)


def _check_target(
    resolved: ResolvedSettings, missing: list[str], invalid: list[str]
) -> tuple[str | None, str]:
    database = resolved.get(DATABASE)
    if database is None:
        missing.append(DATABASE)
    elif not _IDENTIFIER.fullmatch(database) or database.lower() in _RESERVED:
        invalid.append(DATABASE)
    schema = resolved.get(SCHEMA) or "main"
    if not _IDENTIFIER.fullmatch(schema) or schema.lower() in {
        "information_schema",
        "pg_catalog",
    }:
        invalid.append(SCHEMA)
    return database, schema


def resolve_target(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> tuple[str, str]:
    """Database and schema only, for previews that never connect (the token is not needed)."""
    resolved = load_settings(
        (DATABASE, SCHEMA), providers=(PROVIDER_FILE,), environ=environ, root=root
    )
    missing: list[str] = []
    invalid: list[str] = []
    database, schema = _check_target(resolved, missing, invalid)
    if missing or invalid:
        raise ConfigurationError(
            "The MotherDuck target is incomplete or invalid.",
            missing=tuple(missing),
            invalid=tuple(invalid),
        )
    assert database is not None
    return database, schema


def resolve_motherduck(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> MotherDuckSettings:
    """Resolve the MotherDuck target; incomplete, unsafe or conflicting settings are refused."""
    resolved = load_settings(NAMES, providers=(PROVIDER_FILE,), environ=environ, root=root)
    missing: list[str] = []
    invalid: list[str] = []
    token = resolved.get(TOKEN)
    if token is None:
        missing.append(TOKEN)
    elif not _TOKEN.fullmatch(token):
        invalid.append(TOKEN)
    database, schema = _check_target(resolved, missing, invalid)
    organization = resolved.get(ORGANIZATION)
    if organization is not None and not _ORGANIZATION.fullmatch(organization):
        invalid.append(ORGANIZATION)
    uri = resolved.get(URI)
    if uri is not None:
        _check_uri(uri, database, invalid)
    if missing or invalid:
        raise ConfigurationError(
            "MotherDuck settings are incomplete, invalid or unsafe.",
            missing=tuple(missing),
            invalid=tuple(dict.fromkeys(invalid)),
        )
    assert token is not None and database is not None
    sources = {
        name: label
        for name in (TOKEN, ORGANIZATION, DATABASE, SCHEMA, URI)
        if (label := resolved.source(name)) is not None
    }
    return MotherDuckSettings(Secret(token), database, schema, organization, sources)
