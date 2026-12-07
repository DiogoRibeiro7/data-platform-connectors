"""MongoDB settings: one connection string built at runtime, never stored or printed.

Canonical names (``.env.mongodb``):

* ``MONGODB_HOST`` - the Atlas SRV host, e.g. ``<cluster>.<id>.mongodb.net``;
* ``MONGODB_USERNAME`` / ``MONGODB_PASSWORD`` - one database user (no separate reader and
  writer copies); both are URL-encoded when the URI is built;
* ``MONGODB_DATABASE`` - required; never guessed;
* ``MONGODB_CLUSTER`` - optional, sent as the ``appName``;
* ``MONGODB_CONNECT_TIMEOUT_MS``, ``MONGODB_SOCKET_TIMEOUT_MS``, ``MONGODB_MAX_POOL_SIZE``.

``MONGODB_URI`` is a *derived template* when it contains ``${...}``: it documents how the
URI is formed and is never used to connect (it may only reference the names above). A
literal ``MONGODB_URI`` is accepted as an explicit full URI.

Legacy names ``ONS_PAY_MONGODB_URI`` and ``ONS_PAY_MONGODB_DATABASE`` remain accepted.
Precedence is deterministic: canonical parts, then a literal ``MONGODB_URI``, then the
legacy URI. Every source that is set must agree on host, user and database; any
disagreement is rejected instead of silently choosing one.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal
from urllib.parse import parse_qsl, quote_plus, unquote, urlsplit

from data_platform_core.config.environment import load_settings
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.hosts import is_loopback
from data_platform_core.config.secrets import Secret

PROVIDER_FILE = "mongodb"
PROVIDER_ID = "mongodb-atlas"

CLUSTER = "MONGODB_CLUSTER"
HOST = "MONGODB_HOST"
DATABASE = "MONGODB_DATABASE"
USERNAME = "MONGODB_USERNAME"
PASSWORD = "MONGODB_PASSWORD"
URI = "MONGODB_URI"
CONNECT_TIMEOUT = "MONGODB_CONNECT_TIMEOUT_MS"
SOCKET_TIMEOUT = "MONGODB_SOCKET_TIMEOUT_MS"
MAX_POOL = "MONGODB_MAX_POOL_SIZE"
LEGACY_URI = "ONS_PAY_MONGODB_URI"
LEGACY_DATABASE = "ONS_PAY_MONGODB_DATABASE"
NAMES = (
    CLUSTER,
    HOST,
    DATABASE,
    USERNAME,
    PASSWORD,
    URI,
    CONNECT_TIMEOUT,
    SOCKET_TIMEOUT,
    MAX_POOL,
    LEGACY_URI,
    LEGACY_DATABASE,
)
TEMPLATE_REFERENCES = frozenset({HOST, USERNAME, PASSWORD, DATABASE, CLUSTER})

Deployment = Literal["atlas", "local"]
_ATLAS_HOST = re.compile(r"(?=.{1,253}$)[a-z0-9-]+(?:\.[a-z0-9-]+)*\.mongodb\.net")
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "mongodb"})
_DATABASE = re.compile(r"[A-Za-z0-9_-]{1,63}")
_RESERVED = frozenset({"admin", "local", "config"})
_CLUSTER = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,63}")
_TEMPLATE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True, slots=True)
class _ParsedUri:
    scheme: str
    host: str
    username: str | None
    database: str | None
    tls: bool


def _parse_uri(value: str, name: str) -> _ParsedUri:
    """Parse a MongoDB URI without ever including it in an error."""
    try:
        parts = urlsplit(value)
        hostname = parts.hostname
        username = parts.username
        options = dict(parse_qsl(parts.query))
    except ValueError:
        raise ConfigurationError("A MongoDB URI is malformed.", invalid=(name,)) from None
    if parts.scheme not in {"mongodb", "mongodb+srv"} or not hostname or parts.fragment:
        raise ConfigurationError("A MongoDB URI is malformed.", invalid=(name,))
    database = parts.path.lstrip("/") or None
    tls_option = (options.get("tls") or options.get("ssl") or "").lower() == "true"
    return _ParsedUri(
        scheme=parts.scheme,
        host=hostname.lower(),
        username=None if username is None else unquote(username),
        database=database,
        tls=parts.scheme == "mongodb+srv" or tls_option,
    )


def _deployment(host: str) -> Deployment | None:
    if _ATLAS_HOST.fullmatch(host):
        return "atlas"
    if host in _LOCAL_HOSTS or is_loopback(host):
        return "local"
    return None


@dataclass(frozen=True, slots=True)
class MongoSettings:
    """A validated connection; ``repr`` and :meth:`describe` show no host, user or secret."""

    uri: Secret
    host: str = field(repr=False)
    database: str
    deployment: Deployment
    cluster: str | None
    username: str | None = field(repr=False)
    connect_timeout_ms: int
    socket_timeout_ms: int
    max_pool_size: int
    source: str
    sources: Mapping[str, str] = field(repr=False)
    legacy_settings: tuple[str, ...] = ()

    def client_options(self) -> dict[str, object]:
        """Keyword arguments for ``pymongo.MongoClient`` besides the URI."""
        return {
            "connectTimeoutMS": self.connect_timeout_ms,
            "serverSelectionTimeoutMS": self.connect_timeout_ms,
            "socketTimeoutMS": self.socket_timeout_ms,
            "maxPoolSize": self.max_pool_size,
            "appname": self.cluster or "data-platform-lab",
            "retryWrites": True,
            "retryReads": True,
            "w": "majority",
        }

    def describe(self) -> dict[str, object]:
        return {
            "provider": PROVIDER_ID if self.deployment == "atlas" else "mongodb",
            "deployment": self.deployment,
            "cluster": self.cluster,
            "host": "atlas-srv" if self.deployment == "atlas" else "local",
            "database": self.database,
            "user": None if self.username is None else "***",
            "tls": self.deployment == "atlas",
            "uri_source": self.source,
            "sources": dict(self.sources),
            "legacy_settings": list(self.legacy_settings),
        }


def _int(value: str | None, name: str, low: int, high: int, default: int, bad: list[str]) -> int:
    if value is None:
        return default
    if value.isdigit() and low <= int(value) <= high:
        return int(value)
    bad.append(name)
    return default


def resolve_mongodb(
    *,
    environ: Mapping[str, str] | None = None,
    root: Path | None = None,
    allow_legacy: bool = True,
    require_atlas: bool = False,
) -> MongoSettings:
    """Resolve one MongoDB connection, rejecting incomplete, unsafe or conflicting settings."""
    resolved = load_settings(NAMES, providers=(PROVIDER_FILE,), environ=environ, root=root)
    missing: list[str] = []
    invalid: list[str] = []
    legacy: list[str] = []

    template = resolved.get(URI)
    literal_uri: str | None = None
    if template is not None:
        references = set(_TEMPLATE.findall(template))
        if references:
            if not references <= TEMPLATE_REFERENCES:
                invalid.append(URI)
        else:
            literal_uri = template
    legacy_uri = resolved.get(LEGACY_URI) if allow_legacy else None
    if not allow_legacy and resolved.get(LEGACY_URI) is not None:
        invalid.append(LEGACY_URI)

    host = resolved.get(HOST)
    username = resolved.get(USERNAME)
    password = resolved.get(PASSWORD)
    if (username is None) != (password is None):
        missing.append(USERNAME if username is None else PASSWORD)

    candidates: list[tuple[str, _ParsedUri]] = []
    for name, value in ((URI, literal_uri), (LEGACY_URI, legacy_uri)):
        if value is None:
            continue
        try:
            candidates.append((name, _parse_uri(value, name)))
        except ConfigurationError:
            invalid.append(name)

    uri: str | None = None
    source = ""
    parsed: _ParsedUri | None = None
    canonical = host is not None and username is not None and password is not None
    if host is not None and not _ATLAS_HOST.fullmatch(host.lower()):
        invalid.append(HOST)
    elif canonical:
        assert host is not None and username is not None and password is not None
        parsed = _ParsedUri("mongodb+srv", host.lower(), username, None, True)
        uri = f"mongodb+srv://{quote_plus(username)}:{quote_plus(password)}@{host.lower()}/"
        source = "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD"
    elif candidates:
        name, parsed = candidates[0]
        uri = literal_uri if name == URI else legacy_uri
        source = name
    elif host is None and username is None:
        missing.extend((HOST, USERNAME, PASSWORD))
    elif host is None:
        missing.append(HOST)

    # Every configured source must describe the same deployment and user.
    if parsed is not None:
        for name, other in candidates:
            if other.host != parsed.host or (
                other.username is not None
                and parsed.username is not None
                and other.username != parsed.username
            ):
                invalid.append(name)
            if name == LEGACY_URI:
                legacy.append(LEGACY_URI)

    databases = {
        name: value
        for name, value in (
            (DATABASE, resolved.get(DATABASE)),
            (LEGACY_DATABASE, resolved.get(LEGACY_DATABASE) if allow_legacy else None),
        )
        if value is not None
    }
    for name, other in candidates:
        if other.database is not None:
            databases[name] = other.database
    if LEGACY_DATABASE in databases:
        legacy.append(LEGACY_DATABASE)
    if not databases:
        missing.append(DATABASE)
    elif len(set(databases.values())) > 1:
        invalid.extend(sorted(databases))
    database = next(iter(databases.values()), "")
    if databases and (not _DATABASE.fullmatch(database) or database.lower() in _RESERVED):
        invalid.append(DATABASE if DATABASE in databases else next(iter(databases)))

    deployment = None if parsed is None else _deployment(parsed.host)
    if parsed is not None:
        if deployment is None:
            invalid.append(HOST if source.startswith(HOST) else source)
        elif deployment == "atlas" and not parsed.tls:
            invalid.append(source)  # Atlas connections must use TLS.
        elif require_atlas and deployment != "atlas":
            invalid.append(HOST if source.startswith(HOST) else source)

    cluster = resolved.get(CLUSTER)
    if cluster is not None and not _CLUSTER.fullmatch(cluster):
        invalid.append(CLUSTER)
    connect_timeout = _int(
        resolved.get(CONNECT_TIMEOUT), CONNECT_TIMEOUT, 1_000, 120_000, 10_000, invalid
    )
    socket_timeout = _int(
        resolved.get(SOCKET_TIMEOUT), SOCKET_TIMEOUT, 1_000, 600_000, 30_000, invalid
    )
    pool = _int(resolved.get(MAX_POOL), MAX_POOL, 1, 100, 10, invalid)

    if missing or invalid:
        raise ConfigurationError(
            "MongoDB settings are incomplete, invalid or conflicting.",
            missing=tuple(dict.fromkeys(missing)),
            invalid=tuple(dict.fromkeys(invalid)),
        )
    assert uri is not None and parsed is not None and deployment is not None
    sources = {
        name: label
        for name in (HOST, USERNAME, DATABASE, CLUSTER, URI, LEGACY_URI, LEGACY_DATABASE)
        if (label := resolved.source(name)) is not None
    }
    return MongoSettings(
        uri=Secret(uri),
        host=parsed.host,
        database=database,
        deployment=deployment,
        cluster=cluster,
        username=parsed.username,
        connect_timeout_ms=connect_timeout,
        socket_timeout_ms=socket_timeout,
        max_pool_size=pool,
        source=source,
        sources=sources,
        legacy_settings=tuple(dict.fromkeys(legacy)),
    )


# Atlas Administration API (service account) -------------------------------------------
#
# Used only to verify the cluster tier before hosted writes and to add a temporary,
# self-expiring network access entry for a CI runner. The service account needs the project
# roles "Project Read Only" and "Project Network Access Manager" and nothing more.

ATLAS_PROJECT_ID = "MONGODB_ATLAS_PROJECT_ID"
ATLAS_CLIENT_ID = "MONGODB_ATLAS_CLIENT_ID"
ATLAS_CLIENT_SECRET = "MONGODB_ATLAS_CLIENT_SECRET"
ATLAS_NAMES = (ATLAS_PROJECT_ID, ATLAS_CLIENT_ID, ATLAS_CLIENT_SECRET, CLUSTER)
_PROJECT_ID = re.compile(r"[0-9a-f]{24}")
_TOKENISH = re.compile(r"[A-Za-z0-9_.~-]{8,256}")


@dataclass(frozen=True, slots=True)
class AtlasApiSettings:
    """Service-account credentials for one project and cluster; ``repr`` shows no secret."""

    project_id: str = field(repr=False)
    cluster: str
    client_id: Secret
    client_secret: Secret

    def describe(self) -> dict[str, object]:
        return {"project_id": "configured", "cluster": self.cluster, "client": "***"}


def resolve_atlas_api(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> AtlasApiSettings | None:
    """The Administration API settings, ``None`` when none is set, or an error if partial."""
    resolved = load_settings(ATLAS_NAMES, providers=(PROVIDER_FILE,), environ=environ, root=root)
    project = resolved.get(ATLAS_PROJECT_ID)
    client_id = resolved.get(ATLAS_CLIENT_ID)
    client_secret = resolved.get(ATLAS_CLIENT_SECRET)
    if project is None and client_id is None and client_secret is None:
        return None
    missing = [
        name
        for name, value in (
            (ATLAS_PROJECT_ID, project),
            (ATLAS_CLIENT_ID, client_id),
            (ATLAS_CLIENT_SECRET, client_secret),
            (CLUSTER, resolved.get(CLUSTER)),
        )
        if value is None
    ]
    invalid = [
        name
        for name, value, pattern in (
            (ATLAS_PROJECT_ID, project, _PROJECT_ID),
            (ATLAS_CLIENT_ID, client_id, _TOKENISH),
            (ATLAS_CLIENT_SECRET, client_secret, _TOKENISH),
            (CLUSTER, resolved.get(CLUSTER), _CLUSTER),
        )
        if value is not None and not pattern.fullmatch(value)
    ]
    if missing or invalid:
        raise ConfigurationError(
            "Atlas Administration API settings are incomplete or invalid.",
            missing=tuple(missing),
            invalid=tuple(invalid),
        )
    assert project is not None and client_id is not None and client_secret is not None
    cluster = resolved.get(CLUSTER)
    assert cluster is not None
    return AtlasApiSettings(project, cluster, Secret(client_id), Secret(client_secret))
