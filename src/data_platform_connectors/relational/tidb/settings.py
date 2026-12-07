"""TiDB Cloud Starter settings: one identity per role, TLS always verified.

Each operation asks for exactly one :class:`TidbRole`. Roles never fall back to one another:
a publication job that lacks the writer pair fails instead of borrowing the administrator.

* ``admin`` - ``TIDB_USER`` / ``TIDB_PASSWORD``: the cluster's ``<prefix>.root``. Local DDL and
  identity provisioning only; never uploaded to GitHub.
* ``writer`` - ``TIDB_WRITER_USER`` / ``TIDB_WRITER_PASSWORD``: publication jobs.
* ``reader`` - ``TIDB_READER_USER`` / ``TIDB_READER_PASSWORD``: verification and consumers.

Settings come from ``.env.tidb`` under the usual layering (see :mod:`.environment`). TLS with
certificate and host-name verification is mandatory for every non-loopback host, and on TiDB
Cloud it cannot be switched off. ``TIDB_DATABASE`` is required unless :data:`DEFAULT_DATABASE`
is set.
"""

from __future__ import annotations

import re
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from data_platform_core.config.environment import load_settings
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.hosts import is_loopback as is_loopback
from data_platform_core.config.secrets import Secret

PROVIDER_FILE = "tidb"
PROVIDER_ID = "tidb-starter"
DEFAULT_PORT = 4000
DEFAULT_DATABASE: str | None = None
"""The database when ``TIDB_DATABASE`` is unset; ``None`` makes ``TIDB_DATABASE`` required.

Read on every call, so a deployment may set its own default here.
"""

HOST = "TIDB_HOST"
PORT = "TIDB_PORT"
DATABASE = "TIDB_DATABASE"
VERIFY_CERT = "TIDB_SSL_VERIFY_CERT"
VERIFY_IDENTITY = "TIDB_SSL_VERIFY_IDENTITY"
CA_PATH = "TIDB_CA_PATH"
LOCATION_NAMES = (HOST, PORT, DATABASE, VERIFY_CERT, VERIFY_IDENTITY, CA_PATH)


class TidbRole(StrEnum):
    """The identity an operation connects as."""

    ADMIN = "admin"
    WRITER = "writer"
    READER = "reader"


CREDENTIALS: Mapping[TidbRole, tuple[str, str]] = {
    TidbRole.ADMIN: ("TIDB_USER", "TIDB_PASSWORD"),
    TidbRole.WRITER: ("TIDB_WRITER_USER", "TIDB_WRITER_PASSWORD"),
    TidbRole.READER: ("TIDB_READER_USER", "TIDB_READER_PASSWORD"),
}

_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_HOST = re.compile(rf"(?=.{{1,253}}$){_LABEL}(?:\.{_LABEL})*")
_CLOUD = re.compile(r"gateway\d{2}\.([a-z0-9-]+)\.(?:prod|dev)\.(aws|alicloud)\.tidbcloud\.com")
_DATABASE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
# MySQL and TiDB user names are at most 32 characters; TiDB Cloud adds "<prefix>.".
_USER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,31}")
_CLOUD_USER = re.compile(r"([A-Za-z0-9]{1,20})\.([A-Za-z0-9_]{1,31})")
_BOOLEANS = {"true": True, "1": True, "yes": True, "false": False, "0": False, "no": False}
_SYSTEM_DATABASES = frozenset({"mysql", "sys", "information_schema", "performance_schema", "test"})


def cloud_region(host: str) -> str | None:
    """The region of a TiDB Cloud gateway host, or ``None`` for another host."""
    match = _CLOUD.fullmatch(host)
    return None if match is None else f"{match.group(2)}:{match.group(1)}"


def mask_user(user: str) -> str:
    """Hide a TiDB Cloud user prefix: ``abc123.dpl_writer`` becomes ``***.dpl_writer``."""
    match = _CLOUD_USER.fullmatch(user)
    return f"***.{match.group(2)}" if match else "***"


def user_prefix(user: str) -> str | None:
    """The ``<prefix>`` of a TiDB Cloud user name, if it has one."""
    match = _CLOUD_USER.fullmatch(user)
    return None if match is None else match.group(1)


@dataclass(frozen=True, slots=True)
class TidbSettings:
    """Validated connection settings for one role; ``repr`` shows no host, user or secret."""

    role: TidbRole
    host: str = field(repr=False)
    port: int
    database: str
    user: str = field(repr=False)
    password: Secret
    verify_cert: bool
    verify_identity: bool
    ca_path: Path | None
    sources: Mapping[str, str] = field(repr=False)

    @property
    def tls(self) -> bool:
        return not is_loopback(self.host) or self.verify_cert

    def ssl_context(self) -> ssl.SSLContext | None:
        """A TLS 1.2+ context; the system trust store unless ``TIDB_CA_PATH`` is set."""
        if not self.tls:
            return None
        context = ssl.create_default_context(
            cafile=None if self.ca_path is None else str(self.ca_path)
        )
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = self.verify_identity
        context.verify_mode = ssl.CERT_REQUIRED if self.verify_cert else ssl.CERT_NONE
        return context

    def describe(self) -> dict[str, object]:
        """Value-free description: region, masked user and where each setting came from."""
        region = cloud_region(self.host)
        return {
            "provider": PROVIDER_ID,
            "role": self.role.value,
            "host": "tidb-cloud" if region else ("loopback" if is_loopback(self.host) else "other"),
            "region": region,
            "port": self.port,
            "database": self.database,
            "user": mask_user(self.user),
            "tls": {
                "enabled": self.tls,
                "verify_cert": self.verify_cert,
                "verify_identity": self.verify_identity,
                "ca": "system trust store" if self.ca_path is None else self.ca_path.name,
            },
            "sources": dict(self.sources),
        }


def _flag(value: str | None, name: str, invalid: list[str]) -> bool:
    if value is None:
        return True
    parsed = _BOOLEANS.get(value.strip().lower())
    if parsed is None:
        invalid.append(name)
        return True
    return parsed


def resolve_tidb(
    role: TidbRole,
    *,
    environ: Mapping[str, str] | None = None,
    root: Path | None = None,
) -> TidbSettings:
    """Resolve and validate the settings for ``role`` before any connection is opened."""
    user_name, password_name = CREDENTIALS[role]
    admin_user = CREDENTIALS[TidbRole.ADMIN][0]
    names = (*LOCATION_NAMES, user_name, password_name, admin_user)
    resolved = load_settings(names, providers=(PROVIDER_FILE,), environ=environ, root=root)
    missing: list[str] = []
    invalid: list[str] = []

    host = resolved.get(HOST)
    if host is None:
        missing.append(HOST)
    elif not _HOST.fullmatch(host.lower()):
        invalid.append(HOST)

    port = DEFAULT_PORT
    raw_port = resolved.get(PORT)
    if raw_port is not None:
        if raw_port.isdigit() and 1 <= int(raw_port) <= 65_535:
            port = int(raw_port)
        else:
            invalid.append(PORT)

    database = resolved.get(DATABASE) or DEFAULT_DATABASE
    if database is None:
        missing.append(DATABASE)
    elif not _DATABASE.fullmatch(database) or database.lower() in _SYSTEM_DATABASES:
        invalid.append(DATABASE)

    verify_cert = _flag(resolved.get(VERIFY_CERT), VERIFY_CERT, invalid)
    verify_identity = _flag(resolved.get(VERIFY_IDENTITY), VERIFY_IDENTITY, invalid)
    if host is not None and not is_loopback(host.lower()):
        # TLS cannot be weakened for a remote server, TiDB Cloud included.
        if not verify_cert and VERIFY_CERT not in invalid:
            invalid.append(VERIFY_CERT)
        if not verify_identity and VERIFY_IDENTITY not in invalid:
            invalid.append(VERIFY_IDENTITY)

    ca_path: Path | None = None
    raw_ca = resolved.get(CA_PATH)
    if raw_ca is not None:
        ca_path = Path(raw_ca).expanduser()
        if not ca_path.is_file():
            invalid.append(CA_PATH)

    user = resolved.get(user_name)
    password = resolved.get(password_name)
    if user is None and password is None:
        missing.extend((user_name, password_name))
    elif user is None or password is None:
        # A half-set pair is a mistake, never a reason to look elsewhere.
        missing.append(user_name if user is None else password_name)
    elif not _USER.fullmatch(user):
        invalid.append(user_name)
    elif host is not None and cloud_region(host.lower()) and not _CLOUD_USER.fullmatch(user):
        invalid.append(user_name)  # TiDB Cloud users always carry the cluster prefix.
    if role is not TidbRole.ADMIN and user is not None and user == resolved.get(admin_user):
        invalid.append(user_name)  # The administrator must not double as a job identity.

    if missing or invalid:
        raise ConfigurationError(
            f"TiDB settings for the {role.value} role are incomplete or invalid.",
            missing=tuple(missing),
            invalid=tuple(invalid),
        )
    assert host is not None and user is not None and password is not None and database is not None
    sources = {
        name: source
        for name in (*LOCATION_NAMES, user_name)
        if (source := resolved.source(name)) is not None
    }
    return TidbSettings(
        role=role,
        host=host.lower(),
        port=port,
        database=database,
        user=user,
        password=Secret(password),
        verify_cert=verify_cert,
        verify_identity=verify_identity,
        ca_path=ca_path,
        sources=sources,
    )
