"""Provision the writer and reader identities with the administrator, locally.

* The database is created if missing (``CREATE DATABASE IF NOT EXISTS``).
* Users are ``<prefix>.dpl_writer`` and ``<prefix>.dpl_reader``; TiDB Cloud requires the
  cluster prefix, which is taken from the administrator's user name.
* Passwords are generated locally (``secrets``), written to the git-ignored ``.env.tidb``
  *before* the user is created, and never printed. A rerun reuses them.
* An existing user whose password is not in ``.env.tidb`` is left alone unless its role is
  named in ``rotate``.
* Privileges, on the one database only:
  - writer: ``SELECT, INSERT, CREATE, ALTER, INDEX`` - enough to create content-addressed
    tables, append rows, add TiFlash replicas and vector indexes; no ``UPDATE``, ``DELETE``
    or ``DROP``, so it cannot rewrite or remove accepted data;
  - reader: ``SELECT``.
"""

from __future__ import annotations

import re
import secrets
import string
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from data_platform_core.config.dotenv import read_dotenv, set_dotenv_values

from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    quote_identifier,
)
from data_platform_connectors.relational.tidb.settings import (
    CREDENTIALS,
    TidbRole,
    TidbSettings,
    mask_user,
    user_prefix,
)

PRIVILEGES: Mapping[TidbRole, tuple[str, ...]] = {
    TidbRole.WRITER: ("SELECT", "INSERT", "CREATE", "ALTER", "INDEX"),
    TidbRole.READER: ("SELECT",),
}
SUFFIX: Mapping[TidbRole, str] = {TidbRole.WRITER: "dpl_writer", TidbRole.READER: "dpl_reader"}
_GRANT = re.compile(r"GRANT (.+?) ON (\S+) TO ", re.IGNORECASE)


class ProvisioningError(RuntimeError):
    """Identities could not be provisioned safely."""


def generate_password(length: int = 32) -> str:
    """A random password of letters and digits with at least one of each class."""
    alphabet = string.ascii_letters + string.digits
    while True:
        candidate = "".join(secrets.choice(alphabet) for _ in range(length))
        if (
            any(char.islower() for char in candidate)
            and any(char.isupper() for char in candidate)
            and any(char.isdigit() for char in candidate)
        ):
            return candidate


def granted_privileges(grants: list[str], database: str) -> set[str]:
    """Privileges granted on ``database.*`` (plus ``USAGE`` lines are ignored)."""
    found: set[str] = set()
    for grant in grants:
        match = _GRANT.match(grant)
        if match is None:
            continue
        target = match.group(2).replace("`", "")
        if target in {f"{database}.*", "*.*"}:
            found.update(item.strip().upper() for item in match.group(1).split(","))
    found.discard("USAGE")
    return found


@dataclass(frozen=True, slots=True)
class IdentityOutcome:
    role: TidbRole
    user: str
    action: str
    privileges: tuple[str, ...]

    def describe(self) -> dict[str, object]:
        return {
            "role": self.role.value,
            "user": mask_user(self.user),
            "action": self.action,
            "privileges": list(self.privileges),
        }


def _user_exists(admin: MySQLClient, user: str) -> bool:
    try:
        admin.query("SHOW GRANTS FOR %s@'%%'", (user,))
    except MySQLError as error:
        if error.code == 1141:  # no such grant: the user does not exist
            return False
        raise
    return True


def _grants(admin: MySQLClient, user: str) -> list[str]:
    return [str(row[0]) for row in admin.query("SHOW GRANTS FOR %s@'%%'", (user,))]


def provision(
    admin: MySQLClient,
    settings: TidbSettings,
    env_file: Path,
    *,
    apply: bool,
    rotate: frozenset[TidbRole] = frozenset(),
) -> list[IdentityOutcome]:
    """Plan (``apply=False``) or create the database and the two job identities."""
    if settings.role is not TidbRole.ADMIN:
        raise ProvisioningError("Provisioning needs the administrator identity.")
    prefix = user_prefix(settings.user)
    if prefix is None:
        raise ProvisioningError("The administrator user has no TiDB Cloud prefix.")
    database = quote_identifier(settings.database)
    if apply:
        admin.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
    stored = read_dotenv(env_file) if env_file.exists() else {}
    outcomes: list[IdentityOutcome] = []
    for role in (TidbRole.WRITER, TidbRole.READER):
        user_name, password_name = CREDENTIALS[role]
        user = f"{prefix}.{SUFFIX[role]}"
        if len(user) > 32:
            raise ProvisioningError("The generated user name exceeds 32 characters.")
        configured = stored.get(user_name)
        if configured not in (None, "", user):
            raise ProvisioningError(f"{user_name} in {env_file.name} names a different user.")
        password = stored.get(password_name) or None
        exists = _user_exists(admin, user)
        privileges = PRIVILEGES[role]
        if exists and password is None and role not in rotate:
            raise ProvisioningError(
                f"The {role.value} user exists but {password_name} is not in {env_file.name}; "
                f"rerun with --rotate {role.value} to set a new password."
            )
        action = "unchanged"
        if not exists:
            action = "create"
        elif role in rotate:
            action = "rotate"
        if apply:
            if action != "unchanged" and (password is None or role in rotate):
                password = generate_password()
                # Persist before the server changes, so the password is never lost.
                set_dotenv_values(env_file, {user_name: user, password_name: password})
            elif configured is None:
                set_dotenv_values(env_file, {user_name: user})
            if action == "create":
                admin.execute("CREATE USER %s@'%%' IDENTIFIED BY %s", (user, password))
            elif action == "rotate":
                admin.execute("ALTER USER %s@'%%' IDENTIFIED BY %s", (user, password))
            granted = granted_privileges(_grants(admin, user), settings.database)
            extra = granted - set(privileges)
            if extra:
                raise ProvisioningError(
                    f"The {role.value} user holds extra privileges: {', '.join(sorted(extra))}."
                )
            missing = [item for item in privileges if item not in granted]
            if missing:
                admin.execute(f"GRANT {', '.join(missing)} ON {database}.* TO %s@'%%'", (user,))
            if action == "unchanged" and missing:
                action = "granted"
        outcomes.append(IdentityOutcome(role, user, action, privileges))
    return outcomes
