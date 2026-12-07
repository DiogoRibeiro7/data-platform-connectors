"""Identity provisioning without a live cluster: users, grants, passwords and refusals."""

from __future__ import annotations

from pathlib import Path

import pytest
from data_platform_core.config.dotenv import read_dotenv
from data_platform_core.config.environment import default_root

from data_platform_connectors.relational.mysql.client import MySQLError
from data_platform_connectors.relational.tidb import identities
from data_platform_connectors.relational.tidb.settings import TidbRole, TidbSettings, resolve_tidb

HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
PREFIX = "Ab12Cd34Ef56Gh7"
WRITER_PASSWORD = "WriterSecretValue2"


def _resolve(role: TidbRole, *, environ: dict[str, str]) -> TidbSettings:
    return resolve_tidb(role, environ=environ, root=default_root(environ))


def _env(tmp_path: Path, extra: str = "") -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.tidb").write_text(
        f"TIDB_HOST={HOST}\nTIDB_USER={PREFIX}.root\nTIDB_PASSWORD=AdminSecret1\n"
        f"TIDB_WRITER_USER={PREFIX}.dpl_writer\nTIDB_WRITER_PASSWORD={WRITER_PASSWORD}\n" + extra,
        encoding="utf-8",
    )
    return {"DPL_ENV_DIR": str(tmp_path), "TIDB_DATABASE": "example_db"}


class FakeAdmin:
    """Answers SHOW GRANTS and records statements; mimics MySQLClient's surface."""

    read_only = False

    def __init__(self, users: dict[str, list[str]]) -> None:
        self.users = users
        self.statements: list[tuple[str, tuple[object, ...] | None]] = []

    def query(self, sql: str, params: tuple[object, ...] | None = None) -> list[tuple[object]]:
        assert sql.startswith("SHOW GRANTS FOR")
        assert params is not None
        user = str(params[0])
        if user not in self.users:
            raise MySQLError("query", "no such grant", 1141)
        return [(grant,) for grant in self.users[user]]

    def execute(self, sql: str, params: tuple[object, ...] | None = None) -> int:
        self.statements.append((sql, params))
        if sql.startswith("CREATE USER"):
            assert params is not None
            self.users[str(params[0])] = ["GRANT USAGE ON *.* TO 'x'@'%'"]
        if sql.startswith("GRANT"):
            assert params is not None
            privileges = sql.split("GRANT ", 1)[1].split(" ON ")[0]
            self.users[str(params[0])].append(f"GRANT {privileges} ON `example_db`.* TO 'x'@'%'")
        return 0


def test_provisioning_writes_passwords_before_creating_users(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    env_file = tmp_path / ".env.tidb"
    env_file.write_text(f"TIDB_HOST={HOST}\nTIDB_USER={PREFIX}.root\nTIDB_PASSWORD=Admin1\n")
    settings = _resolve(TidbRole.ADMIN, environ=environ)
    admin = FakeAdmin({})
    plan = identities.provision(admin, settings, env_file, apply=False)  # type: ignore[arg-type]
    assert [item.action for item in plan] == ["create", "create"]
    assert admin.statements == []
    outcomes = identities.provision(admin, settings, env_file, apply=True)  # type: ignore[arg-type]
    stored = read_dotenv(env_file)
    assert stored["TIDB_WRITER_USER"] == f"{PREFIX}.dpl_writer"
    assert len(stored["TIDB_READER_PASSWORD"]) == 32
    created = [params for sql, params in admin.statements if sql.startswith("CREATE USER")]
    assert created[0] == (f"{PREFIX}.dpl_writer", stored["TIDB_WRITER_PASSWORD"])
    grants = [sql for sql, _ in admin.statements if sql.startswith("GRANT")]
    assert grants == [
        "GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* TO %s@'%%'",
        "GRANT SELECT ON `example_db`.* TO %s@'%%'",
    ]
    assert all(stored["TIDB_WRITER_PASSWORD"] not in str(item.describe()) for item in outcomes)
    rerun = identities.provision(admin, settings, env_file, apply=True)  # type: ignore[arg-type]
    assert [item.action for item in rerun] == ["unchanged", "unchanged"]


def test_existing_user_without_stored_password_needs_rotation(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    env_file = tmp_path / ".env.tidb"
    env_file.write_text(f"TIDB_HOST={HOST}\nTIDB_USER={PREFIX}.root\nTIDB_PASSWORD=Admin1\n")
    settings = _resolve(TidbRole.ADMIN, environ=environ)
    admin = FakeAdmin({f"{PREFIX}.dpl_writer": ["GRANT USAGE ON *.* TO 'x'@'%'"]})
    with pytest.raises(identities.ProvisioningError, match="--rotate writer"):
        identities.provision(admin, settings, env_file, apply=True)  # type: ignore[arg-type]
    outcomes = identities.provision(
        admin,  # type: ignore[arg-type]
        settings,
        env_file,
        apply=True,
        rotate=frozenset({TidbRole.WRITER}),
    )
    assert outcomes[0].action == "rotate"
    assert any(sql.startswith("ALTER USER") for sql, _ in admin.statements)


def test_extra_privileges_are_refused(tmp_path: Path) -> None:
    environ = _env(tmp_path)
    settings = _resolve(TidbRole.ADMIN, environ=environ)
    admin = FakeAdmin(
        {f"{PREFIX}.dpl_writer": ["GRANT SELECT,INSERT,DELETE ON `example_db`.* TO 'x'@'%'"]}
    )
    with pytest.raises(identities.ProvisioningError, match="DELETE"):
        identities.provision(admin, settings, tmp_path / ".env.tidb", apply=True)  # type: ignore[arg-type]


def test_granted_privileges_and_passwords() -> None:
    grants = [
        "GRANT USAGE ON *.* TO 'u'@'%'",
        "GRANT SELECT,INSERT ON `example_db`.* TO 'u'@'%'",
        "GRANT SELECT ON `other`.* TO 'u'@'%'",
    ]
    assert identities.granted_privileges(grants, "example_db") == {"SELECT", "INSERT"}
    password = identities.generate_password()
    assert len(password) == 32 and password.isalnum()
    assert password != identities.generate_password()
