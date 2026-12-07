"""TiDB settings: one identity per role, mandatory TLS, value-free descriptions."""

from __future__ import annotations

import ssl
from pathlib import Path

import pytest
from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_connectors.relational.tidb import settings as tidb_settings
from data_platform_connectors.relational.tidb.settings import (
    TidbRole,
    TidbSettings,
    cloud_region,
    mask_user,
    resolve_tidb,
    user_prefix,
)

HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
PREFIX = "Ab12Cd34Ef56Gh7"
ADMIN = f"{PREFIX}.root"
WRITER = f"{PREFIX}.dpl_writer"
READER = f"{PREFIX}.dpl_reader"
ADMIN_PASSWORD = "AdminSecretValue1"
WRITER_PASSWORD = "WriterSecretValue2"
READER_PASSWORD = "ReaderSecretValue3"


def _resolve(role: TidbRole, *, environ: dict[str, str]) -> TidbSettings:
    return resolve_tidb(role, environ=environ, root=default_root(environ))


def _env(tmp_path: Path, text: str) -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.tidb").write_text(text, encoding="utf-8")
    return {"DPL_ENV_DIR": str(tmp_path)}


def _full(tmp_path: Path, **overrides: str) -> dict[str, str]:
    values = {
        "TIDB_HOST": HOST,
        "TIDB_PORT": "4000",
        "TIDB_DATABASE": "example_db",
        "TIDB_USER": ADMIN,
        "TIDB_PASSWORD": ADMIN_PASSWORD,
        "TIDB_WRITER_USER": WRITER,
        "TIDB_WRITER_PASSWORD": WRITER_PASSWORD,
        "TIDB_READER_USER": READER,
        "TIDB_READER_PASSWORD": READER_PASSWORD,
        **overrides,
    }
    return _env(tmp_path, "".join(f"{key}={value}\n" for key, value in values.items() if value))


@pytest.mark.parametrize(
    ("role", "user", "password"),
    [
        (TidbRole.ADMIN, ADMIN, ADMIN_PASSWORD),
        (TidbRole.WRITER, WRITER, WRITER_PASSWORD),
        (TidbRole.READER, READER, READER_PASSWORD),
    ],
)
def test_each_role_uses_its_own_pair(
    tmp_path: Path, role: TidbRole, user: str, password: str
) -> None:
    settings = _resolve(role, environ=_full(tmp_path))
    assert settings.user == user
    assert settings.password.reveal() == password
    assert settings.port == 4000
    assert settings.database == "example_db"
    shown = repr(settings) + str(settings.describe())
    for value in (HOST, PREFIX, ADMIN_PASSWORD, WRITER_PASSWORD, READER_PASSWORD):
        assert value not in shown
    assert settings.describe()["region"] == "aws:example-region-1"


def test_roles_never_fall_back_to_the_administrator(tmp_path: Path) -> None:
    environ = _full(tmp_path, TIDB_WRITER_USER="", TIDB_WRITER_PASSWORD="")
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.WRITER, environ=environ)
    assert error.value.missing == ("TIDB_WRITER_USER", "TIDB_WRITER_PASSWORD")


def test_half_set_pair_is_an_error(tmp_path: Path) -> None:
    environ = _full(tmp_path, TIDB_READER_PASSWORD="")
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.READER, environ=environ)
    assert error.value.missing == ("TIDB_READER_PASSWORD",)


def test_administrator_cannot_double_as_a_job_identity(tmp_path: Path) -> None:
    environ = _full(tmp_path, TIDB_WRITER_USER=ADMIN)
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.WRITER, environ=environ)
    assert "TIDB_WRITER_USER" in error.value.invalid


@pytest.mark.parametrize(
    ("overrides", "invalid"),
    [
        ({"TIDB_SSL_VERIFY_CERT": "false"}, "TIDB_SSL_VERIFY_CERT"),
        ({"TIDB_SSL_VERIFY_IDENTITY": "no"}, "TIDB_SSL_VERIFY_IDENTITY"),
        ({"TIDB_SSL_VERIFY_CERT": "maybe"}, "TIDB_SSL_VERIFY_CERT"),
        ({"TIDB_PORT": "70000"}, "TIDB_PORT"),
        ({"TIDB_DATABASE": "sys"}, "TIDB_DATABASE"),
        ({"TIDB_DATABASE": "bad-name"}, "TIDB_DATABASE"),
        ({"TIDB_HOST": "bad host"}, "TIDB_HOST"),
        ({"TIDB_READER_USER": "dpl_reader"}, "TIDB_READER_USER"),
        ({"TIDB_CA_PATH": "/does/not/exist.pem"}, "TIDB_CA_PATH"),
    ],
)
def test_invalid_settings_are_named_not_echoed(
    tmp_path: Path, overrides: dict[str, str], invalid: str
) -> None:
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.READER, environ=_full(tmp_path, **overrides))
    assert invalid in error.value.invalid
    for value in overrides.values():
        assert value not in error.value.summary() or value in {"sys"}


def test_loopback_may_skip_tls(tmp_path: Path) -> None:
    environ = _full(
        tmp_path,
        TIDB_HOST="127.0.0.1",
        TIDB_SSL_VERIFY_CERT="false",
        TIDB_SSL_VERIFY_IDENTITY="false",
        TIDB_READER_USER="reader",
    )
    settings = _resolve(TidbRole.READER, environ=environ)
    assert settings.ssl_context() is None
    assert settings.describe()["host"] == "loopback"


def test_tls_context_verifies_certificate_and_host(tmp_path: Path) -> None:
    context = _resolve(TidbRole.READER, environ=_full(tmp_path)).ssl_context()
    assert context is not None
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    assert context.minimum_version >= ssl.TLSVersion.TLSv1_2


def test_process_environment_wins(tmp_path: Path) -> None:
    environ = {**_full(tmp_path), "TIDB_DATABASE": "analytics"}
    settings = _resolve(TidbRole.READER, environ=environ)
    assert settings.database == "analytics"
    assert settings.sources["TIDB_DATABASE"] == "process environment"


def test_defaults_without_port_or_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tidb_settings, "DEFAULT_DATABASE", "example_default")
    environ = _full(tmp_path, TIDB_PORT="", TIDB_DATABASE="")
    settings = _resolve(TidbRole.READER, environ=environ)
    assert (settings.port, settings.database) == (4000, "example_default")
    assert "TIDB_DATABASE" not in settings.sources


def test_the_database_is_required_without_a_default(tmp_path: Path) -> None:
    """There is no built-in database name: an unset TIDB_DATABASE is a missing setting."""
    assert tidb_settings.DEFAULT_DATABASE is None
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.READER, environ=_full(tmp_path, TIDB_DATABASE=""))
    assert str(error.value) == "TiDB settings for the reader role are incomplete or invalid."
    assert (error.value.missing, error.value.invalid) == (("TIDB_DATABASE",), ())


def test_nothing_set_names_the_database_as_missing() -> None:
    with pytest.raises(ConfigurationError) as error:
        resolve_tidb(TidbRole.WRITER, environ={})
    assert error.value.missing == (
        "TIDB_HOST",
        "TIDB_DATABASE",
        "TIDB_WRITER_USER",
        "TIDB_WRITER_PASSWORD",
    )


def test_a_configured_database_wins_over_a_module_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tidb_settings, "DEFAULT_DATABASE", "example_default")
    settings = _resolve(TidbRole.READER, environ=_full(tmp_path))
    assert settings.database == "example_db"
    assert settings.sources["TIDB_DATABASE"] == ".env.tidb"


@pytest.mark.parametrize("default", ["mysql", "bad-name"])
def test_a_module_default_is_validated_like_the_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, default: str
) -> None:
    monkeypatch.setattr(tidb_settings, "DEFAULT_DATABASE", default)
    with pytest.raises(ConfigurationError) as error:
        _resolve(TidbRole.READER, environ=_full(tmp_path, TIDB_DATABASE=""))
    assert (error.value.missing, error.value.invalid) == ((), ("TIDB_DATABASE",))


def test_helpers() -> None:
    assert cloud_region(HOST) == "aws:example-region-1"
    assert cloud_region("db.example.org") is None
    assert mask_user(WRITER) == "***.dpl_writer"
    assert mask_user("plain") == "***"
    assert user_prefix(ADMIN) == PREFIX
    assert user_prefix("root") is None
