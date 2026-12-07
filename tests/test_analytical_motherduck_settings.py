"""MotherDuck settings: token-only authentication that never reaches a URI, log or SQL."""

from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest
from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_connectors.analytical.motherduck.settings import (
    MotherDuckSettings,
    resolve_motherduck,
    resolve_target,
)

TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential


def _env(tmp_path: Path, **values: str | None) -> dict[str, str]:
    settings = {
        "MOTHERDUCK_TOKEN": TOKEN,
        "MOTHERDUCK_ORGANIZATION": "dpl_org",
        "MOTHERDUCK_DATABASE": "example_db",
        "MOTHERDUCK_SCHEMA": "main",
    }
    for name, value in values.items():
        if value is None:
            settings.pop(name, None)
        else:
            settings[name] = value
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.motherduck").write_text(
        "".join(f"{key}={value}\n" for key, value in settings.items()), encoding="utf-8"
    )
    return {"DPL_ENV_DIR": str(tmp_path)}


def _resolve(environ: dict[str, str]) -> MotherDuckSettings:
    return resolve_motherduck(environ=environ, root=default_root(environ))


def _refused(environ: dict[str, str]) -> ConfigurationError:
    with pytest.raises(ConfigurationError) as error:
        _resolve(environ)
    assert TOKEN not in str(error.value) and TOKEN not in repr(error.value.describe())
    return error.value


def test_settings_resolve_and_never_show_the_token(tmp_path: Path) -> None:
    settings = _resolve(_env(tmp_path))
    assert (settings.database, settings.schema, settings.organization) == (
        "example_db",
        "main",
        "dpl_org",
    )
    assert TOKEN not in repr(settings) and TOKEN not in str(settings.describe())
    assert settings.describe()["token"] == "***"
    assert set(settings.sources) == {
        "MOTHERDUCK_TOKEN",
        "MOTHERDUCK_ORGANIZATION",
        "MOTHERDUCK_DATABASE",
        "MOTHERDUCK_SCHEMA",
    }


def test_the_token_travels_only_in_the_connection_config(tmp_path: Path) -> None:
    settings = _resolve(_env(tmp_path))
    assert settings.uri(saas_mode=True) == "md:example_db?saas_mode=true"
    assert settings.uri(saas_mode=False) == "md:example_db"
    assert settings.uri(saas_mode=True, with_database=False) == "md:?saas_mode=true"
    for uri in (settings.uri(saas_mode=True), settings.uri(saas_mode=False)):
        assert TOKEN not in uri and "token" not in uri.lower()
    assert settings.connection_config()["motherduck_token"] == TOKEN


def test_schema_defaults_to_main(tmp_path: Path) -> None:
    assert _resolve(_env(tmp_path, MOTHERDUCK_SCHEMA=None)).schema == "main"


def test_a_missing_token_is_refused_before_any_connection(tmp_path: Path) -> None:
    error = _refused(_env(tmp_path, MOTHERDUCK_TOKEN=None))
    assert error.missing == ("MOTHERDUCK_TOKEN",)


@pytest.mark.parametrize("token", ["short.token.value", "not-a-token", "a" * 40])
def test_a_malformed_token_is_invalid(tmp_path: Path, token: str) -> None:
    with pytest.raises(ConfigurationError) as error:
        _resolve(_env(tmp_path, MOTHERDUCK_TOKEN=token))
    assert error.value.invalid == ("MOTHERDUCK_TOKEN",)
    assert token not in str(error.value.describe())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("MOTHERDUCK_DATABASE", "my_db"),
        ("MOTHERDUCK_DATABASE", "md_information_schema"),
        ("MOTHERDUCK_DATABASE", "sample_data"),
        ("MOTHERDUCK_DATABASE", "two words"),
        ("MOTHERDUCK_DATABASE", "md:example_db"),
        ("MOTHERDUCK_SCHEMA", "information_schema"),
        ("MOTHERDUCK_SCHEMA", "main;drop"),
        ("MOTHERDUCK_ORGANIZATION", "org name"),
    ],
)
def test_reserved_or_malformed_names_are_invalid(tmp_path: Path, name: str, value: str) -> None:
    assert _refused(_env(tmp_path, **{name: value})).invalid == (name,)


def test_a_missing_database_is_refused(tmp_path: Path) -> None:
    assert _refused(_env(tmp_path, MOTHERDUCK_DATABASE=None)).missing == ("MOTHERDUCK_DATABASE",)


@pytest.mark.parametrize(
    "uri",
    [
        "md:${MOTHERDUCK_DATABASE}",
        "md:${MOTHERDUCK_DATABASE}?saas_mode=true",
        "md:example_db",
        "md:example_db?saas_mode=true",
        "md:",
    ],
)
def test_safe_uris_are_accepted(tmp_path: Path, uri: str) -> None:
    settings = _resolve(_env(tmp_path, MOTHERDUCK_URI=uri))
    assert settings.uri(saas_mode=True) == "md:example_db?saas_mode=true"


@pytest.mark.parametrize(
    "uri",
    [
        "md:example_db?motherduck_token=" + TOKEN,
        "md:?token=" + TOKEN,
        "md:${MOTHERDUCK_TOKEN}",
        "md:example_db?motherduck_token=${MOTHERDUCK_TOKEN}",
        "md:${HOME}",
        "md:another_database",
        "md:example_db?unknown_option=1",
        "md:example_db?saas_mode",
        "duckdb:///example_db.duckdb",
        "example_db.duckdb",
    ],
)
def test_unsafe_or_conflicting_uris_are_refused(tmp_path: Path, uri: str) -> None:
    error = _refused(_env(tmp_path, MOTHERDUCK_URI=uri))
    assert error.invalid == ("MOTHERDUCK_URI",)
    assert uri not in str(error.describe())


def test_the_target_resolves_without_the_token(tmp_path: Path) -> None:
    environ = _env(tmp_path, MOTHERDUCK_TOKEN=None, MOTHERDUCK_SCHEMA=None)
    assert resolve_target(environ=environ, root=default_root(environ)) == (
        "example_db",
        "main",
    )
    environ = _env(tmp_path, MOTHERDUCK_DATABASE="main")
    with pytest.raises(ConfigurationError) as error:
        resolve_target(environ=environ, root=default_root(environ))
    assert error.value.invalid == ("MOTHERDUCK_DATABASE",)


def test_the_process_environment_overrides_the_file(tmp_path: Path) -> None:
    environ = {**_env(tmp_path), "MOTHERDUCK_SCHEMA": "analytics"}
    assert _resolve(environ).schema == "analytics"
    assert _resolve(environ).sources["MOTHERDUCK_SCHEMA"] != ".env.motherduck"


def _jwt(claims: dict[str, object]) -> str:
    def segment(value: object) -> str:
        raw = json.dumps(value).encode("utf-8")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    return ".".join((segment({"alg": "none"}), segment(claims), "c2lnbmF0dXJl"))


@pytest.mark.parametrize(
    ("token", "status", "expires_at"),
    [
        (_jwt({"exp": 1_900_000_000, "sub": "x"}), "expires", "2030-03-17T17:46:40+00:00"),
        (_jwt({"sub": "no expiry"}), "no-expiry-claim", None),
        (_jwt({"exp": "soon"}), "unknown", None),
        (TOKEN, "unknown", None),
    ],
)
def test_token_expiry_is_read_without_revealing_the_token(
    tmp_path: Path, token: str, status: str, expires_at: str | None
) -> None:
    settings = _resolve(_env(tmp_path, MOTHERDUCK_TOKEN=token))
    assert settings.token_expiry().describe() == {"status": status, "expires_at": expires_at}
    described = json.dumps(settings.describe())
    assert token not in described and token.split(".")[1] not in described
