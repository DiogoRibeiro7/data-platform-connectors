"""MongoDB settings: runtime URI, deterministic precedence, conflicts rejected, no values out."""

from __future__ import annotations

from pathlib import Path
from urllib.parse import quote_plus

import pytest
from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_connectors.document.mongodb.settings import (
    AtlasApiSettings,
    MongoSettings,
    resolve_atlas_api,
    resolve_mongodb,
)

HOST = "example-cluster.ab12cd.mongodb.net"
USER = "dpl_user"
PASSWORD = "p@ss:w/rd#Secret1"
TEMPLATE = (
    "mongodb+srv://${MONGODB_USERNAME}:${MONGODB_PASSWORD}@${MONGODB_HOST}/"
    "${MONGODB_DATABASE}?retryWrites=true&w=majority&appName=${MONGODB_CLUSTER}"
)
PROJECT = "0123456789abcdef01234567"
CLIENT_ID = "mdb_sa_id_0123456789abcdef01234567"
CLIENT_SECRET = "mdb_sa_sk_SecretValue0123456789"


def _env(tmp_path: Path, **values: str) -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    text = "".join(f"{key}={value}\n" for key, value in values.items())
    (tmp_path / ".env.mongodb").write_text(text, encoding="utf-8")
    return {"DPL_ENV_DIR": str(tmp_path)}


def _canonical(tmp_path: Path, **overrides: str) -> dict[str, str]:
    values = {
        "MONGODB_CLUSTER": "example-cluster",
        "MONGODB_HOST": HOST,
        "MONGODB_DATABASE": "example_db",
        "MONGODB_USERNAME": USER,
        "MONGODB_PASSWORD": PASSWORD,
        "MONGODB_URI": TEMPLATE,
        **overrides,
    }
    return _env(tmp_path, **{key: value for key, value in values.items() if value})


def _resolve(environ: dict[str, str], **options: bool) -> MongoSettings:
    return resolve_mongodb(environ=environ, root=default_root(environ), **options)


def _error(environ: dict[str, str], **options: bool) -> ConfigurationError:
    with pytest.raises(ConfigurationError) as error:
        _resolve(environ, **options)
    text = str(error.value.describe())
    for secret in (PASSWORD, USER, HOST, "mongodb+srv://"):
        assert secret not in text
    return error.value


def _assert_value_free(settings: MongoSettings) -> None:
    for text in (repr(settings), str(settings.describe())):
        for secret in (PASSWORD, quote_plus(PASSWORD), USER, HOST):
            assert secret not in text


def test_canonical_parts_build_an_encoded_srv_uri(tmp_path: Path) -> None:
    settings = _resolve(_canonical(tmp_path))
    uri = settings.uri.reveal()
    assert uri == f"mongodb+srv://{USER}:{quote_plus(PASSWORD)}@{HOST}/"
    assert settings.deployment == "atlas"
    assert settings.database == "example_db"
    assert settings.source == "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD"
    assert settings.client_options()["appname"] == "example-cluster"
    described = settings.describe()
    assert described["provider"] == "mongodb-atlas" and described["tls"] is True
    assert described["user"] == "***" and described["host"] == "atlas-srv"
    _assert_value_free(settings)


def test_template_uri_is_never_used(tmp_path: Path) -> None:
    settings = _resolve(_canonical(tmp_path))
    assert "${" not in settings.uri.reveal()
    unknown = _error(_canonical(tmp_path, MONGODB_URI="mongodb+srv://${OTHER_SECRET}@x/"))
    assert unknown.invalid == ("MONGODB_URI",)


def test_literal_uri_must_agree_with_parts(tmp_path: Path) -> None:
    same = f"mongodb+srv://{USER}:{quote_plus(PASSWORD)}@{HOST}/example_db"
    assert _resolve(_canonical(tmp_path, MONGODB_URI=same)).database == "example_db"
    other_host = f"mongodb+srv://{USER}:x@other.zz99yy.mongodb.net/"
    assert "MONGODB_URI" in _error(_canonical(tmp_path, MONGODB_URI=other_host)).invalid
    other_db = f"mongodb+srv://{USER}:x@{HOST}/elsewhere"
    error = _error(_canonical(tmp_path, MONGODB_URI=other_db))
    assert set(error.invalid) >= {"MONGODB_DATABASE", "MONGODB_URI"}


def test_legacy_names_remain_accepted(tmp_path: Path) -> None:
    environ = _env(
        tmp_path,
        ONS_PAY_MONGODB_URI="mongodb://127.0.0.1:27017",
        ONS_PAY_MONGODB_DATABASE="local_test",
    )
    settings = _resolve(environ)
    assert settings.deployment == "local"
    assert settings.source == "ONS_PAY_MONGODB_URI"
    assert settings.legacy_settings == ("ONS_PAY_MONGODB_URI", "ONS_PAY_MONGODB_DATABASE")
    assert settings.describe()["provider"] == "mongodb"
    assert "ONS_PAY_MONGODB_URI" in _error(environ, allow_legacy=False).invalid


def test_canonical_parts_take_precedence_over_an_agreeing_legacy_uri(tmp_path: Path) -> None:
    legacy = f"mongodb+srv://{USER}:{quote_plus(PASSWORD)}@{HOST}/"
    settings = _resolve(_canonical(tmp_path, ONS_PAY_MONGODB_URI=legacy))
    assert settings.source.startswith("MONGODB_HOST")
    assert settings.legacy_settings == ("ONS_PAY_MONGODB_URI",)


@pytest.mark.parametrize(
    ("overrides", "invalid"),
    [
        (
            {"ONS_PAY_MONGODB_URI": "mongodb+srv://u:p@other.zz99yy.mongodb.net/"},
            "ONS_PAY_MONGODB_URI",
        ),
        ({"ONS_PAY_MONGODB_URI": f"mongodb+srv://someone:p@{HOST}/"}, "ONS_PAY_MONGODB_URI"),
        ({"ONS_PAY_MONGODB_DATABASE": "other_db"}, "ONS_PAY_MONGODB_DATABASE"),
    ],
)
def test_conflicting_sources_are_rejected(
    tmp_path: Path, overrides: dict[str, str], invalid: str
) -> None:
    assert invalid in _error(_canonical(tmp_path, **overrides)).invalid


@pytest.mark.parametrize(
    ("overrides", "missing", "invalid"),
    [
        ({"MONGODB_DATABASE": ""}, "MONGODB_DATABASE", None),
        ({"MONGODB_PASSWORD": ""}, "MONGODB_PASSWORD", None),
        ({"MONGODB_DATABASE": "admin"}, None, "MONGODB_DATABASE"),
        ({"MONGODB_DATABASE": "bad name"}, None, "MONGODB_DATABASE"),
        ({"MONGODB_HOST": "db.example.com"}, None, "MONGODB_HOST"),
        ({"MONGODB_CLUSTER": "-bad"}, None, "MONGODB_CLUSTER"),
        ({"MONGODB_CONNECT_TIMEOUT_MS": "5"}, None, "MONGODB_CONNECT_TIMEOUT_MS"),
        ({"MONGODB_MAX_POOL_SIZE": "500"}, None, "MONGODB_MAX_POOL_SIZE"),
    ],
)
def test_incomplete_or_invalid_settings(
    tmp_path: Path, overrides: dict[str, str], missing: str | None, invalid: str | None
) -> None:
    error = _error(_canonical(tmp_path, **overrides))
    if missing:
        assert missing in error.missing
    if invalid:
        assert invalid in error.invalid


def test_nothing_configured_names_what_is_missing(tmp_path: Path) -> None:
    error = _error(_env(tmp_path))
    assert set(error.missing) >= {"MONGODB_HOST", "MONGODB_USERNAME", "MONGODB_DATABASE"}


def test_atlas_requires_tls_and_require_atlas_refuses_local(tmp_path: Path) -> None:
    plain = _env(
        tmp_path,
        MONGODB_URI=f"mongodb://{USER}:x@{HOST}:27017/",
        MONGODB_DATABASE="example_db",
    )
    assert "MONGODB_URI" in _error(plain).invalid
    local = _env(tmp_path, ONS_PAY_MONGODB_URI="mongodb://localhost:27017", MONGODB_DATABASE="lab")
    assert _resolve(local).deployment == "local"
    assert "ONS_PAY_MONGODB_URI" in _error(local, require_atlas=True).invalid


def test_unknown_hosts_in_a_uri_are_rejected(tmp_path: Path) -> None:
    environ = _env(tmp_path, MONGODB_URI="mongodb://db.example.com:27017/", MONGODB_DATABASE="lab")
    assert "MONGODB_URI" in _error(environ).invalid


def test_atlas_api_settings(tmp_path: Path) -> None:
    environ = _canonical(tmp_path)
    assert resolve_atlas_api(environ=environ, root=default_root(environ)) is None
    full = _canonical(
        tmp_path,
        MONGODB_ATLAS_PROJECT_ID=PROJECT,
        MONGODB_ATLAS_CLIENT_ID=CLIENT_ID,
        MONGODB_ATLAS_CLIENT_SECRET=CLIENT_SECRET,
    )
    settings = resolve_atlas_api(environ=full, root=default_root(full))
    assert isinstance(settings, AtlasApiSettings)
    assert settings.cluster == "example-cluster" and settings.project_id == PROJECT
    for text in (repr(settings), str(settings.describe())):
        assert CLIENT_SECRET not in text and CLIENT_ID not in text and PROJECT not in text


@pytest.mark.parametrize(
    ("overrides", "missing", "invalid"),
    [
        ({"MONGODB_ATLAS_PROJECT_ID": PROJECT}, "MONGODB_ATLAS_CLIENT_ID", None),
        (
            {
                "MONGODB_ATLAS_PROJECT_ID": "not-a-project",
                "MONGODB_ATLAS_CLIENT_ID": CLIENT_ID,
                "MONGODB_ATLAS_CLIENT_SECRET": CLIENT_SECRET,
            },
            None,
            "MONGODB_ATLAS_PROJECT_ID",
        ),
        (
            {
                "MONGODB_CLUSTER": "",
                "MONGODB_ATLAS_PROJECT_ID": PROJECT,
                "MONGODB_ATLAS_CLIENT_ID": CLIENT_ID,
                "MONGODB_ATLAS_CLIENT_SECRET": CLIENT_SECRET,
            },
            "MONGODB_CLUSTER",
            None,
        ),
    ],
)
def test_partial_atlas_api_settings_are_rejected(
    tmp_path: Path, overrides: dict[str, str], missing: str | None, invalid: str | None
) -> None:
    environ = _canonical(tmp_path, **overrides)
    with pytest.raises(ConfigurationError) as error:
        resolve_atlas_api(environ=environ, root=default_root(environ))
    assert CLIENT_SECRET not in str(error.value.describe())
    if missing:
        assert missing in error.value.missing
    if invalid:
        assert invalid in error.value.invalid
