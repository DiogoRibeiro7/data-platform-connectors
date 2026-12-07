"""Least-privilege object-storage roles, legacy compatibility and value-free errors."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from data_platform_core.config.errors import ConfigurationError

from data_platform_connectors.object_storage import r2 as cloudflare
from data_platform_connectors.object_storage.roles import (
    ROLES,
    StorageRole,
    describe_roles,
    resolve_object_store,
)

ACCOUNT = "0123456789abcdef0123456789abcdef"
OTHER_ACCOUNT = "f" * 32
ENDPOINT = f"https://{ACCOUNT}.r2.cloudflarestorage.com"
CURATED_KEY, CURATED_SECRET = "1" * 32, "2" * 64
READER_KEY, READER_SECRET = "3" * 32, "4" * 64
MIRROR_KEY, MIRROR_SECRET = "5" * 32, "6" * 64
LEGACY_KEY, LEGACY_SECRET = "7" * 32, "8" * 64
VALUES = (CURATED_KEY, CURATED_SECRET, READER_KEY, READER_SECRET, MIRROR_KEY, MIRROR_SECRET)


def _curated(**extra: str) -> dict[str, str]:
    return {
        "DPL_CURATED_BUCKET": "example-curated",
        "DPL_CURATED_ENDPOINT": ENDPOINT,
        "DPL_CURATED_ACCESS_KEY_ID": CURATED_KEY,
        "DPL_CURATED_SECRET_ACCESS_KEY": CURATED_SECRET,
        **extra,
    }


def _assert_value_free(text: str) -> None:
    for value in (*VALUES, LEGACY_KEY, LEGACY_SECRET, ACCOUNT):
        assert value not in text


def test_publish_role_from_canonical_names() -> None:
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ=_curated())
    assert resolved.location.bucket == "example-curated"
    assert resolved.location.key_prefix == "research/curated"
    assert resolved.location.region == "auto"
    assert resolved.credential_names == (
        "DPL_CURATED_ACCESS_KEY_ID",
        "DPL_CURATED_SECRET_ACCESS_KEY",
    )
    assert resolved.least_privilege is True
    assert resolved.legacy_settings == ()
    description = json.dumps(resolved.describe())
    _assert_value_free(description)
    _assert_value_free(repr(resolved))
    assert resolved.describe()["endpoint"] == "https://***.r2.cloudflarestorage.com"


def test_reader_prefers_read_only_pair_then_flags_publisher_fallback() -> None:
    with_reader = _curated(
        DPL_CURATED_READ_ACCESS_KEY_ID=READER_KEY,
        DPL_CURATED_READ_SECRET_ACCESS_KEY=READER_SECRET,
    )
    reader = resolve_object_store(StorageRole.CURATED_READ, environ=with_reader)
    assert reader.access_key_id.reveal() == READER_KEY
    assert reader.least_privilege is True
    fallback = resolve_object_store(StorageRole.CURATED_READ, environ=_curated())
    assert fallback.access_key_id.reveal() == CURATED_KEY
    assert fallback.least_privilege is False


def test_half_pair_is_an_error_not_a_fallback() -> None:
    environ = _curated(DPL_CURATED_READ_ACCESS_KEY_ID=READER_KEY)
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(StorageRole.CURATED_READ, environ=environ)
    assert error.value.missing == ("DPL_CURATED_READ_SECRET_ACCESS_KEY",)
    _assert_value_free(error.value.summary())


def test_mirror_role_never_uses_curated_credentials() -> None:
    environ = _curated(DPL_MIRROR_BUCKET="example-mirror", DPL_MIRROR_ENDPOINT=ENDPOINT)
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(StorageRole.RAW_MIRROR_READ, environ=environ)
    assert set(error.value.missing) == {
        "DPL_MIRROR_ACCESS_KEY_ID",
        "DPL_MIRROR_SECRET_ACCESS_KEY",
    }
    environ |= {
        "DPL_MIRROR_ACCESS_KEY_ID": MIRROR_KEY,
        "DPL_MIRROR_SECRET_ACCESS_KEY": MIRROR_SECRET,
    }
    mirror = resolve_object_store(StorageRole.RAW_MIRROR_READ, environ=environ)
    assert mirror.access_key_id.reveal() == MIRROR_KEY
    assert mirror.location.key_prefix == ""


def test_endpoint_derived_from_account_id_and_mismatch_rejected() -> None:
    environ = _curated()
    del environ["DPL_CURATED_ENDPOINT"]
    environ["R2_ACCOUNT_ID"] = ACCOUNT
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ=environ)
    assert resolved.location.endpoint_url == ENDPOINT
    assert resolved.sources["endpoint"].startswith("derived from R2_ACCOUNT_ID")
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(
            StorageRole.CURATED_PUBLISH, environ=_curated(R2_ACCOUNT_ID=OTHER_ACCOUNT)
        )
    assert set(error.value.invalid) == {"DPL_CURATED_ENDPOINT", "R2_ACCOUNT_ID"}


def test_explicit_arguments_win() -> None:
    resolved = resolve_object_store(
        StorageRole.CURATED_PUBLISH,
        environ=_curated(),
        bucket="another-bucket",
        endpoint=f"https://{ACCOUNT}.eu.r2.cloudflarestorage.com",
    )
    assert resolved.location.bucket == "another-bucket"
    assert resolved.sources["bucket"] == "command-line argument"
    assert resolved.describe()["endpoint"] == "https://***.eu.r2.cloudflarestorage.com"


@pytest.mark.parametrize(
    ("override", "invalid"),
    [
        ({"DPL_CURATED_BUCKET": "Not_A_Bucket"}, "DPL_CURATED_BUCKET"),
        ({"DPL_CURATED_ENDPOINT": "https://s3.amazonaws.com"}, "DPL_CURATED_ENDPOINT"),
        ({"DPL_CURATED_ACCESS_KEY_ID": "short"}, "DPL_CURATED_ACCESS_KEY_ID"),
        ({"DPL_CURATED_SECRET_ACCESS_KEY": "Z" * 64}, "DPL_CURATED_SECRET_ACCESS_KEY"),
        ({"R2_ACCOUNT_ID": "not-hex"}, "R2_ACCOUNT_ID"),
    ],
)
def test_shapes_are_validated_before_any_client(override: dict[str, str], invalid: str) -> None:
    with (
        patch("data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3") as constructor,
        pytest.raises(ConfigurationError) as error,
    ):
        resolve_object_store(StorageRole.CURATED_PUBLISH, environ=_curated(**override)).open()
    assert invalid in error.value.invalid
    constructor.assert_not_called()
    _assert_value_free(error.value.summary())


def test_legacy_locations_and_process_credentials() -> None:
    environ = {
        "DPL_S3_BUCKET": "example-curated",
        "DPL_S3_ENDPOINT_URL": ENDPOINT,
        "AWS_ACCESS_KEY_ID": LEGACY_KEY,
        "AWS_SECRET_ACCESS_KEY": LEGACY_SECRET,
    }
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ=environ)
    assert resolved.legacy_settings == (
        "DPL_S3_BUCKET",
        "DPL_S3_ENDPOINT_URL",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
    )
    assert resolved.least_privilege is False
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(
            StorageRole.CURATED_PUBLISH, environ=environ, allow_legacy_credentials=False
        )
    assert "DPL_CURATED_ACCESS_KEY_ID" in error.value.missing
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(
            StorageRole.CURATED_PUBLISH, environ=environ, allow_legacy_locations=False
        )
    assert {"DPL_CURATED_BUCKET", "DPL_CURATED_ENDPOINT"} <= set(error.value.missing)


def test_legacy_temporary_credentials_are_rejected() -> None:
    environ = _curated()
    for name in ("DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"):
        del environ[name]
    environ |= {
        "AWS_ACCESS_KEY_ID": LEGACY_KEY,
        "AWS_SECRET_ACCESS_KEY": LEGACY_SECRET,
        "AWS_SESSION_TOKEN": "token",
    }
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(StorageRole.CURATED_PUBLISH, environ=environ)
    assert error.value.invalid == ("AWS_SESSION_TOKEN",)


def test_canonical_credentials_ignore_ambient_aws(tmp_path: Path) -> None:
    environ = _curated(AWS_ACCESS_KEY_ID=LEGACY_KEY, AWS_SECRET_ACCESS_KEY=LEGACY_SECRET)
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ=environ)
    assert resolved.access_key_id.reveal() == CURATED_KEY
    assert resolved.legacy_settings == ()


def test_files_supply_canonical_names_but_never_legacy_credentials(tmp_path: Path) -> None:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.r2").write_text(
        f"DPL_CURATED_BUCKET=example-curated\nR2_ACCOUNT_ID={ACCOUNT}\n"
        f"AWS_ACCESS_KEY_ID={LEGACY_KEY}\nAWS_SECRET_ACCESS_KEY={LEGACY_SECRET}\n",
        encoding="utf-8",
    )
    (tmp_path / ".env.local").write_text(
        f"DPL_CURATED_ACCESS_KEY_ID={CURATED_KEY}\n"
        f"DPL_CURATED_SECRET_ACCESS_KEY={CURATED_SECRET}\n",
        encoding="utf-8",
    )
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ={}, root=tmp_path)
    assert resolved.sources["bucket"] == "DPL_CURATED_BUCKET (.env.r2)"
    assert resolved.sources["credentials"] == "DPL_CURATED_ACCESS_KEY_ID (.env.local)"
    (tmp_path / ".env.local").unlink()
    with pytest.raises(ConfigurationError) as error:
        resolve_object_store(StorageRole.CURATED_PUBLISH, environ={}, root=tmp_path)
    assert "DPL_CURATED_ACCESS_KEY_ID" in error.value.missing


def test_open_reveals_credentials_only_to_the_adapter() -> None:
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ=_curated())
    with patch("data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3") as constructor:
        resolved.open()
    constructor.assert_called_once_with(
        bucket="example-curated",
        endpoint_url=ENDPOINT,
        region_name="auto",
        access_key_id=CURATED_KEY,
        secret_access_key=CURATED_SECRET,
        key_prefix="research/curated",
    )


def test_role_catalogue_is_value_free_and_complete() -> None:
    described = describe_roles()
    assert {item["role"] for item in described} == {role.value for role in StorageRole}
    assert all(spec.writes == (spec.role is StorageRole.CURATED_PUBLISH) for spec in ROLES.values())


def test_cloudflare_rules() -> None:
    assert cloudflare.endpoint_for(ACCOUNT) == ENDPOINT
    assert cloudflare.endpoint_for(ACCOUNT, "eu").endswith(".eu.r2.cloudflarestorage.com")
    assert cloudflare.account_of(ENDPOINT + "/") == ACCOUNT
    assert cloudflare.account_of("https://example.org") is None
    with pytest.raises(ValueError):
        cloudflare.endpoint_for("x")
    with pytest.raises(ValueError):
        cloudflare.endpoint_for(ACCOUNT, "apac")
