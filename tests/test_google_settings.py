"""Google Cloud settings: precedence, selective loading, validation and conflicts."""

from __future__ import annotations

from pathlib import Path

import pytest
from data_platform_core.config.errors import ConfigurationError
from gcp_fakes import ENVIRON, NUMBER, PROJECT, PROVIDER, SERVICE_ACCOUNT

from data_platform_connectors.google.settings import (
    DEFAULT_MAX_BYTES_BILLED,
    credential_like_names,
    resolve_bigquery,
    resolve_federation,
    resolve_firestore,
    resolve_inactive,
    resolve_project,
)


def _files(tmp_path: Path, text: str) -> dict[str, str]:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.gcp").write_text(text, encoding="utf-8")
    return {"DPL_ENV_DIR": str(tmp_path)}


def test_resolves_every_service_from_the_environment() -> None:
    project = resolve_project(environ=ENVIRON)
    assert (project.project_id, project.project_number) == (PROJECT, NUMBER)
    assert project.allow_billing is False and project.auth_mode == "adc"
    bigquery = resolve_bigquery(environ=ENVIRON)
    assert bigquery.sandbox and bigquery.max_bytes_billed == 10_485_760
    assert bigquery.dataset_ref == f"{PROJECT}.example_dataset"
    firestore = resolve_firestore(environ=ENVIRON)
    assert (firestore.database, firestore.location) == ("(default)", "nam5")
    federation = resolve_federation(environ=ENVIRON)
    assert (federation.pool, federation.provider_id) == ("example-pool", "example-provider")
    assert federation.service_account == SERVICE_ACCOUNT
    note = bigquery.describe()["allow_billing_note"]
    assert note == "application policy, not a Google Cloud spending limit"


def test_process_environment_overrides_the_file(tmp_path: Path) -> None:
    environ = _files(
        tmp_path,
        f"GOOGLE_CLOUD_PROJECT={PROJECT}\nGOOGLE_CLOUD_PROJECT_NUMBER={NUMBER}\n"
        "BIGQUERY_DATASET=from_file\nBIGQUERY_LOCATION=EU\n",
    )
    from_file = resolve_bigquery(environ=environ, root=tmp_path)
    assert from_file.dataset == "from_file"
    assert from_file.sources["BIGQUERY_DATASET"] == ".env.gcp"
    override = {**environ, "BIGQUERY_DATASET": "override"}
    overridden = resolve_bigquery(environ=override, root=tmp_path)
    assert overridden.dataset == "override"
    assert overridden.sources["BIGQUERY_DATASET"] == "process environment"
    assert from_file.max_bytes_billed == DEFAULT_MAX_BYTES_BILLED  # Default when unset.


def test_each_service_loads_only_its_own_names() -> None:
    bigquery_only = {
        key: value
        for key, value in ENVIRON.items()
        if not key.startswith(("FIRESTORE_", "GCP_WORKLOAD", "GCP_SERVICE"))
    }
    assert resolve_bigquery(environ=bigquery_only).dataset == "example_dataset"
    with pytest.raises(ConfigurationError) as error:
        resolve_firestore(environ=bigquery_only)
    assert error.value.missing == ("FIRESTORE_LOCATION",)
    firestore_only = {key: value for key, value in ENVIRON.items() if "BIGQUERY" not in key}
    assert resolve_firestore(environ=firestore_only).database == "(default)"


@pytest.mark.parametrize(
    ("override", "invalid"),
    [
        ({"GOOGLE_CLOUD_PROJECT": "Bad_Project"}, ("GOOGLE_CLOUD_PROJECT",)),
        ({"GOOGLE_CLOUD_PROJECT_NUMBER": "12ab"}, ("GOOGLE_CLOUD_PROJECT_NUMBER",)),
        ({"GCP_AUTH_MODE": "service-account-key"}, ("GCP_AUTH_MODE",)),
        ({"GCP_ALLOW_BILLING": "maybe"}, ("GCP_ALLOW_BILLING",)),
        ({"BIGQUERY_DATASET": "has-dash"}, ("BIGQUERY_DATASET",)),
        ({"BIGQUERY_LOCATION": "Mars"}, ("BIGQUERY_LOCATION",)),
        ({"BIGQUERY_MODE": "premium"}, ("BIGQUERY_MODE",)),
        ({"BIGQUERY_MAX_BYTES_BILLED": "-5"}, ("BIGQUERY_MAX_BYTES_BILLED",)),
        ({"BIGQUERY_MAX_BYTES_BILLED": str((1 << 40) + 1)}, ("BIGQUERY_MAX_BYTES_BILLED",)),
        # Standard BigQuery needs billing, which the policy forbids: a conflict, not a guess.
        ({"BIGQUERY_MODE": "standard"}, ("BIGQUERY_MODE", "GCP_ALLOW_BILLING")),
    ],
)
def test_malformed_and_conflicting_bigquery_settings(
    override: dict[str, str], invalid: tuple[str, ...]
) -> None:
    with pytest.raises(ConfigurationError) as error:
        resolve_bigquery(environ={**ENVIRON, **override})
    assert error.value.invalid == invalid
    for value in override.values():
        assert value not in str(error.value)


def test_standard_mode_is_accepted_only_when_billing_is_allowed() -> None:
    settings = resolve_bigquery(
        environ={**ENVIRON, "BIGQUERY_MODE": "standard", "GCP_ALLOW_BILLING": "true"}
    )
    assert not settings.sandbox and settings.project.allow_billing


def test_missing_settings_are_named() -> None:
    with pytest.raises(ConfigurationError) as error:
        resolve_bigquery(environ={})
    assert set(error.value.missing) == {
        "GOOGLE_CLOUD_PROJECT",
        "GOOGLE_CLOUD_PROJECT_NUMBER",
        "BIGQUERY_DATASET",
        "BIGQUERY_LOCATION",
    }


@pytest.mark.parametrize(
    ("override", "invalid"),
    [
        (
            {"GCP_WORKLOAD_IDENTITY_PROVIDER": PROVIDER.replace(NUMBER, "999999999999")},
            ("GCP_WORKLOAD_IDENTITY_PROVIDER", "GOOGLE_CLOUD_PROJECT_NUMBER"),
        ),
        (
            {"GCP_SERVICE_ACCOUNT": "example-ci@other-project-1.iam.gserviceaccount.com"},
            ("GCP_SERVICE_ACCOUNT", "GOOGLE_CLOUD_PROJECT"),
        ),
        ({"GCP_WORKLOAD_IDENTITY_PROVIDER": "github"}, ("GCP_WORKLOAD_IDENTITY_PROVIDER",)),
        ({"GCP_SERVICE_ACCOUNT": "someone@example.com"}, ("GCP_SERVICE_ACCOUNT",)),
    ],
)
def test_federation_identifiers_must_belong_to_the_project(
    override: dict[str, str], invalid: tuple[str, ...]
) -> None:
    with pytest.raises(ConfigurationError) as error:
        resolve_federation(environ={**ENVIRON, **override})
    assert error.value.invalid == invalid


def test_firestore_rules() -> None:
    assert resolve_firestore(environ={**ENVIRON, "FIRESTORE_DATABASE": ""}).database == "(default)"
    with pytest.raises(ConfigurationError) as error:
        resolve_firestore(environ={**ENVIRON, "FIRESTORE_DATABASE": "Not Valid"})
    assert error.value.invalid == ("FIRESTORE_DATABASE",)


def test_inactive_services_are_validated_but_inactive() -> None:
    described = resolve_inactive(environ={"GCS_LOCATION": "us-east1"}).describe()
    assert described["gcs"] == {"status": "inactive", "bucket": None, "location": "us-east1"}
    with pytest.raises(ConfigurationError) as error:
        resolve_inactive(environ={"PUBSUB_TOPIC": "goog-reserved", "GCS_BUCKET": "Bad Bucket"})
    assert set(error.value.invalid) == {"PUBSUB_TOPIC", "GCS_BUCKET"}


def test_credential_like_names_are_flagged_by_name_only(tmp_path: Path) -> None:
    _files(
        tmp_path,
        "GOOGLE_CLOUD_PROJECT=x\nGOOGLE_APPLICATION_CREDENTIALS=/tmp/key.json\n"
        "GCP_PRIVATE_KEY=-----BEGIN\nGCP_ACCESS_TOKEN=ya29.x\nGCS_BUCKET=\n",
    )
    assert credential_like_names(tmp_path) == [
        "GCP_ACCESS_TOKEN",
        "GCP_PRIVATE_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
    ]
    assert credential_like_names(None) == []
