"""Credentials, sanitised errors, billing policy and project identity (no Google calls)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from gcp_fakes import (
    ENVIRON,
    NUMBER,
    PROJECT,
    SERVICE_ACCOUNT,
    TOKEN,
    FakeTransport,
    credentials,
    federated_credentials,
    key_credentials,
    loader_for,
    named_error,
    user_credentials,
)

from data_platform_connectors.google.auth import (
    CredentialKind,
    CredentialPolicyError,
    classify,
    load_credentials,
    verify,
)
from data_platform_connectors.google.errors import GcpError, from_http, guard, sanitise
from data_platform_connectors.google.project import (
    BillingPolicyError,
    BillingState,
    TargetMismatchError,
    enforce_billing,
    read_billing,
    read_project,
)
from data_platform_connectors.google.settings import GcpProject, resolve_project


def _project(**overrides: str) -> GcpProject:
    return resolve_project(environ={**ENVIRON, **overrides})


# Credentials ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("module", "kind"),
    [
        ("google.oauth2.credentials", CredentialKind.USER),
        ("google.auth.identity_pool", CredentialKind.WORKLOAD_IDENTITY),
        ("google.auth.external_account", CredentialKind.WORKLOAD_IDENTITY),
        ("google.auth.impersonated_credentials", CredentialKind.IMPERSONATED),
        ("google.auth.compute_engine.credentials", CredentialKind.METADATA_SERVER),
        ("google.oauth2.service_account", CredentialKind.SERVICE_ACCOUNT_KEY),
        ("somebody.else", CredentialKind.UNKNOWN),
    ],
)
def test_credentials_are_classified_by_class_alone(module: str, kind: CredentialKind) -> None:
    assert classify(credentials(module)) is kind


def test_the_configured_project_is_the_quota_project() -> None:
    found = user_credentials()
    adc = load_credentials(_project(), loader=loader_for(found))
    assert adc.kind is CredentialKind.USER
    assert adc.quota_project == PROJECT and found.quota_project_id == PROJECT
    assert adc.principal is None  # A user is never named in reports.


def test_a_federated_credential_reports_its_service_account() -> None:
    adc = load_credentials(
        _project(GCP_AUTH_MODE="workload-identity"), loader=loader_for(federated_credentials())
    )
    assert adc.kind is CredentialKind.WORKLOAD_IDENTITY
    assert adc.principal == SERVICE_ACCOUNT


def test_a_federated_credential_carries_no_quota_project() -> None:
    # google-auth sends the quota project on the impersonation call too, which would need
    # serviceusage.services.use from the federated identity.
    adc = load_credentials(
        _project(GCP_AUTH_MODE="workload-identity"), loader=loader_for(federated_credentials())
    )
    assert adc.quota_project is None and adc.credentials.quota_project_id is None


def test_service_account_keys_are_always_refused() -> None:
    with pytest.raises(CredentialPolicyError, match="long-lived keys are not used"):
        load_credentials(_project(), loader=loader_for(key_credentials()))


def test_workload_identity_mode_refuses_any_other_credential() -> None:
    with pytest.raises(CredentialPolicyError, match="requires a federated credential, not user"):
        load_credentials(
            _project(GCP_AUTH_MODE="workload-identity"), loader=loader_for(user_credentials())
        )


def test_unknown_credentials_are_refused() -> None:
    with pytest.raises(CredentialPolicyError, match="unrecognised"):
        load_credentials(_project(), loader=loader_for(credentials("somebody.else")))


def test_missing_adc_is_a_sanitised_error() -> None:
    missing = named_error(
        "DefaultCredentialsError", f"File /home/someone/{SERVICE_ACCOUNT}.json was not found"
    )
    with pytest.raises(GcpError) as error:
        load_credentials(_project(), loader=loader_for(missing))
    assert "gcloud auth application-default login" in str(error.value)
    assert SERVICE_ACCOUNT not in str(error.value) and error.value.__cause__ is None


def test_verify_reports_validity_but_never_the_token() -> None:
    adc = load_credentials(_project(), loader=loader_for(user_credentials()))
    report = verify(adc, request_factory=object)
    assert report["status"] == "authenticated"
    assert isinstance(report["token_valid_seconds"], int)
    assert 3500 < report["token_valid_seconds"] <= 3600
    assert TOKEN not in json.dumps(report)


def test_verify_fails_when_no_token_is_issued() -> None:
    found = user_credentials()
    found.refresh = lambda request: None  # type: ignore[method-assign]
    adc = load_credentials(_project(), loader=loader_for(found))
    with pytest.raises(GcpError, match="no access token"):
        verify(adc, request_factory=object, now=lambda: datetime.now(UTC))


# Sanitised errors -----------------------------------------------------------------------


def test_errors_keep_status_and_reason_but_never_the_message() -> None:
    raw = named_error(
        "Forbidden",
        f"Access Denied: Table {PROJECT}:secret.t: User {SERVICE_ACCOUNT} lacks permission",
        code=403,
        errors=[{"reason": "accessDenied", "message": "Access Denied"}],
    )
    error = sanitise("run query", raw)
    assert (error.status, error.reason) == (403, "accessDenied")
    assert error.category == "permission denied"
    assert PROJECT not in str(error) and SERVICE_ACCOUNT not in str(error)


def test_billing_refusals_are_recognised() -> None:
    raw = named_error(
        "Forbidden",
        "Billing has not been enabled for this project. Enable billing at https://...",
        code=403,
        errors=[{"reason": "accessDenied"}],
    )
    error = sanitise("run query", raw)
    assert error.requires_billing
    refused = named_error("BadRequest", "DML queries are not allowed in the free tier", code=400)
    sandbox = sanitise("run query", refused)
    assert sandbox.requires_billing


def test_unknown_reasons_are_not_echoed() -> None:
    raw = named_error("BadRequest", "whatever", code=400, reason=f"user {SERVICE_ACCOUNT}")
    error = sanitise("op", raw)
    assert error.reason is None and SERVICE_ACCOUNT not in str(error)


def test_rest_errors_are_sanitised() -> None:
    body = {
        "error": {
            "status": "PERMISSION_DENIED",
            "message": f"Permission denied on {PROJECT} for {SERVICE_ACCOUNT}",
            "details": [{"reason": "SERVICE_DISABLED"}],
        }
    }
    error = from_http("read billing state", 403, body)
    assert error.reason == "SERVICE_DISABLED" and "not enabled" in error.category
    assert PROJECT not in str(error)
    assert from_http("op", 404, None).category == "not found"


def test_guard_converts_and_does_not_chain() -> None:
    with pytest.raises(GcpError) as error, guard("operation"):
        raise named_error("ServiceUnavailable", f"backend {PROJECT} down", code=503)
    assert error.value.__cause__ is None and error.value.__suppress_context__


# Billing --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("enabled", "status"), [(False, "disabled"), (True, "enabled"), (None, "disabled")]
)
def test_billing_state_is_read(enabled: bool | None, status: str) -> None:
    assert read_billing(FakeTransport(billing_enabled=enabled), PROJECT).status == status


def test_unreadable_billing_is_unknown_never_disabled() -> None:
    state = read_billing(FakeTransport(billing_status=403), PROJECT)
    assert state.status == "unknown"
    assert state.error is not None and state.error.reason == "IAM_PERMISSION_DENIED"
    assert SERVICE_ACCOUNT not in json.dumps(state.describe())


def test_billing_enabled_against_policy_stops_reads_and_writes() -> None:
    for write in (False, True):
        with pytest.raises(BillingPolicyError, match="never changes billing"):
            enforce_billing(BillingState("enabled"), _project(), write=write)
    allowed = _project(GCP_ALLOW_BILLING="true")
    assert enforce_billing(BillingState("enabled"), allowed, write=True) == []


def test_unknown_billing_warns_reads_and_fails_writes_closed() -> None:
    warnings = enforce_billing(BillingState("unknown"), _project(), write=False)
    assert warnings and "unknown" in warnings[0]
    with pytest.raises(BillingPolicyError, match="fail closed"):
        enforce_billing(BillingState("unknown"), _project(), write=True)
    assert enforce_billing(BillingState("disabled"), _project(), write=True) == []


# Project --------------------------------------------------------------------------------


def test_project_number_must_match() -> None:
    assert read_project(FakeTransport(), _project()) == {
        "project_state": "ACTIVE",
        "project_number_matches": True,
    }
    with pytest.raises(TargetMismatchError, match="ambiguous target"):
        read_project(FakeTransport(project_number="999999999"), _project())
    assert NUMBER in ENVIRON.values()
