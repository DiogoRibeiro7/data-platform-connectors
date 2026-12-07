"""Application Default Credentials: discovery, classification and refresh, without tokens.

Every Google client in the platform authenticates through ADC
(``google.auth.default``):

* locally, the user credential written by ``gcloud auth application-default login`` (kept
  in gcloud's own credential store; never copied into the repository);
* in GitHub Actions, the short-lived Workload Identity Federation credential written by
  ``google-github-actions/auth`` (an ``external_account`` configuration that exchanges the
  job's OIDC token and impersonates the service account).

Service account *key files* are refused outright: the platform never uses long-lived keys,
so a key that ADC happens to find (``GOOGLE_APPLICATION_CREDENTIALS`` pointing at one) stops
the command instead of being used. Access tokens are never returned, logged or reported;
:func:`verify` only reports that a refresh succeeded and how long the token remains valid.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from importlib import import_module
from typing import Any

from data_platform_connectors.google.errors import GcpError, GcpPolicyError, guard
from data_platform_connectors.google.settings import GcpProject

SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
Loader = Callable[..., tuple[Any, str | None]]


class CredentialKind(StrEnum):
    """What ADC resolved to (by credential class, never by inspecting secrets)."""

    USER = "user"  # gcloud auth application-default login
    WORKLOAD_IDENTITY = "workload-identity"  # external_account (federated, e.g. GitHub OIDC)
    IMPERSONATED = "impersonated"  # impersonated_service_account
    METADATA_SERVER = "metadata-server"  # a Google-managed runtime's attached account
    SERVICE_ACCOUNT_KEY = "service-account-key"  # a long-lived key file: always refused
    UNKNOWN = "unknown"


_KINDS: dict[str, CredentialKind] = {
    "google.oauth2.credentials.Credentials": CredentialKind.USER,
    "google.auth.identity_pool.Credentials": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.aws.Credentials": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.pluggable.Credentials": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.external_account.Credentials": CredentialKind.WORKLOAD_IDENTITY,
    "google.auth.impersonated_credentials.Credentials": CredentialKind.IMPERSONATED,
    "google.auth.compute_engine.credentials.Credentials": CredentialKind.METADATA_SERVER,
    "google.oauth2.service_account.Credentials": CredentialKind.SERVICE_ACCOUNT_KEY,
}


class CredentialPolicyError(GcpPolicyError):
    """ADC resolved to a credential the platform refuses to use."""


def classify(credentials: object) -> CredentialKind:
    cls = type(credentials)
    return _KINDS.get(f"{cls.__module__}.{cls.__qualname__}", CredentialKind.UNKNOWN)


def _default_loader() -> Loader:
    try:
        module: Any = import_module("google.auth")
    except ImportError:
        raise GcpError(
            "load credentials",
            "google-auth is not installed (poetry install --extras gcp)",
        ) from None
    loader: Loader = module.default
    return loader


@dataclass(frozen=True, slots=True)
class AdcCredentials:
    """Credentials resolved through ADC; :meth:`describe` never shows token material."""

    credentials: Any
    kind: CredentialKind
    quota_project: str | None

    @property
    def principal(self) -> str | None:
        """The impersonated service account, when ADC names one (users stay anonymous)."""
        for attribute in ("service_account_email", "signer_email"):
            value = getattr(self.credentials, attribute, None)
            if isinstance(value, str) and value.endswith(".iam.gserviceaccount.com"):
                return value
        return None

    def describe(self) -> dict[str, object]:
        return {
            "credential_kind": self.kind.value,
            "principal": self.principal,
            "quota_project": self.quota_project,
        }


def load_credentials(project: GcpProject, *, loader: Loader | None = None) -> AdcCredentials:
    """Resolve ADC for ``project`` and apply the credential policy.

    The quota project is set to the configured project, so API usage is attributed there,
    and never to whatever project the ADC login happens to name.

    A federated credential gets no quota project. google-auth would also send it on the
    ``generateAccessToken`` call that impersonates the service account, and Google then
    requires ``serviceusage.services.use`` from the federated identity itself, which it
    deliberately lacks. Without the header, usage is attributed to the service account's
    own project, which is the configured one.
    """
    load = loader or _default_loader()
    with guard("load credentials"):
        credentials, _ = load(scopes=list(SCOPES), quota_project_id=project.project_id)
    kind = classify(credentials)
    if kind is CredentialKind.SERVICE_ACCOUNT_KEY:
        raise CredentialPolicyError(
            "ADC resolved to a service account key file; long-lived keys are not used. Unset "
            "GOOGLE_APPLICATION_CREDENTIALS and use gcloud application-default login or "
            "Workload Identity Federation."
        )
    if project.auth_mode == "workload-identity" and kind is not CredentialKind.WORKLOAD_IDENTITY:
        raise CredentialPolicyError(
            f"GCP_AUTH_MODE=workload-identity requires a federated credential, not {kind.value}."
        )
    if kind is CredentialKind.UNKNOWN:
        raise CredentialPolicyError("ADC resolved to an unrecognised credential type.")
    if kind is CredentialKind.WORKLOAD_IDENTITY:
        with guard("load credentials"):
            credentials = credentials.with_quota_project(None)
    quota = getattr(credentials, "quota_project_id", None)
    return AdcCredentials(credentials, kind, quota if isinstance(quota, str) else None)


def default_request() -> Any:
    try:
        transport: Any = import_module("google.auth.transport.requests")
    except ImportError:
        raise GcpError(
            "refresh credentials", "google-auth is not installed (poetry install --extras gcp)"
        ) from None
    return transport.Request()


def verify(
    adc: AdcCredentials,
    *,
    request_factory: Callable[[], Any] = default_request,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> dict[str, object]:
    """Refresh the credential once and report the outcome (never the token)."""
    with guard("refresh credentials"):
        adc.credentials.refresh(request_factory())
    expiry = getattr(adc.credentials, "expiry", None)
    remaining: int | None = None
    if isinstance(expiry, datetime):
        aware = expiry if expiry.tzinfo else expiry.replace(tzinfo=UTC)  # google-auth: naive UTC
        remaining = int((aware - now()).total_seconds())
    if not getattr(adc.credentials, "token", None):
        raise GcpError("refresh credentials", "no access token was issued")
    return {"status": "authenticated", **adc.describe(), "token_valid_seconds": remaining}


Transport = Callable[[str, str, Mapping[str, object] | None], tuple[int, Mapping[str, object]]]


def session_transport(adc: AdcCredentials, *, timeout: float = 30.0) -> Transport:
    """A JSON-over-HTTPS transport authorised by ADC (``AuthorizedSession``)."""
    try:
        module: Any = import_module("google.auth.transport.requests")
    except ImportError:
        raise GcpError(
            "open session", "google-auth is not installed (poetry install --extras gcp)"
        ) from None
    session = module.AuthorizedSession(adc.credentials)

    def send(
        method: str, url: str, body: Mapping[str, object] | None
    ) -> tuple[int, Mapping[str, object]]:
        response = session.request(method, url, json=body, timeout=timeout)
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        return int(response.status_code), payload if isinstance(payload, Mapping) else {}

    return send
