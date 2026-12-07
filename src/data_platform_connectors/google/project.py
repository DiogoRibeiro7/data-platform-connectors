"""Project identity and billing state, read through the Resource Manager and Billing APIs.

The billing policy (``GCP_ALLOW_BILLING``) is enforced against the project's *actual*
billing state, read on every hosted command:

* billing **disabled** - the expected zero-cost state; hosted work may proceed;
* billing **enabled** while the policy forbids it - every hosted operation stops and the
  discrepancy is reported (billing settings are never changed by the platform);
* billing **unknown** (the API is unreachable or the principal may not read it) - reads may
  continue with a warning, but any hosted write fails closed.
"""

from __future__ import annotations

from dataclasses import dataclass

from data_platform_connectors.google.auth import Transport
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, from_http, guard
from data_platform_connectors.google.settings import GcpProject

BILLING_URL = "https://cloudbilling.googleapis.com/v1/projects/{project}/billingInfo"
PROJECT_URL = "https://cloudresourcemanager.googleapis.com/v3/projects/{project}"


class BillingPolicyError(GcpPolicyError):
    """The project's billing state does not allow the requested operation."""


class TargetMismatchError(GcpPolicyError):
    """The configured target differs from the actual resource; refused as ambiguous."""


@dataclass(frozen=True, slots=True)
class BillingState:
    """``disabled``, ``enabled`` or ``unknown`` (with the sanitised reason it is unknown)."""

    status: str
    error: GcpError | None = None

    def describe(self) -> dict[str, object]:
        report: dict[str, object] = {"billing": self.status}
        if self.error is not None:
            report["billing_error"] = self.error.describe()
        return report


def get_json(transport: Transport, operation: str, url: str) -> dict[str, object]:
    """GET one Google REST resource; non-2xx answers become sanitised :class:`GcpError`."""
    with guard(operation):
        status, body = transport("GET", url, None)
    if not 200 <= status < 300:
        raise from_http(operation, status, body)
    return dict(body)


def read_billing(transport: Transport, project_id: str) -> BillingState:
    """The project's billing state; never raises (failures yield ``unknown``)."""
    try:
        body = get_json(transport, "read billing state", BILLING_URL.format(project=project_id))
    except GcpError as error:
        return BillingState("unknown", error)
    enabled = body.get("billingEnabled", False)  # Absent means false in the REST encoding.
    if not isinstance(enabled, bool):
        return BillingState(
            "unknown", GcpError("read billing state", "the answer had no billing flag")
        )
    return BillingState("enabled" if enabled else "disabled")


def enforce_billing(state: BillingState, project: GcpProject, *, write: bool) -> list[str]:
    """Apply the billing policy; returns warnings, or raises :class:`BillingPolicyError`."""
    if state.status == "enabled" and not project.allow_billing:
        raise BillingPolicyError(
            "Billing is enabled on the project but GCP_ALLOW_BILLING=false: hosted operations "
            "stop. Investigate the discrepancy; the platform never changes billing settings."
        )
    if state.status == "unknown":
        if write:
            raise BillingPolicyError(
                "The project's billing state could not be established; hosted writes fail "
                "closed until it can be read."
            )
        return ["billing state unknown: hosted writes are refused until it can be read"]
    return []


def read_project(transport: Transport, project: GcpProject) -> dict[str, object]:
    """Confirm the project exists, is active and has the configured project number."""
    body = get_json(transport, "read project", PROJECT_URL.format(project=project.project_id))
    name = body.get("name")
    number = None
    if isinstance(name, str) and name.startswith("projects/"):
        number = name.split("/", 1)[1]
    if number != project.project_number:
        raise TargetMismatchError(
            "GOOGLE_CLOUD_PROJECT_NUMBER does not match the project's actual number; "
            "refusing an ambiguous target."
        )
    return {"project_state": body.get("state"), "project_number_matches": True}
