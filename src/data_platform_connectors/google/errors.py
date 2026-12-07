"""Sanitised Google Cloud failures: a fixed category, the HTTP status and a reason code.

Google API errors quote principals, project numbers, resource paths and SQL text, so every
failure becomes :class:`GcpError` with an operation, a category chosen from fixed text, the
numeric status and Google's machine-readable reason (``accessDenied``, ``SERVICE_DISABLED``,
...). The original message is matched against fixed phrases to choose the category and is
never included; the original exception is not chained.

Works without the Google libraries installed: errors are recognised by attribute and class
name, not imported types.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager

# Reason codes (BigQuery REST ``errors[].reason`` and google.rpc ErrorInfo ``reason``).
_REASONS: dict[str, str] = {
    "accessDenied": "permission denied",
    "IAM_PERMISSION_DENIED": "permission denied",
    "notFound": "not found",
    "duplicate": "already exists",
    "SERVICE_DISABLED": "the API is not enabled in the project",
    "accessNotConfigured": "the API is not enabled in the project",
    "BILLING_DISABLED": "the operation requires billing, which is disabled (blocked by policy)",
    "billingNotEnabled": "the operation requires billing, which is disabled (blocked by policy)",
    "bytesBilledLimitExceeded": "the query would exceed the maximum bytes billed",
    "quotaExceeded": "a quota was exceeded",
    "rateLimitExceeded": "a rate limit was exceeded",
    "RESOURCE_EXHAUSTED": "a quota was exceeded",
    "invalidQuery": "the query was rejected as invalid",
    "invalid": "the request was rejected as invalid",
    "responseTooLarge": "the response is too large",
    "backendError": "a transient backend error",
    "ACCESS_TOKEN_SCOPE_INSUFFICIENT": "the credential lacks the required OAuth scope",
    "USER_PROJECT_DENIED": "the quota project cannot be used by this principal",
}
_STATUS: dict[int, str] = {
    400: "the request was rejected as invalid",
    401: "authentication failed (credentials missing, expired or revoked)",
    403: "permission denied",
    404: "not found",
    409: "already exists",
    412: "a precondition failed",
    429: "a quota or rate limit was exceeded",
    500: "a transient backend error",
    503: "the service is unavailable",
}
# Fixed phrases searched in the lower-cased message to refine the category; never echoed.
_PHRASES: tuple[tuple[str, str], ...] = (
    ("billing has not been enabled", _REASONS["BILLING_DISABLED"]),
    ("requires billing", _REASONS["BILLING_DISABLED"]),
    ("billing account", _REASONS["BILLING_DISABLED"]),
    ("sandbox", "the operation is not available in the BigQuery sandbox (blocked)"),
    ("dml queries are not allowed", "the operation is not available in the BigQuery sandbox"),
    ("streaming insert is not allowed", "the operation is not available in the BigQuery sandbox"),
    ("has not been used in project", _REASONS["SERVICE_DISABLED"]),
    ("it is disabled", _REASONS["SERVICE_DISABLED"]),
    ("bytes billed", _REASONS["bytesBilledLimitExceeded"]),
    ("free daily read quota", "the Firestore free daily quota is exhausted"),
    ("free daily write quota", "the Firestore free daily quota is exhausted"),
    ("free daily", "the Firestore free daily quota is exhausted"),
    ("quota exceeded", _REASONS["quotaExceeded"]),
)
_CLASS: dict[str, str] = {
    "DefaultCredentialsError": (
        "Application Default Credentials were not found "
        "(run: gcloud auth application-default login)"
    ),
    "RefreshError": "the credentials could not be refreshed (sign in again)",
    "TransportError": "the network request to Google failed",
    "ReauthFailError": "the credentials need re-authentication (sign in again)",
    "ConnectionError": "the network request to Google failed",
    "Timeout": "the request timed out",
    "ReadTimeout": "the request timed out",
    "DeadlineExceeded": "the request timed out",
    "RetryError": "the request kept failing and its retries were exhausted",
    "TimeoutError": "the request timed out",
}


class GcpPolicyError(RuntimeError):
    """A request refused by the platform's own policy (billing, Sandbox, target, credentials).

    Raised before or instead of contacting Google; the message is fixed text with names only.
    """


class GcpError(RuntimeError):
    """A sanitised Google Cloud failure."""

    def __init__(
        self,
        operation: str,
        category: str,
        *,
        status: int | None = None,
        reason: str | None = None,
    ) -> None:
        detail = ", ".join(
            part
            for part in (
                f"HTTP {status}" if status is not None else "",
                f"reason {reason}" if reason else "",
            )
            if part
        )
        super().__init__(f"{operation} failed: {category}" + (f" ({detail})." if detail else "."))
        self.operation = operation
        self.category = category
        self.status = status
        self.reason = reason

    def describe(self) -> dict[str, object]:
        return {
            "error": str(self),
            "operation": self.operation,
            "category": self.category,
            "http_status": self.status,
            "reason": self.reason,
        }

    @property
    def requires_billing(self) -> bool:
        return "requires billing" in self.category or "sandbox" in self.category


def _known_reason(value: object) -> str | None:
    """Only reason codes from the fixed table are kept (reasons are free text elsewhere)."""
    return value if isinstance(value, str) and value in _REASONS else None


def _reason_from_errors(errors: object) -> str | None:
    if isinstance(errors, Sequence) and not isinstance(errors, str):
        for item in errors:
            if isinstance(item, Mapping) and (found := _known_reason(item.get("reason"))):
                return found
    return None


def _phrase(text: str) -> str | None:
    lowered = text.lower()
    for phrase, category in _PHRASES:
        if phrase in lowered:
            return category
    return None


def _status(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and 100 <= value <= 599:
        return value
    return None


def sanitise(operation: str, error: BaseException) -> GcpError:
    """A fixed description of ``error``; never its message."""
    if isinstance(error, GcpError):
        return error
    name = type(error).__name__
    raw_code = getattr(error, "code", None)
    status = _status(raw_code)
    reason = _known_reason(getattr(error, "reason", None)) or _reason_from_errors(
        getattr(error, "errors", None)
    )
    phrase = _phrase(str(error))
    if reason is not None:
        category = _REASONS[reason]
        # A generic reason is refined by a fixed phrase (e.g. accessDenied for billing).
        if phrase is not None and reason in {"accessDenied", "invalidQuery", "invalid"}:
            category = phrase
        return GcpError(operation, category, status=status, reason=reason)
    if phrase is not None:
        return GcpError(operation, phrase, status=status)
    if name in _CLASS:
        return GcpError(operation, _CLASS[name], status=status)
    if status is not None:
        return GcpError(
            operation, _STATUS.get(status, "Google rejected the request"), status=status
        )
    return GcpError(operation, f"unexpected {name}")


def from_http(operation: str, status: int, body: Mapping[str, object] | None) -> GcpError:
    """A sanitised error from a REST response body (``{"error": {...}}``)."""
    error = body.get("error") if isinstance(body, Mapping) else None
    reason: str | None = None
    message = ""
    if isinstance(error, Mapping):
        message = str(error.get("message", ""))
        details = error.get("details")
        if isinstance(details, Sequence) and not isinstance(details, str):
            for item in details:
                if isinstance(item, Mapping) and (found := _known_reason(item.get("reason"))):
                    reason = found
                    break
        reason = (
            reason or _reason_from_errors(error.get("errors")) or _known_reason(error.get("status"))
        )
    phrase = _phrase(message)
    if reason is not None:
        category = _REASONS[reason]
        if phrase is not None and reason in {"accessDenied", "invalid"}:
            category = phrase
    elif phrase is not None:
        category = phrase
    else:
        category = _STATUS.get(status, "Google rejected the request")
    return GcpError(operation, category, status=status, reason=reason)


@contextmanager
def guard(operation: str) -> Iterator[None]:
    """Re-raise any failure inside the block as a sanitised :class:`GcpError`."""
    try:
        yield
    except GcpError:
        raise
    except Exception as error:
        raise sanitise(operation, error) from None
