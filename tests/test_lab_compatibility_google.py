"""Byte-equality of the Google Cloud modules with data-platform-lab at the source commit.

What the Google adapters send and report must not change when the lab starts importing
``errors``, ``auth``, ``project``, ``bigquery``, ``storage`` and ``pubsub`` from here: BigQuery
job configurations and their ``dpl`` labels, dataset and table reports, Cloud Storage object
names and metadata, the Pub/Sub ``dpl_key`` attribute and message bytes, the method, URL and body
of every REST call, the sanitised text of every error, and the billing decision. Each scenario
drives one module against recording stand-ins for the Google client libraries and logs, in order,
every call the module makes and what each step returned or raised. No Google library or network
is needed, except by the last test, which builds the BigQuery job configurations with the real
``google-cloud-bigquery`` (the ``bigquery`` extra) and compares the JSON its API receives.

The expected values were computed by importing this file with the lab's ``gcp/*.py`` and
``config/gcp.py`` at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with
DataExcept 1.2.0 and data-platform-core 0.2.0) in place of the modules imported below, and
running its scenario code, unchanged, on Python 3.11, 3.12, 3.13 and 3.14, which agreed; the
API configurations with google-cloud-bigquery 3.47.1. All identifiers are neutral examples.
"""

from __future__ import annotations

import base64
import dataclasses
import io
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from types import FunctionType, SimpleNamespace
from typing import Any

import pytest
from dataexcept import StorageError

from data_platform_connectors.google import auth, bigquery, errors, project, pubsub, storage
from data_platform_connectors.google import settings as gcp

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"

# Scenario code ------------------------------------------------------------------------------
#
# Everything from here to the frozen values ran unchanged against the lab's modules.

PROJECT_ID = "example-project-1"
PROJECT_NUMBER = "123456789012"
SERVICE_ACCOUNT = f"example-ci@{PROJECT_ID}.iam.gserviceaccount.com"
BUCKET = "example-bucket"
SECRET = "internal detail that must never surface"
"""Carried by the raw errors and error bodies below; no frozen output may contain it."""
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
# Arguments of the wrong type, which the modules must refuse.
TEXT: Any = "text"
NUMBER: Any = 5
BYTEARRAY: Any = bytearray(b"x")


class Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def plain(value: Any) -> Any:
    """A value as recorded: containers element-wise, long payloads and buffers by content."""
    if isinstance(value, list):
        return [plain(item) for item in value]
    if isinstance(value, tuple):
        return tuple(plain(item) for item in value)
    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, bytes) and len(value) > 64:
        return Shown(f"<{len(value)} bytes>")
    if isinstance(value, io.BytesIO):
        return Shown(f"BytesIO({value.getvalue()!r}, position={value.tell()})")
    if isinstance(value, FunctionType):
        return Shown("<function>")
    if repr(value) == object.__repr__(value):
        return Shown(f"<{type(value).__name__}>")
    return value


def shown(value: Any) -> str:
    return repr(plain(value))


def call_text(name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    parts = [shown(item) for item in args] + [
        f"{key}={shown(item)}" for key, item in kwargs.items()
    ]
    return f"{name}({', '.join(parts)})"


def _name(value: object) -> str | None:
    return None if value is None else type(value).__name__


def failure(error: BaseException) -> str:
    """The exception raised: type, message, fields, and what it chains or hides."""
    text = f"raised {type(error).__name__}: {error}"
    if isinstance(error, errors.GcpError):
        text += f" {json.dumps(error.describe())}"
    if isinstance(error, StorageError):
        text += f" location={error.location!r} operation={error.operation!r}"
    return (
        f"{text} [cause={_name(error.__cause__)}, context={_name(error.__context__)}, "
        f"suppressed={error.__suppress_context__}]"
    )


class Log:
    """Every call made on the stand-ins and the outcome of every step, in order."""

    def __init__(self) -> None:
        self.lines: list[str] = []

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        self.lines.append(call_text(name, args, kwargs))

    def step(
        self, label: str, function: Callable[[], Any], render: Callable[[Any], str] = shown
    ) -> Any:
        """Run ``function`` and log what it returned or raised; ``None`` if it raised."""
        try:
            result = function()
        except Exception as error:
            self.lines.append(f"{label}: {failure(error)}")
            return None
        self.lines.append(f"{label}: returned {render(result)}")
        return result


class ApiError(Exception):
    """Shaped like a google.api_core exception: ``code``, ``errors`` and ``reason`` if given."""

    def __init__(self, message: str = SECRET, **attributes: Any) -> None:
        super().__init__(message)
        for name, value in attributes.items():
            setattr(self, name, value)


def api_error(name: str, message: str = SECRET, **attributes: Any) -> Exception:
    """An exception whose class name is a Google one (``Forbidden``, ``NotFound``...)."""
    error: Exception = type(name, (ApiError,), {})(message, **attributes)
    return error


def fail(failures: dict[str, tuple[str, dict[str, Any]]], operation: str) -> None:
    if operation in failures:
        name, attributes = failures[operation]
        raise api_error(name, **attributes)


def constructor(log: Log, name: str) -> Callable[..., Any]:
    """A recording stand-in for a client class."""

    def build(*args: Any, **kwargs: Any) -> Any:
        log.record(name, *args, **kwargs)
        return Shown(f"<{name}>")

    return build


@contextmanager
def patched(module: Any, log: Log, provided: Any) -> Iterator[None]:
    """Replace the module global ``import_module``: it records the call and returns ``provided``.

    ``None`` stands for a library that is not installed.
    """

    def import_module(name: str, *args: Any) -> Any:
        log.record("import_module", name, *args)
        if provided is None:
            raise ModuleNotFoundError(f"No module named {name!r}")
        return provided

    original = module.import_module
    module.import_module = import_module
    try:
        yield
    finally:
        module.import_module = original


def _project(*, auth_mode: str = "adc", allow_billing: bool = False) -> Any:
    return gcp.GcpProject(PROJECT_ID, PROJECT_NUMBER, auth_mode, allow_billing)


def _adc(kind: str = "user") -> Any:
    return auth.AdcCredentials(Shown("<adc credentials>"), auth.CredentialKind(kind), PROJECT_ID)


SCENARIOS: dict[str, Callable[[], list[str]]] = {}


def scenario(function: Callable[[], list[str]]) -> Callable[[], list[str]]:
    SCENARIOS[function.__name__] = function
    return function


# Errors: sanitise, from_http, guard and GcpError.

# (class name, raw message, attributes): every raw message is withheld from the result.
SANITISE_CASES: dict[str, tuple[str, str, dict[str, Any]]] = {
    "access denied": (
        "Forbidden",
        f"Access Denied: Table {PROJECT_ID}:secret.t: User {SERVICE_ACCOUNT}. {SECRET}",
        {"code": 403, "errors": [{"reason": "accessDenied", "message": SECRET}]},
    ),
    "billing not enabled": (
        "Forbidden",
        f"Billing has not been enabled for this project. {SECRET}",
        {"code": 403, "errors": [{"reason": "accessDenied"}]},
    ),
    "billing account": ("Forbidden", f"The billing account is closed. {SECRET}", {"code": 403}),
    "requires billing": (
        "PermissionDenied",
        f"This API method requires billing to be enabled. {SECRET}",
        {"code": 403, "reason": "BILLING_DISABLED"},
    ),
    "dml in the sandbox": (
        "BadRequest",
        f"DML queries are not allowed in the free tier. {SECRET}",
        {"code": 400},
    ),
    "streaming in the sandbox": (
        "BadRequest",
        f"Streaming insert is not allowed in the free tier. {SECRET}",
        {"code": 400, "errors": [{"reason": "invalid"}]},
    ),
    "sandbox": (
        "BadRequest",
        f"Not available in the BigQuery sandbox. {SECRET}",
        {"code": 400, "errors": [{"reason": "invalidQuery"}]},
    ),
    "bytes billed limit": (
        "Forbidden",
        f"Query exceeded limit for bytes billed: 10485760. 20971520 or higher required. {SECRET}",
        {"code": 400, "errors": [{"reason": "bytesBilledLimitExceeded"}]},
    ),
    "bytes billed phrase": ("BadRequest", f"Too many bytes billed. {SECRET}", {"code": 400}),
    "quota exceeded": ("TooManyRequests", f"Quota exceeded for metric. {SECRET}", {"code": 429}),
    "rate limit": (
        "TooManyRequests",
        SECRET,
        {"code": 429, "errors": [SECRET, {"reason": 5}, {"reason": "rateLimitExceeded"}]},
    ),
    "firestore free quota": (
        "ResourceExhausted",
        f"Free daily read quota has been exceeded. {SECRET}",
        {"code": 429},
    ),
    "service disabled": (
        "PermissionDenied",
        f"API has not been used in project {PROJECT_NUMBER} before or it is disabled. {SECRET}",
        {"code": 403, "reason": "SERVICE_DISABLED"},
    ),
    "disabled phrase": ("PermissionDenied", f"The API: it is disabled. {SECRET}", {"code": 403}),
    "unknown reason": ("PermissionDenied", SECRET, {"code": 403, "reason": f"user {SECRET}"}),
    "scope": (
        "Forbidden",
        SECRET,
        {"code": 403, "errors": [{"reason": "ACCESS_TOKEN_SCOPE_INSUFFICIENT"}]},
    ),
    "not found": ("NotFound", f"Not found: Dataset {PROJECT_ID}:x. {SECRET}", {"code": 404}),
    "already exists": ("Conflict", SECRET, {"code": 409, "errors": [{"reason": "duplicate"}]}),
    "precondition": ("PreconditionFailed", SECRET, {"code": 412}),
    "unavailable": ("ServiceUnavailable", SECRET, {"code": 503}),
    "unlisted status": ("ImATeapot", SECRET, {"code": 418}),
    "boolean code": ("Strange", SECRET, {"code": True}),
    "code out of range": ("Strange", SECRET, {"code": 99}),
    "code as text": ("Strange", SECRET, {"code": "403"}),
    "errors as text": ("Strange", SECRET, {"errors": "accessDenied"}),
    "default credentials": (
        "DefaultCredentialsError",
        f"File /home/someone/{SERVICE_ACCOUNT}.json was not found. {SECRET}",
        {},
    ),
    "refresh": ("RefreshError", SECRET, {}),
    "transport": ("TransportError", SECRET, {}),
    "reauthentication": ("ReauthFailError", SECRET, {}),
    "timeout": ("Timeout", SECRET, {}),
    "deadline": ("DeadlineExceeded", SECRET, {"code": 504}),
    "retries": ("RetryError", SECRET, {}),
    "unexpected": ("Unexplained", SECRET, {}),
}
# (status, body) of a REST answer.
FROM_HTTP_CASES: dict[str, tuple[int, Any]] = {
    "service disabled": (
        403,
        {
            "error": {
                "status": "PERMISSION_DENIED",
                "message": f"Permission denied on {PROJECT_ID}. {SECRET}",
                "details": [{"@type": "google.rpc.ErrorInfo", "reason": "SERVICE_DISABLED"}],
            }
        },
    ),
    "monitoring without billing": (
        403,
        {
            "error": {
                "code": 403,
                "status": "PERMISSION_DENIED",
                "message": f"This API method requires billing to be enabled. Please enable "
                f"billing on project #{PROJECT_NUMBER}. {SECRET}",
            }
        },
    ),
    "billing account": (
        403,
        {
            "error": {
                "message": f"The billing account for the project is disabled. {SECRET}",
                "errors": [{"reason": "accessDenied"}],
            }
        },
    ),
    "resource exhausted": (429, {"error": {"status": "RESOURCE_EXHAUSTED", "message": SECRET}}),
    "invalid refined": (
        400,
        {
            "error": {
                "status": "INVALID_ARGUMENT",
                "message": f"The API: it is disabled. {SECRET}",
                "details": [SECRET, {"reason": "invalid"}],
            }
        },
    ),
    "invalid query kept": (
        400,
        {
            "error": {
                "message": f"Too many bytes billed. {SECRET}",
                "errors": [{"reason": "invalidQuery"}],
            }
        },
    ),
    "user project denied": (
        403,
        {
            "error": {
                "status": "IAM_PERMISSION_DENIED",
                "details": [{"reason": "USER_PROJECT_DENIED"}],
            }
        },
    ),
    "details not a list": (401, {"error": {"details": SECRET, "errors": [{"reason": "notFound"}]}}),
    "no body": (404, None),
    "error as text": (404, {"error": SECRET}),
    "empty body": (500, {}),
    "unlisted status": (418, {"error": {"message": SECRET}}),
    "body not a mapping": (503, [SECRET]),
}


def render_gcp_error(error: Any) -> str:
    return json.dumps({**error.describe(), "requires_billing": error.requires_billing})


@scenario
def errors_sanitise() -> list[str]:
    log = Log()
    for case, (name, message, attributes) in SANITISE_CASES.items():
        raw = api_error(name, message, **attributes)
        log.step(case, partial(errors.sanitise, "run query", raw), render_gcp_error)
    for raw in (
        ValueError(SECRET),
        TimeoutError(SECRET),
        ConnectionError(SECRET),
        KeyError(SECRET),
    ):
        log.step(type(raw).__name__, partial(errors.sanitise, "run query", raw), render_gcp_error)
    kept = errors.GcpError("inner", "already sanitised", status=409, reason="duplicate")
    log.step("a GcpError", lambda: errors.sanitise("outer", kept) is kept)
    return log.lines


@scenario
def errors_from_http() -> list[str]:
    log = Log()
    for case, (status, body) in FROM_HTTP_CASES.items():
        log.step(case, partial(errors.from_http, "read state", status, body), render_gcp_error)
    return log.lines


@scenario
def errors_guard_and_text() -> list[str]:
    log = Log()

    def guarded(error: Exception | None) -> str:
        with errors.guard("guarded operation"):
            if error is not None:
                raise error
        return "nothing raised"

    raised: dict[str, Exception | None] = {
        "api error": api_error("Forbidden", code=403, errors=[{"reason": "accessDenied"}]),
        "GcpError": errors.GcpError("inner", "kept as raised", status=409, reason="duplicate"),
        "policy error": errors.GcpPolicyError(f"refused. {SECRET}"),
        "ValueError": ValueError(SECRET),
        "nothing": None,
    }
    for case, error in raised.items():
        log.step(case, partial(guarded, error))
    for status, reason in ((None, None), (403, None), (None, "notFound"), (404, "notFound")):
        error = errors.GcpError("read table", "not found", status=status, reason=reason)
        log.step(f"GcpError {status} {reason}", partial(str, error))
    log.step("policy error type", lambda: errors.GcpPolicyError.__mro__[1].__name__)
    return log.lines


# Auth: credential classes, the credential policy, refresh, and the REST session.


class Credentials:
    """A credential stand-in; ``credentials`` renames its class after a google-auth one."""

    quota_project_id: object

    def __init__(self, log: Log, **attributes: Any) -> None:
        self.log = log
        self.token: str | None = None
        self.expiry: datetime | None = None
        for name, value in attributes.items():
            setattr(self, name, value)

    def __repr__(self) -> str:
        return f"<{type(self).__module__}.{type(self).__qualname__}>"

    def with_quota_project(self, quota_project_id: str | None) -> Any:
        self.log.record("with_quota_project", quota_project_id)
        refused = getattr(self, "quota_error", None)
        if refused is not None:
            raise api_error(refused)
        changed = type(self).__new__(type(self))
        changed.__dict__.update(self.__dict__)
        changed.quota_project_id = quota_project_id
        return changed

    def refresh(self, request: object) -> None:
        self.log.record("refresh", request)
        refused = getattr(self, "refresh_error", None)
        if refused is not None:
            raise api_error(refused)
        self.token = getattr(self, "issued_token", "fake-token-never-reported")
        self.expiry = getattr(self, "issued_expiry", None)


def credentials(log: Log, module: str, name: str = "Credentials", **attributes: Any) -> Any:
    cls = type(name, (Credentials,), {"__module__": module, "__qualname__": name})
    return cls(log, **attributes)


def loader(log: Log, found: Any) -> Callable[..., Any]:
    """A recording stand-in for ``google.auth.default``; an ``str`` raises that error."""

    def default(*args: Any, **kwargs: Any) -> Any:
        log.record("default", *args, **kwargs)
        if isinstance(found, str):
            raise api_error(found, f"File /home/someone/{SERVICE_ACCOUNT}.json. {SECRET}")
        return found, "project-named-by-the-login"

    return default


def render_adc(adc: Any) -> str:
    return f"{adc.credentials!r} {json.dumps(adc.describe())}"


CREDENTIAL_CLASSES = [
    ("google.oauth2.credentials", "Credentials"),
    ("google.auth.identity_pool", "Credentials"),
    ("google.auth.aws", "Credentials"),
    ("google.auth.pluggable", "Credentials"),
    ("google.auth.external_account", "Credentials"),
    ("google.auth.impersonated_credentials", "Credentials"),
    ("google.auth.compute_engine.credentials", "Credentials"),
    ("google.oauth2.service_account", "Credentials"),
    ("google.oauth2.credentials", "UserAccessTokenCredentials"),
    ("google.auth.compute_engine", "Credentials"),
    ("somebody.else", "Credentials"),
]
# (GCP_AUTH_MODE, credential module, credential attributes).
LOAD_CASES: dict[str, tuple[str, str, dict[str, Any]]] = {
    "user": ("adc", "google.oauth2.credentials", {"quota_project_id": PROJECT_ID}),
    "user without a quota project": ("adc", "google.oauth2.credentials", {}),
    "user with an odd quota project": ("adc", "google.oauth2.credentials", {"quota_project_id": 7}),
    "impersonated": (
        "adc",
        "google.auth.impersonated_credentials",
        {"service_account_email": SERVICE_ACCOUNT, "quota_project_id": PROJECT_ID},
    ),
    "metadata server": (
        "adc",
        "google.auth.compute_engine.credentials",
        {"service_account_email": "default"},
    ),
    "federated in adc mode": (
        "adc",
        "google.auth.identity_pool",
        {"service_account_email": SERVICE_ACCOUNT, "quota_project_id": PROJECT_ID},
    ),
    "federated": (
        "workload-identity",
        "google.auth.external_account",
        {"signer_email": SERVICE_ACCOUNT, "quota_project_id": PROJECT_ID},
    ),
    "federated, quota project refused": (
        "workload-identity",
        "google.auth.identity_pool",
        {"quota_error": "RefreshError"},
    ),
    "user in federation mode": ("workload-identity", "google.oauth2.credentials", {}),
    "metadata server in federation mode": (
        "workload-identity",
        "google.auth.compute_engine.credentials",
        {},
    ),
    "key file": (
        "adc",
        "google.oauth2.service_account",
        {"service_account_email": SERVICE_ACCOUNT},
    ),
    "key file in federation mode": ("workload-identity", "google.oauth2.service_account", {}),
    "unknown": ("adc", "somebody.else", {}),
}


@scenario
def auth_classify() -> list[str]:
    log = Log()
    for module, name in CREDENTIAL_CLASSES:
        found = credentials(log, module, name)
        classify = partial(auth.classify, found)
        log.step(f"{module}.{name}", classify, lambda kind: str(kind.value))
    log.step("scopes", lambda: auth.SCOPES)
    return log.lines


@scenario
def auth_load_credentials() -> list[str]:
    log = Log()
    for case, (mode, module, attributes) in LOAD_CASES.items():
        found = credentials(log, module, **attributes)
        load = partial(auth.load_credentials, _project(auth_mode=mode), loader=loader(log, found))
        log.step(case, load, render_adc)
    for refused in ("DefaultCredentialsError", "RefreshError", "TransportError"):
        load = partial(auth.load_credentials, _project(), loader=loader(log, refused))
        log.step(refused, load)
    found = credentials(log, "google.oauth2.credentials")
    with patched(auth, log, SimpleNamespace(default=loader(log, found))):
        log.step("the default loader", partial(auth.load_credentials, _project()), render_adc)
    with patched(auth, log, None):
        log.step("without google-auth", partial(auth.load_credentials, _project()))
    return log.lines


VERIFY_CASES: dict[str, dict[str, Any]] = {
    "naive expiry (UTC)": {"issued_expiry": datetime(2026, 12, 7, 13, 0)},
    "aware expiry": {
        "issued_expiry": datetime(2026, 12, 7, 13, 30, tzinfo=timezone(timedelta(hours=1)))
    },
    "no expiry": {},
    "expired": {"issued_expiry": datetime(2026, 12, 7, 11, 59, 30)},
    "no token": {"issued_token": ""},
    "refresh fails": {"refresh_error": "RefreshError"},
}


@scenario
def auth_verify() -> list[str]:
    log = Log()
    for case, attributes in VERIFY_CASES.items():
        found = credentials(log, "google.oauth2.credentials", **attributes)
        adc = auth.AdcCredentials(found, auth.CredentialKind.USER, PROJECT_ID)
        check = partial(
            auth.verify, adc, request_factory=lambda: Shown("Request()"), now=lambda: NOW
        )
        log.step(case, check, json.dumps)
    federated = credentials(log, "google.auth.identity_pool", service_account_email=SERVICE_ACCOUNT)
    adc = auth.AdcCredentials(federated, auth.CredentialKind.WORKLOAD_IDENTITY, None)
    transport = SimpleNamespace(Request=constructor(log, "Request"))
    with patched(auth, log, transport):
        log.step("default request", partial(auth.verify, adc, now=lambda: NOW), json.dumps)
    with patched(auth, log, None):
        log.step("without google-auth", partial(auth.verify, adc, now=lambda: NOW))
        log.step("default_request without google-auth", auth.default_request)
    return log.lines


class Response:
    def __init__(self, status_code: object, payload: object) -> None:
        self.status_code = status_code
        self.payload = payload

    def json(self) -> object:
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


class Session:
    """A recording stand-in for ``AuthorizedSession``; it gives ``answers`` in order."""

    def __init__(self, log: Log, answers: list[Response], credentials: object) -> None:
        log.record("AuthorizedSession", credentials)
        self.log = log
        self.answers = answers

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        self.log.record("request", method, url, **kwargs)
        return self.answers.pop(0)


@scenario
def auth_session_transport() -> list[str]:
    log = Log()
    answers = [
        Response(200, {"billingEnabled": False, "projectId": PROJECT_ID}),
        Response(201, ["not", "a", "mapping"]),
        Response(204, ValueError(SECRET)),
        Response("404", {"error": {"status": "NOT_FOUND"}}),
        Response(200, {}),
    ]
    module = SimpleNamespace(AuthorizedSession=partial(Session, log, answers))
    url = f"https://cloudbilling.googleapis.com/v1/projects/{PROJECT_ID}/billingInfo"
    with patched(auth, log, module):
        send = log.step("session", partial(auth.session_transport, _adc()))
        log.step("GET", partial(send, "GET", url, None))
        log.step("POST", partial(send, "POST", f"{url}:check", {"a": 1, "b": [True, None]}))
        log.step("not JSON", partial(send, "DELETE", url, None))
        log.step("status as text", partial(send, "GET", url, None))
        slow = log.step(
            "session with a timeout", partial(auth.session_transport, _adc(), timeout=5)
        )
        log.step("GET with a timeout", partial(slow, "GET", url, None))
    with patched(auth, log, None):
        log.step("without google-auth", partial(auth.session_transport, _adc()))
    return log.lines


# Project: billing state, the billing policy, and project identity, over a recording transport.


class Transport:
    """A recording REST transport: answers by URL fragment; a ``str`` raises that error."""

    def __init__(self, log: Log, answers: dict[str, Any]) -> None:
        self.log = log
        self.answers = answers

    def __call__(self, method: str, url: str, body: object) -> Any:
        self.log.record("transport", method, url, body)
        for fragment, answer in self.answers.items():
            if fragment in url:
                if isinstance(answer, str):
                    raise api_error(answer)
                return answer
        return 404, {"error": {"status": "NOT_FOUND", "message": SECRET}}


BILLING_ANSWERS: dict[str, Any] = {
    "enabled": (
        200,
        {
            "name": f"projects/{PROJECT_ID}/billingInfo",
            "projectId": PROJECT_ID,
            "billingEnabled": True,
        },
    ),
    "disabled": (200, {"projectId": PROJECT_ID, "billingEnabled": False}),
    "flag absent": (200, {"projectId": PROJECT_ID}),
    "flag not boolean": (200, {"billingEnabled": "true"}),
    "permission denied": (
        403,
        {
            "error": {
                "status": "PERMISSION_DENIED",
                "message": f"Permission denied for {SERVICE_ACCOUNT}. {SECRET}",
                "details": [{"reason": "IAM_PERMISSION_DENIED"}],
            }
        },
    ),
    "api disabled": (
        403,
        {"error": {"message": f"API has not been used in project {PROJECT_NUMBER}. {SECRET}"}},
    ),
    "server error": (500, {}),
    "accepted": (202, {"billingEnabled": False}),
    "redirect": (302, {"billingEnabled": False}),
    "transport failure": "TransportError",
}
PROJECT_ANSWERS: dict[str, Any] = {
    "matching": (
        200,
        {"name": f"projects/{PROJECT_NUMBER}", "projectId": PROJECT_ID, "state": "ACTIVE"},
    ),
    "pending deletion": (200, {"name": f"projects/{PROJECT_NUMBER}", "state": "DELETE_REQUESTED"}),
    "other number": (200, {"name": "projects/999999999", "state": "ACTIVE"}),
    "no name": (200, {"state": "ACTIVE"}),
    "not a project": (200, {"name": f"folders/{PROJECT_NUMBER}"}),
    "permission denied": (403, {"error": {"status": "PERMISSION_DENIED", "message": SECRET}}),
    "transport failure": "ConnectionError",
}


@scenario
def project_read_billing() -> list[str]:
    log = Log()
    for case, answer in BILLING_ANSWERS.items():
        transport = Transport(log, {"cloudbilling": answer})
        read = partial(project.read_billing, transport, PROJECT_ID)
        log.step(case, read, lambda state: json.dumps(state.describe()))
    log.step("urls", lambda: (project.BILLING_URL, project.PROJECT_URL))
    return log.lines


@scenario
def project_enforce_billing() -> list[str]:
    log = Log()
    unreadable = errors.GcpError("read billing state", "permission denied", status=403)
    for status in ("disabled", "enabled", "unknown", "suspended"):
        state = project.BillingState(status, unreadable if status == "unknown" else None)
        log.step(f"describe {status}", state.describe, json.dumps)
        for allow_billing in (False, True):
            for write in (False, True):
                enforce = partial(
                    project.enforce_billing,
                    state,
                    _project(allow_billing=allow_billing),
                    write=write,
                )
                log.step(f"{status}, allow_billing={allow_billing}, write={write}", enforce)
    return log.lines


@scenario
def project_read_project() -> list[str]:
    log = Log()
    for case, answer in PROJECT_ANSWERS.items():
        transport = Transport(log, {"cloudresourcemanager": answer})
        log.step(case, partial(project.read_project, transport, _project()))
    transport = Transport(log, {"/ok": (204, {}), "/moved": (302, {})})
    for path in ("/ok", "/moved", "/missing"):
        url = f"https://example.invalid/v1{path}"
        log.step(f"get_json {path}", partial(project.get_json, transport, "read thing", url))
    return log.lines


# BigQuery: recording stand-ins for the client library and its client.


class Made:
    """What a stand-in constructor returned: its ``repr`` is the call, its attributes the args."""

    def __init__(self, name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> None:
        self.text = call_text(name, args, kwargs)
        for key, value in kwargs.items():
            setattr(self, key, value)

    def __repr__(self) -> str:
        return self.text


class BigQueryModule:
    """google.cloud.bigquery's classes as the adapter uses them; they record their arguments."""

    def __init__(self, log: Log) -> None:
        self.Client = constructor(log, "Client")

    def ScalarQueryParameter(self, *args: Any, **kwargs: Any) -> Made:
        return Made("ScalarQueryParameter", args, kwargs)

    def QueryJobConfig(self, *args: Any, **kwargs: Any) -> Made:
        return Made("QueryJobConfig", args, kwargs)

    def LoadJobConfig(self, *args: Any, **kwargs: Any) -> Made:
        return Made("LoadJobConfig", args, kwargs)

    def SchemaField(self, *args: Any, **kwargs: Any) -> Made:
        return Made("SchemaField", args, kwargs)


class Row:
    def __init__(self, values: tuple[object, ...]) -> None:
        self._values = values

    def values(self) -> tuple[object, ...]:
        return self._values


class Rows:
    def __init__(self, columns: tuple[str, ...], rows: tuple[tuple[object, ...], ...]) -> None:
        self.schema = [SimpleNamespace(name=name) for name in columns]
        self._rows = [Row(row) for row in rows]

    def __iter__(self) -> Iterator[Row]:
        return iter(self._rows)


class Job:
    """A query job; ``answer`` sets what the statement reports."""

    def __init__(self, log: Log, job_id: str, dry_run: bool, answer: dict[str, Any]) -> None:
        self.log = log
        self.job_id = job_id
        self.location = "US"
        self.state = "DONE"
        self.statement_type = answer.get("statement_type", "SELECT")
        self.total_bytes_processed = answer.get("bytes_processed", 0)
        self.total_bytes_billed = None if dry_run else answer.get("bytes_billed", 10_485_760)
        self.cache_hit = False
        self.slot_millis = None if dry_run else 42
        self.created = NOW
        self.ended = NOW + timedelta(milliseconds=1234.5)
        self.error_result = answer.get("error_result")
        self.referenced_tables = [
            SimpleNamespace(project=name[0], dataset_id=name[1], table_id=name[2])
            for name in answer.get("tables", ())
        ]
        self.columns: tuple[str, ...] = answer.get("columns", ("f0_",))
        self.rows: tuple[tuple[object, ...], ...] = answer.get("rows", ((1,),))
        self.failures: dict[str, tuple[str, dict[str, Any]]] = answer.get("failures", {})

    def __repr__(self) -> str:
        return f"<job {self.job_id}>"

    def result(self, **kwargs: Any) -> Rows:
        self.log.record(f"{self.job_id}.result", **kwargs)
        fail(self.failures, "result")
        limit = kwargs.get("max_results")
        return Rows(self.columns, self.rows if limit is None else self.rows[:limit])

    def to_arrow(self, **kwargs: Any) -> Shown:
        self.log.record(f"{self.job_id}.to_arrow", **kwargs)
        return Shown(f"ArrowTable({list(self.columns)}, {len(self.rows)} rows)")


class LoadJob:
    def __init__(self, log: Log, number: int) -> None:
        self.log = log
        self.job_id = f"load-{number}"
        self.location = "US"
        self.state = "DONE"
        self.output_rows = 3
        self.created = NOW
        self.ended = NOW + timedelta(seconds=2)
        self.error_result = None

    def result(self, **kwargs: Any) -> LoadJob:
        self.log.record(f"{self.job_id}.result", **kwargs)
        return self


class Table:
    def __init__(self, table_id: str, **attributes: Any) -> None:
        self.table_id = table_id
        self.reference = f"{PROJECT_ID}.example_dataset.{table_id}"
        self.table_type = "TABLE"
        self.num_rows: int | None = None
        self.num_bytes: int | None = None
        self.expires: datetime | None = None
        self.created: datetime | None = None
        self.labels: dict[str, str] = {}
        self.description: str | None = None
        self.schema: list[Any] = []
        self.rows: list[tuple[object, ...]] = []
        for name, value in attributes.items():
            setattr(self, name, value)

    def __repr__(self) -> str:
        return f"<table {self.table_id} labels={self.labels!r} description={self.description!r}>"


def field(name: str, field_type: str, mode: str | None) -> SimpleNamespace:
    return SimpleNamespace(name=name, field_type=field_type, mode=mode)


class BigQueryClient:
    """A recording stand-in for ``bigquery.Client``."""

    def __init__(self, log: Log) -> None:
        self.log = log
        self.location = "US"
        self.expiration_ms: object = 5_184_000_000
        self.answers: dict[str, dict[str, Any]] = {}
        self.tables: dict[str, Table] = {}
        self.jobs: dict[str, Any] = {}
        self.configs: list[Any] = []
        self.listed_jobs: list[Any] = []
        self.failures: dict[str, tuple[str, dict[str, Any]]] = {}

    def query(self, sql: str, job_config: Any, location: str | None = None) -> Job:
        self.log.record("query", sql, job_config=job_config, location=location)
        fail(self.failures, "query")
        self.configs.append(job_config)
        job_id = f"job-{len(self.jobs) + 1}"
        job = Job(self.log, job_id, bool(job_config.dry_run), self.answers.get(sql, {}))
        self.jobs[job_id] = job
        return job

    def get_job(self, job_id: str, location: str | None = None) -> Any:
        self.log.record("get_job", job_id, location=location)
        fail(self.failures, "get_job")
        return self.jobs[job_id]

    def get_dataset(self, reference: str) -> SimpleNamespace:
        self.log.record("get_dataset", reference)
        fail(self.failures, "get_dataset")
        return SimpleNamespace(
            location=self.location,
            default_table_expiration_ms=self.expiration_ms,
            created=NOW - timedelta(days=1),
        )

    def list_tables(self, reference: str) -> list[SimpleNamespace]:
        self.log.record("list_tables", reference)
        return [SimpleNamespace(reference=table.reference) for table in self.tables.values()]

    def get_table(self, reference: object) -> Table:
        self.log.record("get_table", reference)
        fail(self.failures, "get_table")
        name = str(reference).rsplit(".", 1)[-1]
        if name not in self.tables:
            raise api_error("NotFound", f"Not found: Table {reference}. {SECRET}", code=404)
        return self.tables[name]

    def load_table_from_file(self, file: Any, destination: str, **kwargs: Any) -> LoadJob:
        self.log.record("load_table_from_file", file, destination, **kwargs)
        fail(self.failures, "load")
        self.configs.append(kwargs["job_config"])
        return LoadJob(self.log, len(self.configs))

    def list_rows(self, table: Table, **kwargs: Any) -> list[Row]:
        self.log.record("list_rows", table, **kwargs)
        names = [item.name for item in table.schema]
        indexes = [names.index(item.name) for item in kwargs["selected_fields"]]
        rows = table.rows[: kwargs["max_results"]]
        return [Row(tuple(row[index] for index in indexes)) for row in rows]

    def update_table(self, table: Table, fields: list[str]) -> Table:
        self.log.record("update_table", table, fields)
        return table

    def list_jobs(self, **kwargs: Any) -> list[Any]:
        self.log.record("list_jobs", **kwargs)
        fail(self.failures, "list_jobs")
        return self.listed_jobs[: kwargs["max_results"]]

    def close(self) -> None:
        self.log.record("close")


def bigquery_settings(*, mode: str = "sandbox", allow_billing: bool = False) -> Any:
    return gcp.BigQuerySettings(
        _project(allow_billing=allow_billing), "example_dataset", "US", mode, 10_485_760
    )


def bigquery_adapter(log: Log, client: Any, *, module: Any = None, **settings: Any) -> Any:
    def factory(settings: Any, adc: Any) -> Any:
        log.record("client_factory", settings.dataset_ref, adc)
        return client

    return bigquery.BigQueryAdapter(
        bigquery_settings(**settings),
        client_factory=factory,
        module=BigQueryModule(log) if module is None else module,
    )


def render_result(result: Any) -> str:
    return json.dumps(
        {
            "columns": list(result.columns),
            "rows": repr(result.rows),
            "truncated": result.truncated,
            "plan": result.plan.describe(),
            "job": result.job.describe(),
        }
    )


def render_plan(plan: Any) -> str:
    return json.dumps(plan.describe())


def render_job(info: Any) -> str:
    return json.dumps(info.describe())


def render_health(report: Any) -> str:
    timing = type(report.pop("round_trip_ms")).__name__
    return json.dumps({**report, "round_trip_ms": timing})


NAMED_PARAMETERS: dict[str, object] = {
    "n": 7,
    "s": "x",
    "flag": True,
    "ratio": 1.5,
    "amount": Decimal("1.25"),
    "day": date(2026, 1, 2),
    "at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    "local": datetime(2026, 1, 2, 3, 4, 5),
    "raw": b"\x00\xff",
}
SANDBOX_STATEMENTS = [
    "DELETE FROM t WHERE true",
    "insert into t values (1)",
    "  -- comment\nUPDATE t SET a = 1 WHERE true",
    "/* leading */ MERGE t USING s ON false WHEN NOT MATCHED THEN INSERT ROW",
    "/* multi\nline */ -- and\n truncate table t",
    "TRUNCATE TABLE t",
    "BEGIN TRANSACTION",
    "commit",
    "Rollback",
    "EXPORT DATA OPTIONS(uri='gs://example-bucket/*') AS SELECT 1",
    "LOAD DATA INTO t FROM FILES(uris=['gs://example-bucket/x'])",
    "SELECT 1 -- DELETE",
    "SELECT 'INSERT'",
    "DELETED_ROWS",
]


@scenario
def bigquery_queries() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["SELECT @n, @s"] = {
        "columns": ("n", "s"),
        "rows": ((7, "x"),),
        "bytes_processed": 2048,
        "tables": [(PROJECT_ID, "example_dataset", "events")],
    }
    adapter = bigquery_adapter(log, client)
    named = partial(adapter.query, "SELECT @n, @s", NAMED_PARAMETERS, operation="explore data")
    log.step("named parameters", named, render_result)
    positional = partial(adapter.query, "SELECT ?", [True, 1, 1.5, "a"], operation="health")
    log.step("positional parameters", positional, render_result)
    for operation in ("query", "dry-run", "Explore Data", "Weird Op!", "9lives", "x" * 64, "a_b-c"):
        run = partial(adapter.query, "SELECT 1", operation=operation)
        log.step(f"operation {operation!r}", run, render_result)
    log.step("unsupported parameter", partial(adapter.query, "SELECT @x", {"x": [1]}))
    log.step("unsupported positional", partial(adapter.query, "SELECT ?", [None]))
    return log.lines


@scenario
def bigquery_dry_runs() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["SELECT * FROM big"] = {
        "bytes_processed": 123_456_789,
        "tables": [(PROJECT_ID, "example_dataset", "big"), ("other-project", "shared", "t")],
    }
    client.answers["SELECT nothing"] = {"statement_type": None, "bytes_processed": None}
    adapter = bigquery_adapter(log, client)
    log.step("dry run", partial(adapter.dry_run, "SELECT * FROM big"), render_plan)
    lowered = partial(adapter.dry_run, "SELECT * FROM big", {"n": 1}, max_bytes=1024)
    log.step("dry run with a lower ceiling", lowered, render_plan)
    log.step(
        "dry run of an unknown statement", partial(adapter.dry_run, "SELECT nothing"), render_plan
    )
    return log.lines


@scenario
def bigquery_refusals() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["WITH x AS (SELECT 1) DELETE FROM t WHERE true"] = {"statement_type": "DELETE"}
    client.answers["CREATE TEMP FUNCTION f() AS (1)"] = {"statement_type": "CREATE_FUNCTION"}
    client.answers["SELECT big"] = {"bytes_processed": 10_485_761}
    client.answers["SELECT edge"] = {"bytes_processed": 10_485_760}
    adapter = bigquery_adapter(log, client)
    for sql in SANDBOX_STATEMENTS:
        log.step(f"query {sql!r}", partial(adapter.query, sql))
    for sql in (
        "WITH x AS (SELECT 1) DELETE FROM t WHERE true",
        "CREATE TEMP FUNCTION f() AS (1)",
        "SELECT big",
        "SELECT edge",
    ):
        log.step(f"query {sql!r}", partial(adapter.query, sql))
    log.step("max_rows 0", partial(adapter.query, "SELECT 1", max_rows=0))
    log.step("max_rows above", partial(adapter.query, "SELECT 1", max_rows=10_001))
    log.step("max_bytes 0", partial(adapter.query, "SELECT 1", max_bytes=0))
    log.step("max_bytes above", partial(adapter.query, "SELECT 1", max_bytes=10_485_761))
    log.step("max_bytes lowered", partial(adapter.query, "SELECT big", max_bytes=1024))
    log.step("arrow of DML", partial(adapter.arrow, "DELETE FROM t WHERE true"))
    return log.lines


@scenario
def bigquery_standard_mode() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["DELETE FROM t WHERE true"] = {"statement_type": "DELETE", "rows": ()}
    adapter = bigquery_adapter(log, client, mode="standard", allow_billing=True)
    log.step("read-only by default", partial(adapter.query, "DELETE FROM t WHERE true"))
    allowed = frozenset({"DELETE", "SELECT"})
    delete = partial(
        adapter.query, "DELETE FROM t WHERE true", operation="delete rows", allowed=allowed
    )
    log.step("DML the caller allows", delete, render_result)
    return log.lines


@scenario
def bigquery_results() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["SELECT x"] = {"columns": ("x",), "rows": tuple((i,) for i in range(5))}
    client.answers["SELECT 1 AS health_check"] = {"columns": ("health_check",)}
    client.answers["SELECT a, b"] = {"columns": ("a", "b"), "rows": ((1, 2), (3, 4))}
    client.answers["SELECT two"] = {"rows": ((1,), (2,))}
    client.answers["SELECT pair"] = {"rows": ((1, 2),)}
    adapter = bigquery_adapter(log, client)
    log.step("truncated", partial(adapter.query, "SELECT x", max_rows=3), render_result)
    log.step("exact", partial(adapter.query, "SELECT x", max_rows=5), render_result)
    log.step("scalar", partial(adapter.scalar, "SELECT 1 AS health_check"))
    log.step("scalar of two rows", partial(adapter.scalar, "SELECT two", operation="count rows"))
    log.step("scalar of two columns", partial(adapter.scalar, "SELECT pair"))
    log.step("health", adapter.health, render_health)
    log.step("arrow", partial(adapter.arrow, "SELECT a, b", operation="export"))
    log.step("job", partial(adapter.job, "job-2"), render_job)
    client.answers["SELECT 1 AS health_check"] = {"rows": ((2,),)}
    log.step("unhealthy", adapter.health)
    return log.lines


@scenario
def bigquery_failures() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.answers["SELECT boom"] = {
        "failures": {
            "result": (
                "Forbidden",
                {"code": 400, "errors": [{"reason": "bytesBilledLimitExceeded"}]},
            )
        }
    }
    client.answers["SELECT failed job"] = {"error_result": {"reason": "accessDenied", "x": SECRET}}
    client.answers["SELECT odd job"] = {"error_result": {"reason": 5}}
    adapter = bigquery_adapter(log, client)
    log.step("the job fails", partial(adapter.query, "SELECT boom"))
    log.step("the job reports an error", partial(adapter.query, "SELECT failed job"), render_result)
    log.step("an odd error result", partial(adapter.query, "SELECT odd job"), render_result)
    log.step("arrow fails", partial(adapter.arrow, "SELECT boom"))
    client.failures = {
        "query": ("BadRequest", {"code": 400, "errors": [{"reason": "invalidQuery"}]})
    }
    log.step("the dry run fails", partial(adapter.query, "SELECT 1"))
    client.failures = {"get_job": ("NotFound", {"code": 404})}
    log.step("the job lookup fails", partial(adapter.job, "job-9"))
    client.failures = {"list_jobs": ("Forbidden", {"code": 403})}
    log.step("the job listing fails", partial(adapter.billed_since, NOW))
    client.failures = {"get_dataset": ("NotFound", {"code": 404})}
    log.step("the dataset is missing", adapter.dataset)

    def refuse(settings: Any, adc: Any) -> Any:
        log.record("client_factory", settings.dataset_ref, adc)
        raise api_error("RefreshError")

    failing = bigquery.BigQueryAdapter(
        bigquery_settings(), client_factory=refuse, module=BigQueryModule(log)
    )
    log.step("connecting fails", partial(failing.query, "SELECT 1"))
    return log.lines


@scenario
def bigquery_metadata() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.tables["b_table"] = Table(
        "b_table",
        num_rows=3,
        num_bytes=120,
        schema=[
            field("id", "INTEGER", "REQUIRED"),
            field("v", "STRING", None),
            field("r", "RECORD", "REPEATED"),
            field("f", "float", "NULLABLE"),
            field("ok", "BOOLEAN", "nullable"),
            field("at", "TIMESTAMP", None),
        ],
        expires=datetime(2027, 2, 4, tzinfo=UTC),
        created=NOW,
        labels={"dpl": "data-platform-lab", "dpl-run": "r1"},
        description="Example table",
    )
    client.tables["a_table"] = Table("a_table", num_rows=0, num_bytes=0, table_type="VIEW")
    adapter = bigquery_adapter(log, client)
    log.step("dataset", adapter.dataset)
    client.expiration_ms = "86400000"
    log.step("dataset with a text expiry", adapter.dataset)
    client.expiration_ms = None
    log.step("dataset without expiry", adapter.dataset)
    client.location = "EU"
    log.step("dataset elsewhere", adapter.dataset)
    log.step("tables", adapter.tables)
    log.step("schema", partial(adapter.schema, "b_table"))
    log.step("schema of a bad name", partial(adapter.schema, "a.b; DROP"))
    log.step("table_info", partial(adapter.table_info, "b_table"))
    log.step("table_info of a view", partial(adapter.table_info, "a_table"))
    log.step("table_info of a missing table", partial(adapter.table_info, "missing"))
    client.failures = {"get_table": ("Forbidden", {"code": 403})}
    log.step("table_info refused", partial(adapter.table_info, "b_table"))
    log.step("table_ref", partial(adapter.table_ref, "c_1"))
    for name in ("events", "Events_2026", "x" * 70, "", "a-b", "a.b", "a b", "\u00fc"):
        log.step(f"table_name {name!r}", partial(bigquery.table_name, name))
    return log.lines


@scenario
def bigquery_tables() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    client.tables["t"] = Table(
        "t",
        schema=[field("id", "INTEGER", "REQUIRED"), field("name", "STRING", None)],
        rows=[(1, "a"), (2, "b"), (3, None)],
        labels={"dpl": "data-platform-lab", "keep": "yes"},
    )
    adapter = bigquery_adapter(log, client)
    schema = [
        ("id", "INT64", "REQUIRED"),
        ("name", "STRING", "NULLABLE"),
        ("n", "NUMERIC", "NULLABLE"),
    ]
    labels = {"dpl-run": "r1", "dpl-dataset": "example"}
    load = partial(adapter.load_parquet, "t_2026", b"PAR1 example PAR1", schema, labels=labels)
    log.step("load", load, render_job)
    override = partial(adapter.load_parquet, "t_2026", b"PAR1", schema[:1], labels={"dpl": "other"})
    log.step("load overriding dpl", override, render_job)
    log.step("load a bad name", partial(adapter.load_parquet, "t.2026", b"PAR1", schema, labels={}))
    client.failures = {"load": ("BadRequest", {"code": 400, "errors": [{"reason": "invalid"}]})}
    log.step("load refused", partial(adapter.load_parquet, "t_2026", b"PAR1", schema, labels={}))
    client.failures = {}
    log.step("rows", partial(adapter.read_rows, "t", ["name", "id"], max_rows=3))
    log.step("too many rows", partial(adapter.read_rows, "t", ["id"], max_rows=2))
    log.step("a missing column", partial(adapter.read_rows, "t", ["id", "missing"], max_rows=3))
    label = partial(adapter.label_table, "t", {"dpl-run": "r2", "keep": "no"}, "Published table")
    log.step("label", label)
    for case, refused in {
        "uppercase key": {"Key": "v"},
        "long value": {"k": "v" * 64},
        "dotted value": {"k": "1.0"},
        "key starting with a digit": {"1k": "v"},
    }.items():
        log.step(case, partial(adapter.label_table, "t", refused, "unused"))
    log.step("empty value", partial(adapter.label_table, "t", {"empty": ""}, ""))
    client.listed_jobs = [
        SimpleNamespace(total_bytes_billed=value) for value in (10_485_760, None, 0, 20_971_520, 5)
    ]
    since = datetime(2026, 12, 1, tzinfo=UTC)
    log.step("billed", partial(adapter.billed_since, since))
    log.step("billed up to a limit", partial(adapter.billed_since, since, limit=3))
    return log.lines


@scenario
def bigquery_lifecycle() -> list[str]:
    log = Log()
    client = BigQueryClient(log)
    adc = _adc("workload-identity")

    def factory(settings: Any, adc: Any) -> Any:
        log.record("client_factory", settings.dataset_ref, adc)
        return client

    adapter = bigquery.BigQueryAdapter(
        bigquery_settings(), adc=adc, client_factory=factory, module=BigQueryModule(log)
    )
    log.step("settings", lambda: adapter.settings.dataset_ref)
    log.step("enter", lambda: adapter.__enter__() is adapter)
    log.step("health", adapter.health, render_health)
    log.step("health again", adapter.health, render_health)
    log.step("exit", partial(adapter.__exit__, None, None, None))
    log.step("close again", adapter.close)
    log.step("health after close", adapter.health, render_health)
    adapter.close()
    bare = bigquery.BigQueryAdapter(
        bigquery_settings(), client_factory=lambda *_: SimpleNamespace(), module=BigQueryModule(log)
    )
    log.step("connect a client without close", lambda: bare.client)
    log.step("close a client without close", bare.close)
    failing_close = SimpleNamespace(close=partial(fail, {"close": ("TransportError", {})}, "close"))
    failing = bigquery.BigQueryAdapter(
        bigquery_settings(), client_factory=lambda *_: failing_close, module=BigQueryModule(log)
    )
    log.step("connect", lambda: failing.client is failing_close)
    log.step("close fails", failing.close)
    return log.lines


@scenario
def bigquery_client_library() -> list[str]:
    log = Log()
    module = BigQueryModule(log)
    settings = bigquery_settings()
    with patched(bigquery, log, module):
        log.step("client", partial(bigquery.default_client, settings, _adc()))
        log.step("client without ADC", partial(bigquery.default_client, settings, None))
        adapter = bigquery.BigQueryAdapter(settings)
        log.step("module", lambda: adapter.module is module)
        log.step("connect", lambda: adapter.client)
    with patched(bigquery, log, None):
        log.step("client without the library", partial(bigquery.default_client, settings, _adc()))
        adapter = bigquery.BigQueryAdapter(settings)
        log.step("query without the library", partial(adapter.query, "SELECT 1"))
    for value in (True, 1, 1.5, Decimal("1"), "s", datetime(2026, 1, 1, tzinfo=UTC), b"b", None):
        log.step(f"_parameter_type {value!r}", partial(bigquery._parameter_type, value))
    log.step("constants", lambda: (bigquery.MAX_ROWS, bigquery.JOB_TIMEOUT_SECONDS))
    return log.lines


# Cloud Storage: a recording stand-in for the client, its buckets and blobs.


class Blob:
    def __init__(self, client: StorageClient, name: str) -> None:
        client.log.record("blob", name)
        self.client = client
        self.name = name

    def upload_from_string(self, data: bytes, **kwargs: Any) -> None:
        self.client.log.record("upload_from_string", data, **kwargs)
        fail(self.client.failures, "write")
        self.client.objects[self.name] = data

    def download_as_bytes(self) -> Any:
        self.client.log.record("download_as_bytes")
        fail(self.client.failures, "read")
        if self.name not in self.client.objects:
            raise api_error("NotFound", f"No such object: {BUCKET}/{self.name}. {SECRET}", code=404)
        return self.client.objects[self.name]

    def exists(self) -> bool:
        self.client.log.record("exists")
        fail(self.client.failures, "stat")
        return self.name in self.client.objects


class StorageClient:
    def __init__(self, log: Log, objects: dict[str, Any] | None = None) -> None:
        self.log = log
        self.objects: dict[str, Any] = dict(objects or {})
        self.failures: dict[str, tuple[str, dict[str, Any]]] = {}

    def bucket(self, name: str) -> SimpleNamespace:
        self.log.record("bucket", name)
        return SimpleNamespace(blob=partial(Blob, self))

    def list_blobs(self, bucket: str, **kwargs: Any) -> list[SimpleNamespace]:
        self.log.record("list_blobs", bucket, **kwargs)
        fail(self.failures, "list")
        prefix = kwargs["prefix"]
        listed = [
            SimpleNamespace(name=name, size=len(data) if isinstance(data, bytes) else None)
            for name, data in sorted(self.objects.items(), reverse=True)
            if name.startswith(prefix)
        ]
        return [
            *listed,
            SimpleNamespace(name=f"{prefix}folder/", size=0),  # a folder placeholder
            SimpleNamespace(name=None, size=1),
            SimpleNamespace(name="outside/y.bin", size=3),  # as if the prefix were ignored
        ]


@scenario
def gcs_objects() -> list[str]:
    log = Log()
    client = StorageClient(log, {"elsewhere/x.bin": b"other", "raw/sub": b"exactly the prefix"})
    store = log.step(
        "open", partial(storage.GcsBlobStore, client, f" {BUCKET} ", key_prefix=" raw\\sub/ ")
    )
    log.step("names", lambda: (store.bucket, store.key_prefix, storage.CONTENT_TYPE))
    for key, payload in (
        ("b/two.json", b"22"),
        ("a/one.json", b"1"),
        ("a\\three.txt", b"333"),
        ("dados/a\u00e7\u00e3o.csv", b"x,y\n"),
        ("big.bin", bytes(range(100))),
    ):
        log.step(f"put {key!r}", partial(store.put_bytes, key, payload))
    log.step("get", partial(store.get_bytes, "a/one.json"))
    log.step("exists", partial(store.exists, "a/one.json"))
    log.step("missing", partial(store.exists, "a/missing.json"))
    for prefix in ("", "a", "a/", "  ", "dados"):
        log.step(f"list {prefix!r}", partial(store.list_objects, prefix))
    log.step("replace", partial(store.put_bytes, "a/one.json", b"replaced"))
    log.step("get the replacement", partial(store.get_bytes, "a/one.json"))
    log.step("objects", lambda: sorted(client.objects))
    flat = log.step("open without a prefix", partial(storage.GcsBlobStore, client, BUCKET))
    log.step("names without a prefix", lambda: (flat.bucket, flat.key_prefix))
    log.step("put without a prefix", partial(flat.put_bytes, "top.bin", b"t"))
    log.step("list without a prefix", flat.list_objects)
    return log.lines


@scenario
def gcs_keys_and_failures() -> list[str]:
    log = Log()
    client = StorageClient(log)
    store = storage.GcsBlobStore(client, BUCKET, key_prefix="raw")
    for key in ("../x", "a/../../x", "/abs", "", "  ", "a\\..\\..\\x", "C:/x", "a//b", "./a"):
        log.step(f"put {key!r}", partial(store.put_bytes, key, b"x"))
    log.step("put text", partial(store.put_bytes, "k", TEXT))
    log.step("list a number", partial(store.list_objects, NUMBER))
    log.step("get a missing object", partial(store.get_bytes, "missing.bin"))
    client.objects["raw/text.bin"] = "not bytes"
    log.step("an invalid body", partial(store.get_bytes, "text.bin"))
    for name, attributes in (
        ("Forbidden", {"code": 403}),
        ("TooManyRequests", {"code": 429, "errors": [{"reason": "rateLimitExceeded"}]}),
        ("Gone", {"code": 404}),
        ("TransportError", {}),
    ):
        for operation, call in (
            ("write", partial(store.put_bytes, "k", b"x")),
            ("read", partial(store.get_bytes, "k")),
            ("stat", partial(store.exists, "k")),
            ("list", partial(store.list_objects, "p")),
        ):
            client.failures = {operation: (name, attributes)}
            log.step(f"{operation} {name}", call)
    client.failures = {}
    buckets: list[Any] = ["", "  ", NUMBER, None]
    for bucket in buckets:
        log.step(f"bucket {bucket!r}", partial(storage.GcsBlobStore, client, bucket))
    log.step("a bad prefix", partial(storage.GcsBlobStore, client, BUCKET, key_prefix="../up"))
    return log.lines


@scenario
def gcs_activation() -> list[str]:
    log = Log()

    def factory(project: Any, adc: Any) -> Any:
        log.record("client_factory", project.project_id, adc)
        return StorageClient(log)

    for bucket in (None, ""):
        inactive = gcp.InactiveServices(bucket, None, None, None)
        refused = partial(storage.open_store, _project(), inactive, _adc(), client_factory=factory)
        log.step(f"inactive {bucket!r}", refused)
    active = gcp.InactiveServices(BUCKET, "US", None, None)
    store = log.step(
        "active",
        partial(
            storage.open_store, _project(), active, _adc(), key_prefix="raw", client_factory=factory
        ),
    )
    log.step("the store", lambda: (store.bucket, store.key_prefix))
    with patched(storage, log, SimpleNamespace(Client=constructor(log, "Client"))):
        log.step("default client", partial(storage.default_client, _project(), _adc()))
        log.step("open by default", partial(storage.open_store, _project(), active, _adc()))
    with patched(storage, log, None):
        log.step("without the library", partial(storage.default_client, _project(), _adc()))
        log.step(
            "open without the library", partial(storage.open_store, _project(), active, _adc())
        )
    return log.lines


# Pub/Sub: recording stand-ins for the publisher and subscriber clients.


class Publisher:
    def __init__(self, log: Log) -> None:
        self.log = log
        self.failures: dict[str, tuple[str, dict[str, Any]]] = {}

    def publish(self, topic: str, data: bytes, **attributes: str) -> SimpleNamespace:
        self.log.record("publish", topic, data, **attributes)
        fail(self.failures, "publish")

        def result(**kwargs: Any) -> str:
            self.log.record("result", **kwargs)
            fail(self.failures, "result")
            return "4242"

        return SimpleNamespace(result=result)

    def stop(self) -> None:
        self.log.record("stop")
        fail(self.failures, "stop")


class Subscriber:
    def __init__(self, log: Log) -> None:
        self.log = log
        self.queues: dict[str, list[SimpleNamespace]] = {}
        self.delivered = 0
        self.failures: dict[str, tuple[str, dict[str, Any]]] = {}

    def deliver(self, subscription: str, message_id: str, data: Any, attributes: Any) -> None:
        self.delivered += 1
        message = SimpleNamespace(message_id=message_id, data=data, attributes=attributes)
        item = SimpleNamespace(ack_id=f"ack-{message_id}-{self.delivered}", message=message)
        self.queues.setdefault(subscription, []).append(item)

    def pull(self, **kwargs: Any) -> SimpleNamespace:
        self.log.record("pull", **kwargs)
        fail(self.failures, "pull")
        queue = self.queues.get(kwargs["request"]["subscription"], [])
        return SimpleNamespace(received_messages=[queue.pop(0)] if queue else [])

    def acknowledge(self, **kwargs: Any) -> None:
        self.log.record("acknowledge", **kwargs)
        fail(self.failures, "acknowledge")

    def close(self) -> None:
        self.log.record("close")
        fail(self.failures, "close")


def _key(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii")


@scenario
def pubsub_publish() -> list[str]:
    log = Log()
    broker = pubsub.PubSubEventBroker(PROJECT_ID, Publisher(log), Subscriber(log))
    for topic, value, key in (
        ("events", b"payload", b"key"),
        ("events", b"payload", b"\xff\x00key"),
        ("events", b"payload", b""),
        ("events", b"no key", None),
        ("dpl-events", b"", b"\xfb\xff"),
        ("a.b~c+d%e-f_g", b'{"event_id":"e-1","value":1.5}', b"e-1"),
        ("Events", b"x" * 100, None),
    ):
        log.step(f"publish {topic!r} key={key!r}", partial(broker.publish, topic, value, key))
    slow = pubsub.PubSubEventBroker(PROJECT_ID, Publisher(log), Subscriber(log), timeout_seconds=5)
    log.step("with a timeout", partial(slow.publish, "events", b"x"))
    log.step("the limit", partial(broker.publish, "events", bytes(pubsub.MAX_MESSAGE_BYTES)))
    log.step("above the limit", partial(broker.publish, "events", bytes(10_000_001)))
    for topic in (
        "goog-events",
        "GOOGLE",
        "1events",
        "ab",
        "has space",
        "x" * 256,
        "\u00fcber",
        NUMBER,
    ):
        log.step(f"publish to {topic!r:.40}", partial(broker.publish, topic, b"x"))
    log.step("text value", partial(broker.publish, "events", TEXT))
    log.step("text key", partial(broker.publish, "events", b"x", TEXT))
    log.step("bytearray value", partial(broker.publish, "events", BYTEARRAY))
    log.step("constants", lambda: (pubsub.KEY_ATTRIBUTE, pubsub.MAX_MESSAGE_BYTES))
    return log.lines


@scenario
def pubsub_consume() -> list[str]:
    log = Log()
    subscriber = Subscriber(log)
    broker = pubsub.PubSubEventBroker(PROJECT_ID, Publisher(log), subscriber)
    path = f"projects/{PROJECT_ID}/subscriptions/events.ingest"
    log.step("nothing", partial(broker.consume_one, "events", "ingest"))
    subscriber.deliver(path, "4242", b"payload", {pubsub.KEY_ATTRIBUTE: _key(b"\xff\x00key")})
    subscriber.deliver(path, "4243", bytearray(b"no key"), None)
    subscriber.deliver(path, "4244", b"other attributes", {"origin": "example"})
    subscriber.deliver(path, "4245", b"", {pubsub.KEY_ATTRIBUTE: ""})
    received = [
        log.step(f"message {number}", partial(broker.consume_one, "events", "ingest", 2.5))
        for number in range(4)
    ]
    log.step("acknowledge", partial(broker.acknowledge, received[0]))
    log.step("acknowledge again", partial(broker.acknowledge, received[0]))
    unknown = dataclasses.replace(received[1], offset=7)
    log.step("acknowledge an unknown message", partial(broker.acknowledge, unknown))
    other = dataclasses.replace(received[1], topic="other")
    log.step("acknowledge on another topic", partial(broker.acknowledge, other))
    for number in (1, 2, 3):
        log.step(f"acknowledge message {number}", partial(broker.acknowledge, received[number]))
    subscriber.deliver(path, "abc", b"x", None)
    log.step("a non-numeric ID", partial(broker.consume_one, "events", "ingest"))
    for encoded in ("abc", "\u00fc"):
        subscriber.deliver(path, "4246", b"x", {pubsub.KEY_ATTRIBUTE: encoded})
        log.step(f"a malformed key {encoded!r}", partial(broker.consume_one, "events", "ingest"))
    subscriber.deliver(path, "4247", b"first", None)
    subscriber.deliver(path, "4247", b"again", None)
    first = log.step("delivered", partial(broker.consume_one, "events", "ingest"))
    log.step("redelivered", partial(broker.consume_one, "events", "ingest"))
    log.step("acknowledge the redelivery", partial(broker.acknowledge, first))
    audit = f"projects/{PROJECT_ID}/subscriptions/events.audit"
    subscriber.deliver(audit, "1", b"audited", None)
    log.step("another group", partial(broker.consume_one, "events", "audit"))
    for topic, group in (("events", "bad group"), ("events", ""), ("goog", "g"), ("ev", "g")):
        log.step(f"consume {topic!r} {group!r}", partial(broker.consume_one, topic, group))
    return log.lines


@scenario
def pubsub_failures_and_close() -> list[str]:
    log = Log()
    publisher, subscriber = Publisher(log), Subscriber(log)
    broker = pubsub.PubSubEventBroker(PROJECT_ID, publisher, subscriber)
    publisher.failures = {"publish": ("PermissionDenied", {"code": 403})}
    log.step("publish refused", partial(broker.publish, "events", b"x"))
    publisher.failures = {"result": ("DeadlineExceeded", {"code": 504})}
    log.step("publish timed out", partial(broker.publish, "events", b"x"))
    publisher.failures = {}
    subscriber.failures = {"pull": ("NotFound", {"code": 404})}
    log.step("pull from a missing subscription", partial(broker.consume_one, "events", "ingest"))
    subscriber.failures = {}
    path = f"projects/{PROJECT_ID}/subscriptions/events.ingest"
    subscriber.deliver(path, "1", b"x", None)
    message = log.step("pull", partial(broker.consume_one, "events", "ingest"))
    subscriber.failures = {"acknowledge": ("FailedPrecondition", {"code": 400})}
    log.step("acknowledge fails", partial(broker.acknowledge, message))
    subscriber.failures = {}
    log.step("acknowledge after the failure", partial(broker.acknowledge, message))
    log.step("close", broker.close)
    log.step("close again", broker.close)
    log.step("publish after close", partial(broker.publish, "events", b"x"))
    log.step("consume after close", partial(broker.consume_one, "events", "ingest"))
    log.step("acknowledge after close", partial(broker.acknowledge, message))
    publisher = Publisher(log)
    publisher.failures = {"stop": ("ServiceUnavailable", {"code": 503})}
    stopping = pubsub.PubSubEventBroker(PROJECT_ID, publisher, Subscriber(log))
    log.step("stop fails", stopping.close)
    log.step("close after the failure", stopping.close)
    log.step("publish after the failure", partial(stopping.publish, "events", b"x"))
    return log.lines


@scenario
def pubsub_activation() -> list[str]:
    log = Log()

    def factory(adc: Any) -> tuple[Publisher, Subscriber]:
        log.record("clients_factory", adc)
        return Publisher(log), Subscriber(log)

    for topic in (None, ""):
        inactive = gcp.InactiveServices(None, None, None, topic)
        refused = partial(pubsub.open_broker, _project(), inactive, _adc(), clients_factory=factory)
        log.step(f"inactive {topic!r}", refused)
    active = gcp.InactiveServices(None, None, None, "events")
    opened = partial(pubsub.open_broker, _project(), active, _adc(), clients_factory=factory)
    broker = log.step("active", opened)
    log.step("publish", partial(broker.publish, "events", b"x", b"k"))
    library = SimpleNamespace(
        PublisherClient=constructor(log, "PublisherClient"),
        SubscriberClient=constructor(log, "SubscriberClient"),
    )
    with patched(pubsub, log, library):
        log.step("default clients", partial(pubsub.default_clients, _adc()))
        log.step("open by default", partial(pubsub.open_broker, _project(), active, _adc()))
    with patched(pubsub, log, None):
        log.step("without the library", partial(pubsub.default_clients, _adc()))
        log.step(
            "open without the library", partial(pubsub.open_broker, _project(), active, _adc())
        )
    return log.lines


def google_reports() -> dict[str, list[str]]:
    """Every scenario's log."""
    return {name: run() for name, run in SCENARIOS.items()}


def bigquery_api_configurations(sdk: Any) -> list[Any]:
    """The job configurations the adapter builds with the real library, as its API receives them."""
    log = Log()
    client = BigQueryClient(log)
    adapter = bigquery_adapter(log, client, module=sdk)
    adapter.query(
        "SELECT @n, @s, @flag", {"n": 7, "s": "x", "flag": True}, operation="explore data"
    )
    adapter.query("SELECT ?", [2, "a"], max_bytes=1024)
    schema = [("id", "INT64", "REQUIRED"), ("name", "STRING", "NULLABLE")]
    adapter.load_parquet("t_2026", b"PAR1", schema, labels={"dpl-run": "r1"})
    return [config.to_api_repr() for config in client.configs]


# End of the scenario code. Frozen from the lab at SOURCE_COMMIT: ------------------------------

GOOGLE_FROZEN: dict[str, list[str]] = {
    "errors_sanitise": [
        (
            'access denied: returned {"error": "run query failed: permission denied (HTTP 403, '
            'reason accessDenied).", "operation": "run query", "category": "permission '
            'denied", "http_status": 403, "reason": "accessDenied", "requires_billing": false}'
        ),
        (
            'billing not enabled: returned {"error": "run query failed: the operation requires '
            'billing, which is disabled (blocked by policy) (HTTP 403, reason accessDenied).", '
            '"operation": "run query", "category": "the operation requires billing, which is '
            'disabled (blocked by policy)", "http_status": 403, "reason": "accessDenied", '
            '"requires_billing": true}'
        ),
        (
            'billing account: returned {"error": "run query failed: the operation requires '
            'billing, which is disabled (blocked by policy) (HTTP 403).", "operation": "run '
            'query", "category": "the operation requires billing, which is disabled (blocked '
            'by policy)", "http_status": 403, "reason": null, "requires_billing": true}'
        ),
        (
            'requires billing: returned {"error": "run query failed: the operation requires '
            "billing, which is disabled (blocked by policy) (HTTP 403, reason "
            'BILLING_DISABLED).", "operation": "run query", "category": "the operation '
            'requires billing, which is disabled (blocked by policy)", "http_status": 403, '
            '"reason": "BILLING_DISABLED", "requires_billing": true}'
        ),
        (
            'dml in the sandbox: returned {"error": "run query failed: the operation is not '
            'available in the BigQuery sandbox (HTTP 400).", "operation": "run query", '
            '"category": "the operation is not available in the BigQuery sandbox", '
            '"http_status": 400, "reason": null, "requires_billing": true}'
        ),
        (
            'streaming in the sandbox: returned {"error": "run query failed: the operation is '
            'not available in the BigQuery sandbox (HTTP 400, reason invalid).", "operation": '
            '"run query", "category": "the operation is not available in the BigQuery '
            'sandbox", "http_status": 400, "reason": "invalid", "requires_billing": true}'
        ),
        (
            'sandbox: returned {"error": "run query failed: the operation is not available in '
            'the BigQuery sandbox (blocked) (HTTP 400, reason invalidQuery).", "operation": '
            '"run query", "category": "the operation is not available in the BigQuery sandbox '
            '(blocked)", "http_status": 400, "reason": "invalidQuery", "requires_billing": '
            "true}"
        ),
        (
            'bytes billed limit: returned {"error": "run query failed: the query would exceed '
            'the maximum bytes billed (HTTP 400, reason bytesBilledLimitExceeded).", '
            '"operation": "run query", "category": "the query would exceed the maximum bytes '
            'billed", "http_status": 400, "reason": "bytesBilledLimitExceeded", '
            '"requires_billing": false}'
        ),
        (
            'bytes billed phrase: returned {"error": "run query failed: the query would exceed '
            'the maximum bytes billed (HTTP 400).", "operation": "run query", "category": "the '
            'query would exceed the maximum bytes billed", "http_status": 400, "reason": null, '
            '"requires_billing": false}'
        ),
        (
            'quota exceeded: returned {"error": "run query failed: a quota was exceeded (HTTP '
            '429).", "operation": "run query", "category": "a quota was exceeded", '
            '"http_status": 429, "reason": null, "requires_billing": false}'
        ),
        (
            'rate limit: returned {"error": "run query failed: a rate limit was exceeded (HTTP '
            '429, reason rateLimitExceeded).", "operation": "run query", "category": "a rate '
            'limit was exceeded", "http_status": 429, "reason": "rateLimitExceeded", '
            '"requires_billing": false}'
        ),
        (
            'firestore free quota: returned {"error": "run query failed: the Firestore free '
            'daily quota is exhausted (HTTP 429).", "operation": "run query", "category": "the '
            'Firestore free daily quota is exhausted", "http_status": 429, "reason": null, '
            '"requires_billing": false}'
        ),
        (
            'service disabled: returned {"error": "run query failed: the API is not enabled in '
            'the project (HTTP 403, reason SERVICE_DISABLED).", "operation": "run query", '
            '"category": "the API is not enabled in the project", "http_status": 403, '
            '"reason": "SERVICE_DISABLED", "requires_billing": false}'
        ),
        (
            'disabled phrase: returned {"error": "run query failed: the API is not enabled in '
            'the project (HTTP 403).", "operation": "run query", "category": "the API is not '
            'enabled in the project", "http_status": 403, "reason": null, "requires_billing": '
            "false}"
        ),
        (
            'unknown reason: returned {"error": "run query failed: permission denied (HTTP '
            '403).", "operation": "run query", "category": "permission denied", "http_status": '
            '403, "reason": null, "requires_billing": false}'
        ),
        (
            'scope: returned {"error": "run query failed: the credential lacks the required '
            'OAuth scope (HTTP 403, reason ACCESS_TOKEN_SCOPE_INSUFFICIENT).", "operation": '
            '"run query", "category": "the credential lacks the required OAuth scope", '
            '"http_status": 403, "reason": "ACCESS_TOKEN_SCOPE_INSUFFICIENT", '
            '"requires_billing": false}'
        ),
        (
            'not found: returned {"error": "run query failed: not found (HTTP 404).", '
            '"operation": "run query", "category": "not found", "http_status": 404, "reason": '
            'null, "requires_billing": false}'
        ),
        (
            'already exists: returned {"error": "run query failed: already exists (HTTP 409, '
            'reason duplicate).", "operation": "run query", "category": "already exists", '
            '"http_status": 409, "reason": "duplicate", "requires_billing": false}'
        ),
        (
            'precondition: returned {"error": "run query failed: a precondition failed (HTTP '
            '412).", "operation": "run query", "category": "a precondition failed", '
            '"http_status": 412, "reason": null, "requires_billing": false}'
        ),
        (
            'unavailable: returned {"error": "run query failed: the service is unavailable '
            '(HTTP 503).", "operation": "run query", "category": "the service is unavailable", '
            '"http_status": 503, "reason": null, "requires_billing": false}'
        ),
        (
            'unlisted status: returned {"error": "run query failed: Google rejected the '
            'request (HTTP 418).", "operation": "run query", "category": "Google rejected the '
            'request", "http_status": 418, "reason": null, "requires_billing": false}'
        ),
        (
            'boolean code: returned {"error": "run query failed: unexpected Strange.", '
            '"operation": "run query", "category": "unexpected Strange", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'code out of range: returned {"error": "run query failed: unexpected Strange.", '
            '"operation": "run query", "category": "unexpected Strange", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'code as text: returned {"error": "run query failed: unexpected Strange.", '
            '"operation": "run query", "category": "unexpected Strange", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'errors as text: returned {"error": "run query failed: unexpected Strange.", '
            '"operation": "run query", "category": "unexpected Strange", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'default credentials: returned {"error": "run query failed: Application Default '
            'Credentials were not found (run: gcloud auth application-default login).", '
            '"operation": "run query", "category": "Application Default Credentials were not '
            'found (run: gcloud auth application-default login)", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'refresh: returned {"error": "run query failed: the credentials could not be '
            'refreshed (sign in again).", "operation": "run query", "category": "the '
            'credentials could not be refreshed (sign in again)", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'transport: returned {"error": "run query failed: the network request to Google '
            'failed.", "operation": "run query", "category": "the network request to Google '
            'failed", "http_status": null, "reason": null, "requires_billing": false}'
        ),
        (
            'reauthentication: returned {"error": "run query failed: the credentials need '
            're-authentication (sign in again).", "operation": "run query", "category": "the '
            'credentials need re-authentication (sign in again)", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        (
            'timeout: returned {"error": "run query failed: the request timed out.", '
            '"operation": "run query", "category": "the request timed out", "http_status": '
            'null, "reason": null, "requires_billing": false}'
        ),
        (
            'deadline: returned {"error": "run query failed: the request timed out (HTTP '
            '504).", "operation": "run query", "category": "the request timed out", '
            '"http_status": 504, "reason": null, "requires_billing": false}'
        ),
        (
            'retries: returned {"error": "run query failed: the request kept failing and its '
            'retries were exhausted.", "operation": "run query", "category": "the request kept '
            'failing and its retries were exhausted", "http_status": null, "reason": null, '
            '"requires_billing": false}'
        ),
        (
            'unexpected: returned {"error": "run query failed: unexpected Unexplained.", '
            '"operation": "run query", "category": "unexpected Unexplained", "http_status": '
            'null, "reason": null, "requires_billing": false}'
        ),
        (
            'ValueError: returned {"error": "run query failed: unexpected ValueError.", '
            '"operation": "run query", "category": "unexpected ValueError", "http_status": '
            'null, "reason": null, "requires_billing": false}'
        ),
        (
            'TimeoutError: returned {"error": "run query failed: the request timed out.", '
            '"operation": "run query", "category": "the request timed out", "http_status": '
            'null, "reason": null, "requires_billing": false}'
        ),
        (
            'ConnectionError: returned {"error": "run query failed: the network request to '
            'Google failed.", "operation": "run query", "category": "the network request to '
            'Google failed", "http_status": null, "reason": null, "requires_billing": false}'
        ),
        (
            'KeyError: returned {"error": "run query failed: unexpected KeyError.", '
            '"operation": "run query", "category": "unexpected KeyError", "http_status": null, '
            '"reason": null, "requires_billing": false}'
        ),
        "a GcpError: returned True",
    ],
    "errors_from_http": [
        (
            'service disabled: returned {"error": "read state failed: the API is not enabled '
            'in the project (HTTP 403, reason SERVICE_DISABLED).", "operation": "read state", '
            '"category": "the API is not enabled in the project", "http_status": 403, '
            '"reason": "SERVICE_DISABLED", "requires_billing": false}'
        ),
        (
            'monitoring without billing: returned {"error": "read state failed: the operation '
            'requires billing, which is disabled (blocked by policy) (HTTP 403).", '
            '"operation": "read state", "category": "the operation requires billing, which is '
            'disabled (blocked by policy)", "http_status": 403, "reason": null, '
            '"requires_billing": true}'
        ),
        (
            'billing account: returned {"error": "read state failed: the operation requires '
            'billing, which is disabled (blocked by policy) (HTTP 403, reason accessDenied).", '
            '"operation": "read state", "category": "the operation requires billing, which is '
            'disabled (blocked by policy)", "http_status": 403, "reason": "accessDenied", '
            '"requires_billing": true}'
        ),
        (
            'resource exhausted: returned {"error": "read state failed: a quota was exceeded '
            '(HTTP 429, reason RESOURCE_EXHAUSTED).", "operation": "read state", "category": '
            '"a quota was exceeded", "http_status": 429, "reason": "RESOURCE_EXHAUSTED", '
            '"requires_billing": false}'
        ),
        (
            'invalid refined: returned {"error": "read state failed: the API is not enabled in '
            'the project (HTTP 400, reason invalid).", "operation": "read state", "category": '
            '"the API is not enabled in the project", "http_status": 400, "reason": "invalid", '
            '"requires_billing": false}'
        ),
        (
            'invalid query kept: returned {"error": "read state failed: the query was rejected '
            'as invalid (HTTP 400, reason invalidQuery).", "operation": "read state", '
            '"category": "the query was rejected as invalid", "http_status": 400, "reason": '
            '"invalidQuery", "requires_billing": false}'
        ),
        (
            'user project denied: returned {"error": "read state failed: the quota project '
            'cannot be used by this principal (HTTP 403, reason USER_PROJECT_DENIED).", '
            '"operation": "read state", "category": "the quota project cannot be used by this '
            'principal", "http_status": 403, "reason": "USER_PROJECT_DENIED", '
            '"requires_billing": false}'
        ),
        (
            'details not a list: returned {"error": "read state failed: not found (HTTP 401, '
            'reason notFound).", "operation": "read state", "category": "not found", '
            '"http_status": 401, "reason": "notFound", "requires_billing": false}'
        ),
        (
            'no body: returned {"error": "read state failed: not found (HTTP 404).", '
            '"operation": "read state", "category": "not found", "http_status": 404, "reason": '
            'null, "requires_billing": false}'
        ),
        (
            'error as text: returned {"error": "read state failed: not found (HTTP 404).", '
            '"operation": "read state", "category": "not found", "http_status": 404, "reason": '
            'null, "requires_billing": false}'
        ),
        (
            'empty body: returned {"error": "read state failed: a transient backend error '
            '(HTTP 500).", "operation": "read state", "category": "a transient backend error", '
            '"http_status": 500, "reason": null, "requires_billing": false}'
        ),
        (
            'unlisted status: returned {"error": "read state failed: Google rejected the '
            'request (HTTP 418).", "operation": "read state", "category": "Google rejected the '
            'request", "http_status": 418, "reason": null, "requires_billing": false}'
        ),
        (
            'body not a mapping: returned {"error": "read state failed: the service is '
            'unavailable (HTTP 503).", "operation": "read state", "category": "the service is '
            'unavailable", "http_status": 503, "reason": null, "requires_billing": false}'
        ),
    ],
    "errors_guard_and_text": [
        (
            "api error: raised GcpError: guarded operation failed: permission denied (HTTP "
            '403, reason accessDenied). {"error": "guarded operation failed: permission denied '
            '(HTTP 403, reason accessDenied).", "operation": "guarded operation", "category": '
            '"permission denied", "http_status": 403, "reason": "accessDenied"} [cause=None, '
            "context=Forbidden, suppressed=True]"
        ),
        (
            "GcpError: raised GcpError: inner failed: kept as raised (HTTP 409, reason "
            'duplicate). {"error": "inner failed: kept as raised (HTTP 409, reason '
            'duplicate).", "operation": "inner", "category": "kept as raised", "http_status": '
            '409, "reason": "duplicate"} [cause=None, context=None, suppressed=False]'
        ),
        (
            "policy error: raised GcpError: guarded operation failed: unexpected "
            'GcpPolicyError. {"error": "guarded operation failed: unexpected GcpPolicyError.", '
            '"operation": "guarded operation", "category": "unexpected GcpPolicyError", '
            '"http_status": null, "reason": null} [cause=None, context=GcpPolicyError, '
            "suppressed=True]"
        ),
        (
            "ValueError: raised GcpError: guarded operation failed: unexpected ValueError. "
            '{"error": "guarded operation failed: unexpected ValueError.", "operation": '
            '"guarded operation", "category": "unexpected ValueError", "http_status": null, '
            '"reason": null} [cause=None, context=ValueError, suppressed=True]'
        ),
        "nothing: returned 'nothing raised'",
        "GcpError None None: returned 'read table failed: not found.'",
        "GcpError 403 None: returned 'read table failed: not found (HTTP 403).'",
        "GcpError None notFound: returned 'read table failed: not found (reason notFound).'",
        (
            "GcpError 404 notFound: returned 'read table failed: not found (HTTP 404, reason "
            "notFound).'"
        ),
        "policy error type: returned 'RuntimeError'",
    ],
    "auth_classify": [
        "google.oauth2.credentials.Credentials: returned user",
        "google.auth.identity_pool.Credentials: returned workload-identity",
        "google.auth.aws.Credentials: returned workload-identity",
        "google.auth.pluggable.Credentials: returned workload-identity",
        "google.auth.external_account.Credentials: returned workload-identity",
        "google.auth.impersonated_credentials.Credentials: returned impersonated",
        "google.auth.compute_engine.credentials.Credentials: returned metadata-server",
        "google.oauth2.service_account.Credentials: returned service-account-key",
        "google.oauth2.credentials.UserAccessTokenCredentials: returned unknown",
        "google.auth.compute_engine.Credentials: returned unknown",
        "somebody.else.Credentials: returned unknown",
        "scopes: returned ('https://www.googleapis.com/auth/cloud-platform',)",
    ],
    "auth_load_credentials": [
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            'user: returned <google.oauth2.credentials.Credentials> {"credential_kind": '
            '"user", "principal": null, "quota_project": "example-project-1"}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "user without a quota project: returned <google.oauth2.credentials.Credentials> "
            '{"credential_kind": "user", "principal": null, "quota_project": null}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "user with an odd quota project: returned <google.oauth2.credentials.Credentials> "
            '{"credential_kind": "user", "principal": null, "quota_project": null}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "impersonated: returned <google.auth.impersonated_credentials.Credentials> "
            '{"credential_kind": "impersonated", "principal": '
            '"example-ci@example-project-1.iam.gserviceaccount.com", "quota_project": '
            '"example-project-1"}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "metadata server: returned <google.auth.compute_engine.credentials.Credentials> "
            '{"credential_kind": "metadata-server", "principal": null, "quota_project": null}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        "with_quota_project(None)",
        (
            "federated in adc mode: returned <google.auth.identity_pool.Credentials> "
            '{"credential_kind": "workload-identity", "principal": '
            '"example-ci@example-project-1.iam.gserviceaccount.com", "quota_project": null}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        "with_quota_project(None)",
        (
            "federated: returned <google.auth.external_account.Credentials> "
            '{"credential_kind": "workload-identity", "principal": '
            '"example-ci@example-project-1.iam.gserviceaccount.com", "quota_project": null}'
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        "with_quota_project(None)",
        (
            "federated, quota project refused: raised GcpError: load credentials failed: the "
            'credentials could not be refreshed (sign in again). {"error": "load credentials '
            'failed: the credentials could not be refreshed (sign in again).", "operation": '
            '"load credentials", "category": "the credentials could not be refreshed (sign in '
            'again)", "http_status": null, "reason": null} [cause=None, context=RefreshError, '
            "suppressed=True]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "user in federation mode: raised CredentialPolicyError: "
            "GCP_AUTH_MODE=workload-identity requires a federated credential, not user. "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "metadata server in federation mode: raised CredentialPolicyError: "
            "GCP_AUTH_MODE=workload-identity requires a federated credential, not "
            "metadata-server. [cause=None, context=None, suppressed=False]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "key file: raised CredentialPolicyError: ADC resolved to a service account key "
            "file; long-lived keys are not used. Unset GOOGLE_APPLICATION_CREDENTIALS and use "
            "gcloud application-default login or Workload Identity Federation. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "key file in federation mode: raised CredentialPolicyError: ADC resolved to a "
            "service account key file; long-lived keys are not used. Unset "
            "GOOGLE_APPLICATION_CREDENTIALS and use gcloud application-default login or "
            "Workload Identity Federation. [cause=None, context=None, suppressed=False]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "unknown: raised CredentialPolicyError: ADC resolved to an unrecognised credential "
            "type. [cause=None, context=None, suppressed=False]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "DefaultCredentialsError: raised GcpError: load credentials failed: Application "
            "Default Credentials were not found (run: gcloud auth application-default login). "
            '{"error": "load credentials failed: Application Default Credentials were not '
            'found (run: gcloud auth application-default login).", "operation": "load '
            'credentials", "category": "Application Default Credentials were not found (run: '
            'gcloud auth application-default login)", "http_status": null, "reason": null} '
            "[cause=None, context=DefaultCredentialsError, suppressed=True]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "RefreshError: raised GcpError: load credentials failed: the credentials could not "
            'be refreshed (sign in again). {"error": "load credentials failed: the credentials '
            'could not be refreshed (sign in again).", "operation": "load credentials", '
            '"category": "the credentials could not be refreshed (sign in again)", '
            '"http_status": null, "reason": null} [cause=None, context=RefreshError, '
            "suppressed=True]"
        ),
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "TransportError: raised GcpError: load credentials failed: the network request to "
            'Google failed. {"error": "load credentials failed: the network request to Google '
            'failed.", "operation": "load credentials", "category": "the network request to '
            'Google failed", "http_status": null, "reason": null} [cause=None, '
            "context=TransportError, suppressed=True]"
        ),
        "import_module('google.auth')",
        (
            "default(scopes=['https://www.googleapis.com/auth/cloud-platform'], "
            "quota_project_id='example-project-1')"
        ),
        (
            "the default loader: returned <google.oauth2.credentials.Credentials> "
            '{"credential_kind": "user", "principal": null, "quota_project": null}'
        ),
        "import_module('google.auth')",
        (
            "without google-auth: raised GcpError: load credentials failed: google-auth is not "
            'installed (poetry install --extras gcp). {"error": "load credentials failed: '
            'google-auth is not installed (poetry install --extras gcp).", "operation": "load '
            'credentials", "category": "google-auth is not installed (poetry install --extras '
            'gcp)", "http_status": null, "reason": null} [cause=None, '
            "context=ModuleNotFoundError, suppressed=True]"
        ),
    ],
    "auth_verify": [
        "refresh(Request())",
        (
            'naive expiry (UTC): returned {"status": "authenticated", "credential_kind": '
            '"user", "principal": null, "quota_project": "example-project-1", '
            '"token_valid_seconds": 3600}'
        ),
        "refresh(Request())",
        (
            'aware expiry: returned {"status": "authenticated", "credential_kind": "user", '
            '"principal": null, "quota_project": "example-project-1", "token_valid_seconds": '
            "1800}"
        ),
        "refresh(Request())",
        (
            'no expiry: returned {"status": "authenticated", "credential_kind": "user", '
            '"principal": null, "quota_project": "example-project-1", "token_valid_seconds": '
            "null}"
        ),
        "refresh(Request())",
        (
            'expired: returned {"status": "authenticated", "credential_kind": "user", '
            '"principal": null, "quota_project": "example-project-1", "token_valid_seconds": '
            "-30}"
        ),
        "refresh(Request())",
        (
            "no token: raised GcpError: refresh credentials failed: no access token was "
            'issued. {"error": "refresh credentials failed: no access token was issued.", '
            '"operation": "refresh credentials", "category": "no access token was issued", '
            '"http_status": null, "reason": null} [cause=None, context=None, suppressed=False]'
        ),
        "refresh(Request())",
        (
            "refresh fails: raised GcpError: refresh credentials failed: the credentials could "
            'not be refreshed (sign in again). {"error": "refresh credentials failed: the '
            'credentials could not be refreshed (sign in again).", "operation": "refresh '
            'credentials", "category": "the credentials could not be refreshed (sign in '
            'again)", "http_status": null, "reason": null} [cause=None, context=RefreshError, '
            "suppressed=True]"
        ),
        "import_module('google.auth.transport.requests')",
        "Request()",
        "refresh(<Request>)",
        (
            'default request: returned {"status": "authenticated", "credential_kind": '
            '"workload-identity", "principal": '
            '"example-ci@example-project-1.iam.gserviceaccount.com", "quota_project": null, '
            '"token_valid_seconds": null}'
        ),
        "import_module('google.auth.transport.requests')",
        (
            "without google-auth: raised GcpError: refresh credentials failed: google-auth is "
            'not installed (poetry install --extras gcp). {"error": "refresh credentials '
            'failed: google-auth is not installed (poetry install --extras gcp).", '
            '"operation": "refresh credentials", "category": "google-auth is not installed '
            '(poetry install --extras gcp)", "http_status": null, "reason": null} [cause=None, '
            "context=ModuleNotFoundError, suppressed=True]"
        ),
        "import_module('google.auth.transport.requests')",
        (
            "default_request without google-auth: raised GcpError: refresh credentials failed: "
            'google-auth is not installed (poetry install --extras gcp). {"error": "refresh '
            'credentials failed: google-auth is not installed (poetry install --extras gcp).", '
            '"operation": "refresh credentials", "category": "google-auth is not installed '
            '(poetry install --extras gcp)", "http_status": null, "reason": null} [cause=None, '
            "context=ModuleNotFoundError, suppressed=True]"
        ),
    ],
    "auth_session_transport": [
        "import_module('google.auth.transport.requests')",
        "AuthorizedSession(<adc credentials>)",
        "session: returned <function>",
        (
            "request('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "json=None, timeout=30.0)"
        ),
        "GET: returned (200, {'billingEnabled': False, 'projectId': 'example-project-1'})",
        (
            "request('POST', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo:c"
            "heck', json={'a': 1, 'b': [True, None]}, timeout=30.0)"
        ),
        "POST: returned (201, {})",
        (
            "request('DELETE', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "json=None, timeout=30.0)"
        ),
        "not JSON: returned (204, {})",
        (
            "request('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "json=None, timeout=30.0)"
        ),
        "status as text: returned (404, {'error': {'status': 'NOT_FOUND'}})",
        "import_module('google.auth.transport.requests')",
        "AuthorizedSession(<adc credentials>)",
        "session with a timeout: returned <function>",
        (
            "request('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "json=None, timeout=5)"
        ),
        "GET with a timeout: returned (200, {})",
        "import_module('google.auth.transport.requests')",
        (
            "without google-auth: raised GcpError: open session failed: google-auth is not "
            'installed (poetry install --extras gcp). {"error": "open session failed: '
            'google-auth is not installed (poetry install --extras gcp).", "operation": "open '
            'session", "category": "google-auth is not installed (poetry install --extras '
            'gcp)", "http_status": null, "reason": null} [cause=None, '
            "context=ModuleNotFoundError, suppressed=True]"
        ),
    ],
    "project_read_billing": [
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        'enabled: returned {"billing": "enabled"}',
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        'disabled: returned {"billing": "disabled"}',
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        'flag absent: returned {"billing": "disabled"}',
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'flag not boolean: returned {"billing": "unknown", "billing_error": {"error": '
            '"read billing state failed: the answer had no billing flag.", "operation": "read '
            'billing state", "category": "the answer had no billing flag", "http_status": '
            'null, "reason": null}}'
        ),
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'permission denied: returned {"billing": "unknown", "billing_error": {"error": '
            '"read billing state failed: permission denied (HTTP 403, reason '
            'IAM_PERMISSION_DENIED).", "operation": "read billing state", "category": '
            '"permission denied", "http_status": 403, "reason": "IAM_PERMISSION_DENIED"}}'
        ),
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'api disabled: returned {"billing": "unknown", "billing_error": {"error": "read '
            'billing state failed: the API is not enabled in the project (HTTP 403).", '
            '"operation": "read billing state", "category": "the API is not enabled in the '
            'project", "http_status": 403, "reason": null}}'
        ),
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'server error: returned {"billing": "unknown", "billing_error": {"error": "read '
            'billing state failed: a transient backend error (HTTP 500).", "operation": "read '
            'billing state", "category": "a transient backend error", "http_status": 500, '
            '"reason": null}}'
        ),
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        'accepted: returned {"billing": "disabled"}',
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'redirect: returned {"billing": "unknown", "billing_error": {"error": "read '
            'billing state failed: Google rejected the request (HTTP 302).", "operation": '
            '"read billing state", "category": "Google rejected the request", "http_status": '
            '302, "reason": null}}'
        ),
        (
            "transport('GET', "
            "'https://cloudbilling.googleapis.com/v1/projects/example-project-1/billingInfo', "
            "None)"
        ),
        (
            'transport failure: returned {"billing": "unknown", "billing_error": {"error": '
            '"read billing state failed: the network request to Google failed.", "operation": '
            '"read billing state", "category": "the network request to Google failed", '
            '"http_status": null, "reason": null}}'
        ),
        (
            "urls: returned "
            "('https://cloudbilling.googleapis.com/v1/projects/{project}/billingInfo', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/{project}')"
        ),
    ],
    "project_enforce_billing": [
        'describe disabled: returned {"billing": "disabled"}',
        "disabled, allow_billing=False, write=False: returned []",
        "disabled, allow_billing=False, write=True: returned []",
        "disabled, allow_billing=True, write=False: returned []",
        "disabled, allow_billing=True, write=True: returned []",
        'describe enabled: returned {"billing": "enabled"}',
        (
            "enabled, allow_billing=False, write=False: raised BillingPolicyError: Billing is "
            "enabled on the project but GCP_ALLOW_BILLING=false: hosted operations stop. "
            "Investigate the discrepancy; the platform never changes billing settings. "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "enabled, allow_billing=False, write=True: raised BillingPolicyError: Billing is "
            "enabled on the project but GCP_ALLOW_BILLING=false: hosted operations stop. "
            "Investigate the discrepancy; the platform never changes billing settings. "
            "[cause=None, context=None, suppressed=False]"
        ),
        "enabled, allow_billing=True, write=False: returned []",
        "enabled, allow_billing=True, write=True: returned []",
        (
            'describe unknown: returned {"billing": "unknown", "billing_error": {"error": '
            '"read billing state failed: permission denied (HTTP 403).", "operation": "read '
            'billing state", "category": "permission denied", "http_status": 403, "reason": '
            "null}}"
        ),
        (
            "unknown, allow_billing=False, write=False: returned ['billing state unknown: "
            "hosted writes are refused until it can be read']"
        ),
        (
            "unknown, allow_billing=False, write=True: raised BillingPolicyError: The "
            "project's billing state could not be established; hosted writes fail closed until "
            "it can be read. [cause=None, context=None, suppressed=False]"
        ),
        (
            "unknown, allow_billing=True, write=False: returned ['billing state unknown: "
            "hosted writes are refused until it can be read']"
        ),
        (
            "unknown, allow_billing=True, write=True: raised BillingPolicyError: The project's "
            "billing state could not be established; hosted writes fail closed until it can be "
            "read. [cause=None, context=None, suppressed=False]"
        ),
        'describe suspended: returned {"billing": "suspended"}',
        "suspended, allow_billing=False, write=False: returned []",
        "suspended, allow_billing=False, write=True: returned []",
        "suspended, allow_billing=True, write=False: returned []",
        "suspended, allow_billing=True, write=True: returned []",
    ],
    "project_read_project": [
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        "matching: returned {'project_state': 'ACTIVE', 'project_number_matches': True}",
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "pending deletion: returned {'project_state': 'DELETE_REQUESTED', "
            "'project_number_matches': True}"
        ),
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "other number: raised TargetMismatchError: GOOGLE_CLOUD_PROJECT_NUMBER does not "
            "match the project's actual number; refusing an ambiguous target. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "no name: raised TargetMismatchError: GOOGLE_CLOUD_PROJECT_NUMBER does not match "
            "the project's actual number; refusing an ambiguous target. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "not a project: raised TargetMismatchError: GOOGLE_CLOUD_PROJECT_NUMBER does not "
            "match the project's actual number; refusing an ambiguous target. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "permission denied: raised GcpError: read project failed: permission denied (HTTP "
            '403). {"error": "read project failed: permission denied (HTTP 403).", '
            '"operation": "read project", "category": "permission denied", "http_status": 403, '
            '"reason": null} [cause=None, context=None, suppressed=False]'
        ),
        (
            "transport('GET', "
            "'https://cloudresourcemanager.googleapis.com/v3/projects/example-project-1', "
            "None)"
        ),
        (
            "transport failure: raised GcpError: read project failed: the network request to "
            'Google failed. {"error": "read project failed: the network request to Google '
            'failed.", "operation": "read project", "category": "the network request to Google '
            'failed", "http_status": null, "reason": null} [cause=None, '
            "context=ConnectionError, suppressed=True]"
        ),
        "transport('GET', 'https://example.invalid/v1/ok', None)",
        "get_json /ok: returned {}",
        "transport('GET', 'https://example.invalid/v1/moved', None)",
        (
            "get_json /moved: raised GcpError: read thing failed: Google rejected the request "
            '(HTTP 302). {"error": "read thing failed: Google rejected the request (HTTP '
            '302).", "operation": "read thing", "category": "Google rejected the request", '
            '"http_status": 302, "reason": null} [cause=None, context=None, suppressed=False]'
        ),
        "transport('GET', 'https://example.invalid/v1/missing', None)",
        (
            "get_json /missing: raised GcpError: read thing failed: not found (HTTP 404). "
            '{"error": "read thing failed: not found (HTTP 404).", "operation": "read thing", '
            '"category": "not found", "http_status": 404, "reason": null} [cause=None, '
            "context=None, suppressed=False]"
        ),
    ],
    "bigquery_queries": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('SELECT @n, @s', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, "
            "query_parameters=[ScalarQueryParameter('n', 'INT64', 7), "
            "ScalarQueryParameter('s', 'STRING', 'x'), ScalarQueryParameter('flag', 'BOOL', "
            "True), ScalarQueryParameter('ratio', 'FLOAT64', 1.5), "
            "ScalarQueryParameter('amount', 'NUMERIC', Decimal('1.25')), "
            "ScalarQueryParameter('day', 'DATE', datetime.date(2026, 1, 2)), "
            "ScalarQueryParameter('at', 'TIMESTAMP', datetime.datetime(2026, 1, 2, 3, 4, 5, "
            "tzinfo=datetime.timezone.utc)), ScalarQueryParameter('local', 'DATETIME', "
            "datetime.datetime(2026, 1, 2, 3, 4, 5)), ScalarQueryParameter('raw', 'BYTES', "
            "b'\\x00\\xff')], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
            "'dry-run'}), location='US')"
        ),
        (
            "query('SELECT @n, @s', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, "
            "query_parameters=[ScalarQueryParameter('n', 'INT64', 7), "
            "ScalarQueryParameter('s', 'STRING', 'x'), ScalarQueryParameter('flag', 'BOOL', "
            "True), ScalarQueryParameter('ratio', 'FLOAT64', 1.5), "
            "ScalarQueryParameter('amount', 'NUMERIC', Decimal('1.25')), "
            "ScalarQueryParameter('day', 'DATE', datetime.date(2026, 1, 2)), "
            "ScalarQueryParameter('at', 'TIMESTAMP', datetime.datetime(2026, 1, 2, 3, 4, 5, "
            "tzinfo=datetime.timezone.utc)), ScalarQueryParameter('local', 'DATETIME', "
            "datetime.datetime(2026, 1, 2, 3, 4, 5)), ScalarQueryParameter('raw', 'BYTES', "
            "b'\\x00\\xff')], labels={'dpl': 'data-platform-lab', 'dpl-operation': "
            "'explore-data'}), location='US')"
        ),
        "job-2.result(timeout=120.0, max_results=10001)",
        (
            'named parameters: returned {"columns": ["n", "s"], "rows": "((7, \'x\'),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 2048, "referenced_tables": '
            '["example-project-1.example_dataset.events"], "max_bytes_billed": 10485760, '
            '"within_ceiling": true, "share_of_free_monthly_queries": 2e-09, "cost_basis": '
            '"estimate from a dry run; BigQuery bills at least 10 MiB per table", "location": '
            '"US"}, "job": {"job_id": "job-2", "location": "US", "state": "DONE", '
            '"statement_type": "SELECT", "bytes_processed": 2048, "bytes_billed": 10485760, '
            '"cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, "error_reason": null}}'
        ),
        (
            "query('SELECT ?', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
            "'BOOL', True), ScalarQueryParameter(None, 'INT64', 1), ScalarQueryParameter(None, "
            "'FLOAT64', 1.5), ScalarQueryParameter(None, 'STRING', 'a')], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT ?', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[ScalarQueryParameter(None, "
            "'BOOL', True), ScalarQueryParameter(None, 'INT64', 1), ScalarQueryParameter(None, "
            "'FLOAT64', 1.5), ScalarQueryParameter(None, 'STRING', 'a')], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-4.result(timeout=120.0, max_results=10001)",
        (
            'positional parameters: returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-4", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-6.result(timeout=120.0, max_results=10001)",
        (
            'operation \'query\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-6", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        "job-8.result(timeout=120.0, max_results=10001)",
        (
            'operation \'dry-run\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-8", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'explore-data'}), location='US')"
        ),
        "job-10.result(timeout=120.0, max_results=10001)",
        (
            'operation \'Explore Data\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-10", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab'}), location='US')"
        ),
        "job-12.result(timeout=120.0, max_results=10001)",
        (
            'operation \'Weird Op!\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-12", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab'}), location='US')"
        ),
        "job-14.result(timeout=120.0, max_results=10001)",
        (
            'operation \'9lives\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-14", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab'}), location='US')"
        ),
        "job-16.result(timeout=120.0, max_results=10001)",
        (
            "operation 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx': "
            'returned {"columns": ["f0_"], "rows": "((1,),)", "truncated": false, "plan": '
            '{"statement_type": "SELECT", "estimated_bytes_processed": 0, "referenced_tables": '
            '[], "max_bytes_billed": 10485760, "within_ceiling": true, '
            '"share_of_free_monthly_queries": 0.0, "cost_basis": "estimate from a dry run; '
            'BigQuery bills at least 10 MiB per table", "location": "US"}, "job": {"job_id": '
            '"job-16", "location": "US", "state": "DONE", "statement_type": "SELECT", '
            '"bytes_processed": 0, "bytes_billed": 10485760, "cache_hit": false, "slot_ms": '
            '42, "duration_ms": 1234.5, "error_reason": null}}'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'a_b-c'}), location='US')"
        ),
        "job-18.result(timeout=120.0, max_results=10001)",
        (
            'operation \'a_b-c\': returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-18", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "unsupported parameter: raised ValueError: Unsupported query parameter type list. "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "unsupported positional: raised ValueError: Unsupported query parameter type "
            "NoneType. [cause=None, context=None, suppressed=False]"
        ),
    ],
    "bigquery_dry_runs": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('SELECT * FROM big', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            'dry run: returned {"statement_type": "SELECT", "estimated_bytes_processed": '
            '123456789, "referenced_tables": ["example-project-1.example_dataset.big", '
            '"other-project.shared.t"], "max_bytes_billed": 10485760, "within_ceiling": false, '
            '"share_of_free_monthly_queries": 0.000112283, "cost_basis": "estimate from a dry '
            'run; BigQuery bills at least 10 MiB per table", "location": "US"}'
        ),
        (
            "query('SELECT * FROM big', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=1024, "
            "query_parameters=[ScalarQueryParameter('n', 'INT64', 1)], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            'dry run with a lower ceiling: returned {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 123456789, "referenced_tables": '
            '["example-project-1.example_dataset.big", "other-project.shared.t"], '
            '"max_bytes_billed": 1024, "within_ceiling": false, '
            '"share_of_free_monthly_queries": 0.000112283, "cost_basis": "estimate from a dry '
            'run; BigQuery bills at least 10 MiB per table", "location": "US"}'
        ),
        (
            "query('SELECT nothing', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            'dry run of an unknown statement: returned {"statement_type": "UNKNOWN", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}'
        ),
    ],
    "bigquery_refusals": [
        (
            "query 'DELETE FROM t WHERE true': raised SandboxRestrictionError: DELETE "
            "statements are not available in the BigQuery Sandbox; refused before execution "
            "(upgrading is not an option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query 'insert into t values (1)': raised SandboxRestrictionError: INSERT "
            "statements are not available in the BigQuery Sandbox; refused before execution "
            "(upgrading is not an option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query '  -- comment\\nUPDATE t SET a = 1 WHERE true': raised "
            "SandboxRestrictionError: UPDATE statements are not available in the BigQuery "
            "Sandbox; refused before execution (upgrading is not an option here). [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "query '/* leading */ MERGE t USING s ON false WHEN NOT MATCHED THEN INSERT ROW': "
            "raised SandboxRestrictionError: MERGE statements are not available in the "
            "BigQuery Sandbox; refused before execution (upgrading is not an option here). "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "query '/* multi\\nline */ -- and\\n truncate table t': raised "
            "SandboxRestrictionError: TRUNCATE statements are not available in the BigQuery "
            "Sandbox; refused before execution (upgrading is not an option here). [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "query 'TRUNCATE TABLE t': raised SandboxRestrictionError: TRUNCATE statements are "
            "not available in the BigQuery Sandbox; refused before execution (upgrading is not "
            "an option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query 'BEGIN TRANSACTION': raised SandboxRestrictionError: BEGIN statements are "
            "not available in the BigQuery Sandbox; refused before execution (upgrading is not "
            "an option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query 'commit': raised SandboxRestrictionError: COMMIT statements are not "
            "available in the BigQuery Sandbox; refused before execution (upgrading is not an "
            "option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query 'Rollback': raised SandboxRestrictionError: ROLLBACK statements are not "
            "available in the BigQuery Sandbox; refused before execution (upgrading is not an "
            "option here). [cause=None, context=None, suppressed=False]"
        ),
        (
            "query \"EXPORT DATA OPTIONS(uri='gs://example-bucket/*') AS SELECT 1\": raised "
            "SandboxRestrictionError: EXPORT statements are not available in the BigQuery "
            "Sandbox; refused before execution (upgrading is not an option here). [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "query \"LOAD DATA INTO t FROM FILES(uris=['gs://example-bucket/x'])\": raised "
            "SandboxRestrictionError: LOAD statements are not available in the BigQuery "
            "Sandbox; refused before execution (upgrading is not an option here). [cause=None, "
            "context=None, suppressed=False]"
        ),
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('SELECT 1 -- DELETE', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 -- DELETE', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-2.result(timeout=120.0, max_results=10001)",
        (
            "query 'SELECT 1 -- DELETE': returned QueryResult(columns=('f0_',), "
            "truncated=False, plan=QueryPlan(statement_type='SELECT', bytes_processed=0, "
            "referenced_tables=(), max_bytes_billed=10485760, location='US'), "
            "job=JobInfo(job_id='job-2', location='US', state='DONE', statement_type='SELECT', "
            "bytes_processed=0, bytes_billed=10485760, cache_hit=False, slot_ms=42, "
            "duration_ms=1234.5, error=None))"
        ),
        (
            "query(\"SELECT 'INSERT'\", job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query(\"SELECT 'INSERT'\", job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-4.result(timeout=120.0, max_results=10001)",
        (
            "query \"SELECT 'INSERT'\": returned QueryResult(columns=('f0_',), "
            "truncated=False, plan=QueryPlan(statement_type='SELECT', bytes_processed=0, "
            "referenced_tables=(), max_bytes_billed=10485760, location='US'), "
            "job=JobInfo(job_id='job-4', location='US', state='DONE', statement_type='SELECT', "
            "bytes_processed=0, bytes_billed=10485760, cache_hit=False, slot_ms=42, "
            "duration_ms=1234.5, error=None))"
        ),
        (
            "query('DELETED_ROWS', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('DELETED_ROWS', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-6.result(timeout=120.0, max_results=10001)",
        (
            "query 'DELETED_ROWS': returned QueryResult(columns=('f0_',), truncated=False, "
            "plan=QueryPlan(statement_type='SELECT', bytes_processed=0, referenced_tables=(), "
            "max_bytes_billed=10485760, location='US'), job=JobInfo(job_id='job-6', "
            "location='US', state='DONE', statement_type='SELECT', bytes_processed=0, "
            "bytes_billed=10485760, cache_hit=False, slot_ms=42, duration_ms=1234.5, "
            "error=None))"
        ),
        (
            "query('WITH x AS (SELECT 1) DELETE FROM t WHERE true', "
            "job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query 'WITH x AS (SELECT 1) DELETE FROM t WHERE true': raised "
            "SandboxRestrictionError: DELETE is not available in the BigQuery Sandbox; refused "
            "before execution. [cause=None, context=None, suppressed=False]"
        ),
        (
            "query('CREATE TEMP FUNCTION f() AS (1)', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query 'CREATE TEMP FUNCTION f() AS (1)': raised QueryRefusedError: query accepts "
            "SELECT only, not CREATE_FUNCTION. [cause=None, context=None, suppressed=False]"
        ),
        (
            "query('SELECT big', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query 'SELECT big': raised QueryRefusedError: The dry run estimates 10485761 "
            "bytes, above the ceiling of 10485760; refused before execution. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "query('SELECT edge', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT edge', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-11.result(timeout=120.0, max_results=10001)",
        (
            "query 'SELECT edge': returned QueryResult(columns=('f0_',), truncated=False, "
            "plan=QueryPlan(statement_type='SELECT', bytes_processed=10485760, "
            "referenced_tables=(), max_bytes_billed=10485760, location='US'), "
            "job=JobInfo(job_id='job-11', location='US', state='DONE', "
            "statement_type='SELECT', bytes_processed=10485760, bytes_billed=10485760, "
            "cache_hit=False, slot_ms=42, duration_ms=1234.5, error=None))"
        ),
        (
            "max_rows 0: raised ValueError: max_rows must be from 1 to 10000. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "max_rows above: raised ValueError: max_rows must be from 1 to 10000. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "max_bytes 0: raised ValueError: max_bytes may only lower the configured ceiling. "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "max_bytes above: raised ValueError: max_bytes may only lower the configured "
            "ceiling. [cause=None, context=None, suppressed=False]"
        ),
        (
            "query('SELECT big', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=1024, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "max_bytes lowered: raised QueryRefusedError: The dry run estimates 10485761 "
            "bytes, above the ceiling of 1024; refused before execution. [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "arrow of DML: raised SandboxRestrictionError: DELETE statements are not available "
            "in the BigQuery Sandbox; refused before execution (upgrading is not an option "
            "here). [cause=None, context=None, suppressed=False]"
        ),
    ],
    "bigquery_standard_mode": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('DELETE FROM t WHERE true', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "read-only by default: raised QueryRefusedError: query accepts SELECT only, not "
            "DELETE. [cause=None, context=None, suppressed=False]"
        ),
        (
            "query('DELETE FROM t WHERE true', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('DELETE FROM t WHERE true', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'delete-rows'}), "
            "location='US')"
        ),
        "job-3.result(timeout=120.0, max_results=10001)",
        (
            'DML the caller allows: returned {"columns": ["f0_"], "rows": "()", "truncated": '
            'false, "plan": {"statement_type": "DELETE", "estimated_bytes_processed": 0, '
            '"referenced_tables": [], "max_bytes_billed": 10485760, "within_ceiling": true, '
            '"share_of_free_monthly_queries": 0.0, "cost_basis": "estimate from a dry run; '
            'BigQuery bills at least 10 MiB per table", "location": "US"}, "job": {"job_id": '
            '"job-3", "location": "US", "state": "DONE", "statement_type": "DELETE", '
            '"bytes_processed": 0, "bytes_billed": 10485760, "cache_hit": false, "slot_ms": '
            '42, "duration_ms": 1234.5, "error_reason": null}}'
        ),
    ],
    "bigquery_results": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('SELECT x', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT x', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-2.result(timeout=120.0, max_results=4)",
        (
            'truncated: returned {"columns": ["x"], "rows": "((0,), (1,), (2,))", "truncated": '
            'true, "plan": {"statement_type": "SELECT", "estimated_bytes_processed": 0, '
            '"referenced_tables": [], "max_bytes_billed": 10485760, "within_ceiling": true, '
            '"share_of_free_monthly_queries": 0.0, "cost_basis": "estimate from a dry run; '
            'BigQuery bills at least 10 MiB per table", "location": "US"}, "job": {"job_id": '
            '"job-2", "location": "US", "state": "DONE", "statement_type": "SELECT", '
            '"bytes_processed": 0, "bytes_billed": 10485760, "cache_hit": false, "slot_ms": '
            '42, "duration_ms": 1234.5, "error_reason": null}}'
        ),
        (
            "query('SELECT x', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT x', job_config=QueryJobConfig(dry_run=False, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-4.result(timeout=120.0, max_results=6)",
        (
            'exact: returned {"columns": ["x"], "rows": "((0,), (1,), (2,), (3,), (4,))", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-4", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-6.result(timeout=120.0, max_results=3)",
        "scalar: returned 1",
        (
            "query('SELECT two', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT two', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'count-rows'}), "
            "location='US')"
        ),
        "job-8.result(timeout=120.0, max_results=3)",
        (
            "scalar of two rows: raised GcpError: count rows failed: expected exactly one "
            'value. {"error": "count rows failed: expected exactly one value.", "operation": '
            '"count rows", "category": "expected exactly one value", "http_status": null, '
            '"reason": null} [cause=None, context=None, suppressed=False]'
        ),
        (
            "query('SELECT pair', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT pair', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-10.result(timeout=120.0, max_results=3)",
        (
            "scalar of two columns: raised GcpError: query failed: expected exactly one value. "
            '{"error": "query failed: expected exactly one value.", "operation": "query", '
            '"category": "expected exactly one value", "http_status": null, "reason": null} '
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-12.result(timeout=120.0, max_results=2)",
        (
            'health: returned {"status": "healthy", "job": {"job_id": "job-12", "location": '
            '"US", "state": "DONE", "statement_type": "SELECT", "bytes_processed": 0, '
            '"bytes_billed": 10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": '
            '1234.5, "error_reason": null}, "round_trip_ms": "float"}'
        ),
        (
            "query('SELECT a, b', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT a, b', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'export'}), location='US')"
        ),
        "job-14.result(timeout=120.0)",
        "job-14.to_arrow(create_bqstorage_client=False)",
        "arrow: returned ArrowTable(['a', 'b'], 2 rows)",
        "get_job('job-2', location='US')",
        (
            'job: returned {"job_id": "job-2", "location": "US", "state": "DONE", '
            '"statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": 10485760, '
            '"cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, "error_reason": null}'
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-16.result(timeout=120.0, max_results=2)",
        (
            "unhealthy: raised GcpError: health failed: the health query returned an "
            'unexpected result. {"error": "health failed: the health query returned an '
            'unexpected result.", "operation": "health", "category": "the health query '
            'returned an unexpected result", "http_status": null, "reason": null} [cause=None, '
            "context=None, suppressed=False]"
        ),
    ],
    "bigquery_failures": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "query('SELECT boom', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT boom', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-2.result(timeout=120.0, max_results=10001)",
        (
            "the job fails: raised GcpError: query failed: the query would exceed the maximum "
            'bytes billed (HTTP 400, reason bytesBilledLimitExceeded). {"error": "query '
            "failed: the query would exceed the maximum bytes billed (HTTP 400, reason "
            'bytesBilledLimitExceeded).", "operation": "query", "category": "the query would '
            'exceed the maximum bytes billed", "http_status": 400, "reason": '
            '"bytesBilledLimitExceeded"} [cause=None, context=Forbidden, suppressed=True]'
        ),
        (
            "query('SELECT failed job', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT failed job', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-4.result(timeout=120.0, max_results=10001)",
        (
            'the job reports an error: returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-4", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": "accessDenied"}}'
        ),
        (
            "query('SELECT odd job', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT odd job', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-6.result(timeout=120.0, max_results=10001)",
        (
            'an odd error result: returned {"columns": ["f0_"], "rows": "((1,),)", '
            '"truncated": false, "plan": {"statement_type": "SELECT", '
            '"estimated_bytes_processed": 0, "referenced_tables": [], "max_bytes_billed": '
            '10485760, "within_ceiling": true, "share_of_free_monthly_queries": 0.0, '
            '"cost_basis": "estimate from a dry run; BigQuery bills at least 10 MiB per '
            'table", "location": "US"}, "job": {"job_id": "job-6", "location": "US", "state": '
            '"DONE", "statement_type": "SELECT", "bytes_processed": 0, "bytes_billed": '
            '10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": 1234.5, '
            '"error_reason": null}}'
        ),
        (
            "query('SELECT boom', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT boom', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'query'}), location='US')"
        ),
        "job-8.result(timeout=120.0)",
        (
            "arrow fails: raised GcpError: query failed: the query would exceed the maximum "
            'bytes billed (HTTP 400, reason bytesBilledLimitExceeded). {"error": "query '
            "failed: the query would exceed the maximum bytes billed (HTTP 400, reason "
            'bytesBilledLimitExceeded).", "operation": "query", "category": "the query would '
            'exceed the maximum bytes billed", "http_status": 400, "reason": '
            '"bytesBilledLimitExceeded"} [cause=None, context=Forbidden, suppressed=True]'
        ),
        (
            "query('SELECT 1', job_config=QueryJobConfig(dry_run=True, use_query_cache=False, "
            "maximum_bytes_billed=10485760, query_parameters=[], labels={'dpl': "
            "'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "the dry run fails: raised GcpError: dry run failed: the query was rejected as "
            'invalid (HTTP 400, reason invalidQuery). {"error": "dry run failed: the query was '
            'rejected as invalid (HTTP 400, reason invalidQuery).", "operation": "dry run", '
            '"category": "the query was rejected as invalid", "http_status": 400, "reason": '
            '"invalidQuery"} [cause=None, context=BadRequest, suppressed=True]'
        ),
        "get_job('job-9', location='US')",
        (
            "the job lookup fails: raised GcpError: read job failed: not found (HTTP 404). "
            '{"error": "read job failed: not found (HTTP 404).", "operation": "read job", '
            '"category": "not found", "http_status": 404, "reason": null} [cause=None, '
            "context=NotFound, suppressed=True]"
        ),
        (
            "list_jobs(min_creation_time=datetime.datetime(2026, 12, 7, 12, 0, "
            "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
            "max_results=10001)"
        ),
        (
            "the job listing fails: raised GcpError: list jobs failed: permission denied (HTTP "
            '403). {"error": "list jobs failed: permission denied (HTTP 403).", "operation": '
            '"list jobs", "category": "permission denied", "http_status": 403, "reason": null} '
            "[cause=None, context=Forbidden, suppressed=True]"
        ),
        "get_dataset('example-project-1.example_dataset')",
        (
            "the dataset is missing: raised GcpError: read dataset failed: not found (HTTP "
            '404). {"error": "read dataset failed: not found (HTTP 404).", "operation": "read '
            'dataset", "category": "not found", "http_status": 404, "reason": null} '
            "[cause=None, context=NotFound, suppressed=True]"
        ),
        "client_factory('example-project-1.example_dataset', None)",
        (
            "connecting fails: raised GcpError: connect to BigQuery failed: the credentials "
            'could not be refreshed (sign in again). {"error": "connect to BigQuery failed: '
            'the credentials could not be refreshed (sign in again).", "operation": "connect '
            'to BigQuery", "category": "the credentials could not be refreshed (sign in '
            'again)", "http_status": null, "reason": null} [cause=None, context=RefreshError, '
            "suppressed=True]"
        ),
    ],
    "bigquery_metadata": [
        "client_factory('example-project-1.example_dataset', None)",
        "get_dataset('example-project-1.example_dataset')",
        (
            "dataset: returned {'dataset': 'example_dataset', 'location': 'US', "
            "'default_table_expiration_days': 60.0, 'created': '2026-12-06T12:00:00+00:00'}"
        ),
        "get_dataset('example-project-1.example_dataset')",
        (
            "dataset with a text expiry: returned {'dataset': 'example_dataset', 'location': "
            "'US', 'default_table_expiration_days': 1.0, 'created': "
            "'2026-12-06T12:00:00+00:00'}"
        ),
        "get_dataset('example-project-1.example_dataset')",
        (
            "dataset without expiry: returned {'dataset': 'example_dataset', 'location': 'US', "
            "'default_table_expiration_days': None, 'created': '2026-12-06T12:00:00+00:00'}"
        ),
        "get_dataset('example-project-1.example_dataset')",
        (
            "dataset elsewhere: raised GcpPolicyError: The dataset's actual location differs "
            "from BIGQUERY_LOCATION; refusing an ambiguous target. [cause=None, context=None, "
            "suppressed=False]"
        ),
        "list_tables('example-project-1.example_dataset')",
        "get_table('example-project-1.example_dataset.b_table')",
        "get_table('example-project-1.example_dataset.a_table')",
        (
            "tables: returned [{'table': 'a_table', 'type': 'VIEW', 'rows': 0, 'bytes': 0, "
            "'expires': None}, {'table': 'b_table', 'type': 'TABLE', 'rows': 3, 'bytes': 120, "
            "'expires': '2027-02-04T00:00:00+00:00'}]"
        ),
        "get_table('example-project-1.example_dataset.b_table')",
        (
            "schema: returned [('id', 'INT64', 'REQUIRED'), ('v', 'STRING', 'NULLABLE'), ('r', "
            "'STRUCT', 'REPEATED'), ('f', 'FLOAT64', 'NULLABLE'), ('ok', 'BOOL', 'NULLABLE'), "
            "('at', 'TIMESTAMP', 'NULLABLE')]"
        ),
        (
            "schema of a bad name: raised GcpError: read schema failed: unexpected ValueError. "
            '{"error": "read schema failed: unexpected ValueError.", "operation": "read '
            'schema", "category": "unexpected ValueError", "http_status": null, "reason": '
            "null} [cause=None, context=ValueError, suppressed=True]"
        ),
        "get_table('example-project-1.example_dataset.b_table')",
        (
            "table_info: returned {'table': 'b_table', 'rows': 3, 'bytes': 120, 'created': "
            "'2026-12-07T12:00:00+00:00', 'expires': '2027-02-04T00:00:00+00:00', 'labels': "
            "{'dpl': 'data-platform-lab', 'dpl-run': 'r1'}}"
        ),
        "get_table('example-project-1.example_dataset.a_table')",
        (
            "table_info of a view: returned {'table': 'a_table', 'rows': 0, 'bytes': 0, "
            "'created': None, 'expires': None, 'labels': {}}"
        ),
        "get_table('example-project-1.example_dataset.missing')",
        "table_info of a missing table: returned None",
        "get_table('example-project-1.example_dataset.b_table')",
        (
            "table_info refused: raised GcpError: read table failed: permission denied (HTTP "
            '403). {"error": "read table failed: permission denied (HTTP 403).", "operation": '
            '"read table", "category": "permission denied", "http_status": 403, "reason": '
            "null} [cause=None, context=Forbidden, suppressed=True]"
        ),
        "table_ref: returned 'example-project-1.example_dataset.c_1'",
        "table_name 'events': returned 'events'",
        "table_name 'Events_2026': returned 'Events_2026'",
        (
            "table_name "
            "'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx': "
            "returned 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'"
        ),
        (
            "table_name '': raised ValueError: Table names may contain only letters, digits "
            "and underscores. [cause=None, context=None, suppressed=False]"
        ),
        (
            "table_name 'a-b': raised ValueError: Table names may contain only letters, digits "
            "and underscores. [cause=None, context=None, suppressed=False]"
        ),
        (
            "table_name 'a.b': raised ValueError: Table names may contain only letters, digits "
            "and underscores. [cause=None, context=None, suppressed=False]"
        ),
        (
            "table_name 'a b': raised ValueError: Table names may contain only letters, digits "
            "and underscores. [cause=None, context=None, suppressed=False]"
        ),
        (
            "table_name 'ü': raised ValueError: Table names may contain only letters, digits "
            "and underscores. [cause=None, context=None, suppressed=False]"
        ),
    ],
    "bigquery_tables": [
        "client_factory('example-project-1.example_dataset', None)",
        (
            "load_table_from_file(BytesIO(b'PAR1 example PAR1', position=0), "
            "'example-project-1.example_dataset.t_2026', "
            "job_config=LoadJobConfig(source_format='PARQUET', "
            "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
            "schema=[SchemaField('id', 'INT64', mode='REQUIRED'), SchemaField('name', "
            "'STRING', mode='NULLABLE'), SchemaField('n', 'NUMERIC', mode='NULLABLE')], "
            "labels={'dpl': 'data-platform-lab', 'dpl-run': 'r1', 'dpl-dataset': 'example'}), "
            "location='US', rewind=True)"
        ),
        "load-1.result(timeout=120.0)",
        (
            'load: returned {"job_id": "load-1", "location": "US", "state": "DONE", '
            '"statement_type": null, "bytes_processed": null, "bytes_billed": null, '
            '"cache_hit": null, "slot_ms": null, "duration_ms": 2000.0, "error_reason": null}'
        ),
        (
            "load_table_from_file(BytesIO(b'PAR1', position=0), "
            "'example-project-1.example_dataset.t_2026', "
            "job_config=LoadJobConfig(source_format='PARQUET', "
            "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
            "schema=[SchemaField('id', 'INT64', mode='REQUIRED')], labels={'dpl': 'other'}), "
            "location='US', rewind=True)"
        ),
        "load-2.result(timeout=120.0)",
        (
            'load overriding dpl: returned {"job_id": "load-2", "location": "US", "state": '
            '"DONE", "statement_type": null, "bytes_processed": null, "bytes_billed": null, '
            '"cache_hit": null, "slot_ms": null, "duration_ms": 2000.0, "error_reason": null}'
        ),
        (
            "load a bad name: raised GcpError: load table failed: unexpected ValueError. "
            '{"error": "load table failed: unexpected ValueError.", "operation": "load table", '
            '"category": "unexpected ValueError", "http_status": null, "reason": null} '
            "[cause=None, context=ValueError, suppressed=True]"
        ),
        (
            "load_table_from_file(BytesIO(b'PAR1', position=0), "
            "'example-project-1.example_dataset.t_2026', "
            "job_config=LoadJobConfig(source_format='PARQUET', "
            "write_disposition='WRITE_EMPTY', create_disposition='CREATE_IF_NEEDED', "
            "schema=[SchemaField('id', 'INT64', mode='REQUIRED'), SchemaField('name', "
            "'STRING', mode='NULLABLE'), SchemaField('n', 'NUMERIC', mode='NULLABLE')], "
            "labels={'dpl': 'data-platform-lab'}), location='US', rewind=True)"
        ),
        (
            "load refused: raised GcpError: load table failed: the request was rejected as "
            'invalid (HTTP 400, reason invalid). {"error": "load table failed: the request was '
            'rejected as invalid (HTTP 400, reason invalid).", "operation": "load table", '
            '"category": "the request was rejected as invalid", "http_status": 400, "reason": '
            '"invalid"} [cause=None, context=BadRequest, suppressed=True]'
        ),
        "get_table('example-project-1.example_dataset.t')",
        (
            "list_rows(<table t labels={'dpl': 'data-platform-lab', 'keep': 'yes'} "
            "description=None>, selected_fields=[namespace(name='name', field_type='STRING', "
            "mode=None), namespace(name='id', field_type='INTEGER', mode='REQUIRED')], "
            "max_results=4)"
        ),
        "rows: returned (('a', 1), ('b', 2), (None, 3))",
        "get_table('example-project-1.example_dataset.t')",
        (
            "list_rows(<table t labels={'dpl': 'data-platform-lab', 'keep': 'yes'} "
            "description=None>, selected_fields=[namespace(name='id', field_type='INTEGER', "
            "mode='REQUIRED')], max_results=3)"
        ),
        (
            "too many rows: raised GcpPolicyError: The table holds more rows than expected. "
            "[cause=None, context=None, suppressed=False]"
        ),
        "get_table('example-project-1.example_dataset.t')",
        (
            "a missing column: raised GcpError: read rows failed: unexpected GcpPolicyError. "
            '{"error": "read rows failed: unexpected GcpPolicyError.", "operation": "read '
            'rows", "category": "unexpected GcpPolicyError", "http_status": null, "reason": '
            "null} [cause=None, context=GcpPolicyError, suppressed=True]"
        ),
        "get_table('example-project-1.example_dataset.t')",
        (
            "update_table(<table t labels={'dpl': 'data-platform-lab', 'keep': 'no', "
            "'dpl-run': 'r2'} description='Published table'>, ['labels', 'description'])"
        ),
        "label: returned None",
        (
            "uppercase key: raised ValueError: Label keys and values must be lowercase "
            "identifiers. [cause=None, context=None, suppressed=False]"
        ),
        (
            "long value: raised ValueError: Label keys and values must be lowercase "
            "identifiers. [cause=None, context=None, suppressed=False]"
        ),
        (
            "dotted value: raised ValueError: Label keys and values must be lowercase "
            "identifiers. [cause=None, context=None, suppressed=False]"
        ),
        (
            "key starting with a digit: raised ValueError: Label keys and values must be "
            "lowercase identifiers. [cause=None, context=None, suppressed=False]"
        ),
        "get_table('example-project-1.example_dataset.t')",
        (
            "update_table(<table t labels={'dpl': 'data-platform-lab', 'keep': 'no', "
            "'dpl-run': 'r2', 'empty': ''} description=''>, ['labels', 'description'])"
        ),
        "empty value: returned None",
        (
            "list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
            "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
            "max_results=10001)"
        ),
        "billed: returned (31457285, 5, False)",
        (
            "list_jobs(min_creation_time=datetime.datetime(2026, 12, 1, 0, 0, "
            "tzinfo=datetime.timezone.utc), all_users=False, state_filter='done', "
            "max_results=4)"
        ),
        "billed up to a limit: returned (10485760, 3, True)",
    ],
    "bigquery_lifecycle": [
        "settings: returned 'example-project-1.example_dataset'",
        "enter: returned True",
        (
            "client_factory('example-project-1.example_dataset', "
            "AdcCredentials(credentials=<adc credentials>, "
            "kind=<CredentialKind.WORKLOAD_IDENTITY: 'workload-identity'>, "
            "quota_project='example-project-1'))"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-2.result(timeout=120.0, max_results=2)",
        (
            'health: returned {"status": "healthy", "job": {"job_id": "job-2", "location": '
            '"US", "state": "DONE", "statement_type": "SELECT", "bytes_processed": 0, '
            '"bytes_billed": 10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": '
            '1234.5, "error_reason": null}, "round_trip_ms": "float"}'
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-4.result(timeout=120.0, max_results=2)",
        (
            'health again: returned {"status": "healthy", "job": {"job_id": "job-4", '
            '"location": "US", "state": "DONE", "statement_type": "SELECT", "bytes_processed": '
            '0, "bytes_billed": 10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": '
            '1234.5, "error_reason": null}, "round_trip_ms": "float"}'
        ),
        "close()",
        "exit: returned None",
        "close again: returned None",
        (
            "client_factory('example-project-1.example_dataset', "
            "AdcCredentials(credentials=<adc credentials>, "
            "kind=<CredentialKind.WORKLOAD_IDENTITY: 'workload-identity'>, "
            "quota_project='example-project-1'))"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=True, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'dry-run'}), location='US')"
        ),
        (
            "query('SELECT 1 AS health_check', job_config=QueryJobConfig(dry_run=False, "
            "use_query_cache=False, maximum_bytes_billed=10485760, query_parameters=[], "
            "labels={'dpl': 'data-platform-lab', 'dpl-operation': 'health'}), location='US')"
        ),
        "job-6.result(timeout=120.0, max_results=2)",
        (
            'health after close: returned {"status": "healthy", "job": {"job_id": "job-6", '
            '"location": "US", "state": "DONE", "statement_type": "SELECT", "bytes_processed": '
            '0, "bytes_billed": 10485760, "cache_hit": false, "slot_ms": 42, "duration_ms": '
            '1234.5, "error_reason": null}, "round_trip_ms": "float"}'
        ),
        "close()",
        "connect a client without close: returned namespace()",
        "close a client without close: returned None",
        "connect: returned True",
        (
            "close fails: raised GcpError: close BigQuery client failed: the network request "
            'to Google failed. {"error": "close BigQuery client failed: the network request to '
            'Google failed.", "operation": "close BigQuery client", "category": "the network '
            'request to Google failed", "http_status": null, "reason": null} [cause=None, '
            "context=TransportError, suppressed=True]"
        ),
    ],
    "bigquery_client_library": [
        "import_module('google.cloud.bigquery')",
        "Client(project='example-project-1', location='US', credentials=<adc credentials>)",
        "client: returned <Client>",
        "import_module('google.cloud.bigquery')",
        "Client(project='example-project-1', location='US', credentials=None)",
        "client without ADC: returned <Client>",
        "import_module('google.cloud.bigquery')",
        "module: returned True",
        "import_module('google.cloud.bigquery')",
        "Client(project='example-project-1', location='US', credentials=None)",
        "connect: returned <Client>",
        "import_module('google.cloud.bigquery')",
        (
            "client without the library: raised GcpError: connect failed: "
            "google-cloud-bigquery is not installed (poetry install --extras bigquery). "
            '{"error": "connect failed: google-cloud-bigquery is not installed (poetry install '
            '--extras bigquery).", "operation": "connect", "category": "google-cloud-bigquery '
            'is not installed (poetry install --extras bigquery)", "http_status": null, '
            '"reason": null} [cause=None, context=ModuleNotFoundError, suppressed=True]'
        ),
        "import_module('google.cloud.bigquery')",
        (
            "query without the library: raised GcpError: connect failed: google-cloud-bigquery "
            'is not installed (poetry install --extras bigquery). {"error": "connect failed: '
            'google-cloud-bigquery is not installed (poetry install --extras bigquery).", '
            '"operation": "connect", "category": "google-cloud-bigquery is not installed '
            '(poetry install --extras bigquery)", "http_status": null, "reason": null} '
            "[cause=None, context=ModuleNotFoundError, suppressed=True]"
        ),
        "_parameter_type True: returned 'BOOL'",
        "_parameter_type 1: returned 'INT64'",
        "_parameter_type 1.5: returned 'FLOAT64'",
        "_parameter_type Decimal('1'): returned 'NUMERIC'",
        "_parameter_type 's': returned 'STRING'",
        (
            "_parameter_type datetime.datetime(2026, 1, 1, 0, 0, "
            "tzinfo=datetime.timezone.utc): returned 'TIMESTAMP'"
        ),
        "_parameter_type b'b': returned 'BYTES'",
        (
            "_parameter_type None: raised ValueError: Unsupported query parameter type "
            "NoneType. [cause=None, context=None, suppressed=False]"
        ),
        "constants: returned (10000, 120.0)",
    ],
    "gcs_objects": [
        "bucket('example-bucket')",
        "open: returned <GcsBlobStore>",
        "names: returned ('example-bucket', 'raw/sub', 'application/octet-stream')",
        "blob('raw/sub/b/two.json')",
        "upload_from_string(b'22', content_type='application/octet-stream')",
        "put 'b/two.json': returned StoredObject(key='b/two.json', size_bytes=2)",
        "blob('raw/sub/a/one.json')",
        "upload_from_string(b'1', content_type='application/octet-stream')",
        "put 'a/one.json': returned StoredObject(key='a/one.json', size_bytes=1)",
        "blob('raw/sub/a/three.txt')",
        "upload_from_string(b'333', content_type='application/octet-stream')",
        "put 'a\\\\three.txt': returned StoredObject(key='a/three.txt', size_bytes=3)",
        "blob('raw/sub/dados/ação.csv')",
        "upload_from_string(b'x,y\\n', content_type='application/octet-stream')",
        "put 'dados/ação.csv': returned StoredObject(key='dados/ação.csv', size_bytes=4)",
        "blob('raw/sub/big.bin')",
        "upload_from_string(<100 bytes>, content_type='application/octet-stream')",
        "put 'big.bin': returned StoredObject(key='big.bin', size_bytes=100)",
        "blob('raw/sub/a/one.json')",
        "download_as_bytes()",
        "get: returned b'1'",
        "blob('raw/sub/a/one.json')",
        "exists()",
        "exists: returned True",
        "blob('raw/sub/a/missing.json')",
        "exists()",
        "missing: returned False",
        "list_blobs('example-bucket', prefix='raw/sub/')",
        (
            "list '': returned [StoredObject(key='a/one.json', size_bytes=1), "
            "StoredObject(key='a/three.txt', size_bytes=3), StoredObject(key='b/two.json', "
            "size_bytes=2), StoredObject(key='big.bin', size_bytes=100), "
            "StoredObject(key='dados/ação.csv', size_bytes=4)]"
        ),
        "list_blobs('example-bucket', prefix='raw/sub/a')",
        (
            "list 'a': returned [StoredObject(key='a/one.json', size_bytes=1), "
            "StoredObject(key='a/three.txt', size_bytes=3)]"
        ),
        "list_blobs('example-bucket', prefix='raw/sub/a')",
        (
            "list 'a/': returned [StoredObject(key='a/one.json', size_bytes=1), "
            "StoredObject(key='a/three.txt', size_bytes=3)]"
        ),
        "list_blobs('example-bucket', prefix='raw/sub/')",
        (
            "list '  ': returned [StoredObject(key='a/one.json', size_bytes=1), "
            "StoredObject(key='a/three.txt', size_bytes=3), StoredObject(key='b/two.json', "
            "size_bytes=2), StoredObject(key='big.bin', size_bytes=100), "
            "StoredObject(key='dados/ação.csv', size_bytes=4)]"
        ),
        "list_blobs('example-bucket', prefix='raw/sub/dados')",
        "list 'dados': returned [StoredObject(key='dados/ação.csv', size_bytes=4)]",
        "blob('raw/sub/a/one.json')",
        "upload_from_string(b'replaced', content_type='application/octet-stream')",
        "replace: returned StoredObject(key='a/one.json', size_bytes=8)",
        "blob('raw/sub/a/one.json')",
        "download_as_bytes()",
        "get the replacement: returned b'replaced'",
        (
            "objects: returned ['elsewhere/x.bin', 'raw/sub', 'raw/sub/a/one.json', "
            "'raw/sub/a/three.txt', 'raw/sub/b/two.json', 'raw/sub/big.bin', "
            "'raw/sub/dados/ação.csv']"
        ),
        "bucket('example-bucket')",
        "open without a prefix: returned <GcsBlobStore>",
        "names without a prefix: returned ('example-bucket', '')",
        "blob('top.bin')",
        "upload_from_string(b't', content_type='application/octet-stream')",
        "put without a prefix: returned StoredObject(key='top.bin', size_bytes=1)",
        "list_blobs('example-bucket', prefix='')",
        (
            "list without a prefix: returned [StoredObject(key='elsewhere/x.bin', "
            "size_bytes=5), StoredObject(key='outside/y.bin', size_bytes=3), "
            "StoredObject(key='raw/sub', size_bytes=18), "
            "StoredObject(key='raw/sub/a/one.json', size_bytes=8), "
            "StoredObject(key='raw/sub/a/three.txt', size_bytes=3), "
            "StoredObject(key='raw/sub/b/two.json', size_bytes=2), "
            "StoredObject(key='raw/sub/big.bin', size_bytes=100), "
            "StoredObject(key='raw/sub/dados/ação.csv', size_bytes=4), "
            "StoredObject(key='top.bin', size_bytes=1)]"
        ),
    ],
    "gcs_keys_and_failures": [
        "bucket('example-bucket')",
        (
            "put '../x': raised StorageKeyError: key must not contain traversal components "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "put 'a/../../x': raised StorageKeyError: key must not contain traversal "
            "components [cause=None, context=None, suppressed=False]"
        ),
        (
            "put '/abs': raised StorageKeyError: key must be relative [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "put '': raised StorageKeyError: key must not be empty [cause=None, context=None, "
            "suppressed=False]"
        ),
        (
            "put '  ': raised StorageKeyError: key must not be empty [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "put 'a\\\\..\\\\..\\\\x': raised StorageKeyError: key must not contain traversal "
            "components [cause=None, context=None, suppressed=False]"
        ),
        "blob('raw/C:/x')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        "put 'C:/x': returned StoredObject(key='C:/x', size_bytes=1)",
        "blob('raw/a/b')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        "put 'a//b': returned StoredObject(key='a/b', size_bytes=1)",
        "blob('raw/a')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        "put './a': returned StoredObject(key='a', size_bytes=1)",
        (
            "put text: raised TypeError: payload must be bytes [cause=None, context=None, "
            "suppressed=False]"
        ),
        (
            "list a number: raised TypeError: prefix must be a string [cause=None, "
            "context=None, suppressed=False]"
        ),
        "blob('raw/missing.bin')",
        "download_as_bytes()",
        (
            "get a missing object: raised FileNotFoundError: Cloud Storage object is missing. "
            "[cause=None, context=NotFound, suppressed=True]"
        ),
        "blob('raw/text.bin')",
        "download_as_bytes()",
        (
            "an invalid body: raised StorageError: Invalid Cloud Storage body. "
            "location='gs://example-bucket/raw/text.bin' operation='read' [cause=None, "
            "context=None, suppressed=False]"
        ),
        "blob('raw/k')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        (
            "write Forbidden: raised StorageError: Cloud Storage: permission denied "
            "location='gs://example-bucket/raw/k' operation='write' [cause=None, "
            "context=Forbidden, suppressed=True]"
        ),
        "blob('raw/k')",
        "download_as_bytes()",
        (
            "read Forbidden: raised StorageError: Cloud Storage: permission denied "
            "location='gs://example-bucket/raw/k' operation='read' [cause=None, "
            "context=Forbidden, suppressed=True]"
        ),
        "blob('raw/k')",
        "exists()",
        (
            "stat Forbidden: raised StorageError: Cloud Storage: permission denied "
            "location='gs://example-bucket/raw/k' operation='stat' [cause=None, "
            "context=Forbidden, suppressed=True]"
        ),
        "list_blobs('example-bucket', prefix='raw/p')",
        (
            "list Forbidden: raised StorageError: Cloud Storage: permission denied "
            "location='gs://example-bucket/raw/p' operation='list' [cause=None, "
            "context=Forbidden, suppressed=True]"
        ),
        "blob('raw/k')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        (
            "write TooManyRequests: raised StorageError: Cloud Storage: a rate limit was "
            "exceeded location='gs://example-bucket/raw/k' operation='write' [cause=None, "
            "context=TooManyRequests, suppressed=True]"
        ),
        "blob('raw/k')",
        "download_as_bytes()",
        (
            "read TooManyRequests: raised StorageError: Cloud Storage: a rate limit was "
            "exceeded location='gs://example-bucket/raw/k' operation='read' [cause=None, "
            "context=TooManyRequests, suppressed=True]"
        ),
        "blob('raw/k')",
        "exists()",
        (
            "stat TooManyRequests: raised StorageError: Cloud Storage: a rate limit was "
            "exceeded location='gs://example-bucket/raw/k' operation='stat' [cause=None, "
            "context=TooManyRequests, suppressed=True]"
        ),
        "list_blobs('example-bucket', prefix='raw/p')",
        (
            "list TooManyRequests: raised StorageError: Cloud Storage: a rate limit was "
            "exceeded location='gs://example-bucket/raw/p' operation='list' [cause=None, "
            "context=TooManyRequests, suppressed=True]"
        ),
        "blob('raw/k')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        (
            "write Gone: raised StorageError: Cloud Storage: not found "
            "location='gs://example-bucket/raw/k' operation='write' [cause=None, context=Gone, "
            "suppressed=True]"
        ),
        "blob('raw/k')",
        "download_as_bytes()",
        (
            "read Gone: raised FileNotFoundError: Cloud Storage object is missing. "
            "[cause=None, context=Gone, suppressed=True]"
        ),
        "blob('raw/k')",
        "exists()",
        (
            "stat Gone: raised StorageError: Cloud Storage: not found "
            "location='gs://example-bucket/raw/k' operation='stat' [cause=None, context=Gone, "
            "suppressed=True]"
        ),
        "list_blobs('example-bucket', prefix='raw/p')",
        (
            "list Gone: raised StorageError: Cloud Storage: not found "
            "location='gs://example-bucket/raw/p' operation='list' [cause=None, context=Gone, "
            "suppressed=True]"
        ),
        "blob('raw/k')",
        "upload_from_string(b'x', content_type='application/octet-stream')",
        (
            "write TransportError: raised StorageError: Cloud Storage: the network request to "
            "Google failed location='gs://example-bucket/raw/k' operation='write' [cause=None, "
            "context=TransportError, suppressed=True]"
        ),
        "blob('raw/k')",
        "download_as_bytes()",
        (
            "read TransportError: raised StorageError: Cloud Storage: the network request to "
            "Google failed location='gs://example-bucket/raw/k' operation='read' [cause=None, "
            "context=TransportError, suppressed=True]"
        ),
        "blob('raw/k')",
        "exists()",
        (
            "stat TransportError: raised StorageError: Cloud Storage: the network request to "
            "Google failed location='gs://example-bucket/raw/k' operation='stat' [cause=None, "
            "context=TransportError, suppressed=True]"
        ),
        "list_blobs('example-bucket', prefix='raw/p')",
        (
            "list TransportError: raised StorageError: Cloud Storage: the network request to "
            "Google failed location='gs://example-bucket/raw/p' operation='list' [cause=None, "
            "context=TransportError, suppressed=True]"
        ),
        (
            "bucket '': raised ValueError: bucket must be a non-empty string [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "bucket '  ': raised ValueError: bucket must be a non-empty string [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "bucket 5: raised ValueError: bucket must be a non-empty string [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "bucket None: raised ValueError: bucket must be a non-empty string [cause=None, "
            "context=None, suppressed=False]"
        ),
        "bucket('example-bucket')",
        (
            "a bad prefix: raised StorageKeyError: key must not contain traversal components "
            "[cause=None, context=None, suppressed=False]"
        ),
    ],
    "gcs_activation": [
        (
            "inactive None: raised GcpPolicyError: Cloud Storage is inactive: GCS_BUCKET is "
            "empty. A bucket requires billing, which is an owner decision "
            "(docs/google-cloud.md). [cause=None, context=None, suppressed=False]"
        ),
        (
            "inactive '': raised GcpPolicyError: Cloud Storage is inactive: GCS_BUCKET is "
            "empty. A bucket requires billing, which is an owner decision "
            "(docs/google-cloud.md). [cause=None, context=None, suppressed=False]"
        ),
        (
            "client_factory('example-project-1', AdcCredentials(credentials=<adc credentials>, "
            "kind=<CredentialKind.USER: 'user'>, quota_project='example-project-1'))"
        ),
        "bucket('example-bucket')",
        "active: returned <GcsBlobStore>",
        "the store: returned ('example-bucket', 'raw')",
        "import_module('google.cloud.storage')",
        "Client(project='example-project-1', credentials=<adc credentials>)",
        "default client: returned <Client>",
        "import_module('google.cloud.storage')",
        "Client(project='example-project-1', credentials=<adc credentials>)",
        (
            "open by default: raised AttributeError: 'Shown' object has no attribute 'bucket' "
            "[cause=None, context=None, suppressed=False]"
        ),
        "import_module('google.cloud.storage')",
        (
            "without the library: raised GcpError: open storage failed: google-cloud-storage "
            'is not installed (poetry install --extras gcs). {"error": "open storage failed: '
            'google-cloud-storage is not installed (poetry install --extras gcs).", '
            '"operation": "open storage", "category": "google-cloud-storage is not installed '
            '(poetry install --extras gcs)", "http_status": null, "reason": null} [cause=None, '
            "context=ModuleNotFoundError, suppressed=True]"
        ),
        "import_module('google.cloud.storage')",
        (
            "open without the library: raised GcpError: open storage failed: "
            'google-cloud-storage is not installed (poetry install --extras gcs). {"error": '
            '"open storage failed: google-cloud-storage is not installed (poetry install '
            '--extras gcs).", "operation": "open storage", "category": "google-cloud-storage '
            'is not installed (poetry install --extras gcs)", "http_status": null, "reason": '
            "null} [cause=None, context=ModuleNotFoundError, suppressed=True]"
        ),
    ],
    "pubsub_publish": [
        "publish('projects/example-project-1/topics/events', b'payload', dpl_key='a2V5')",
        "result(timeout=30.0)",
        "publish 'events' key=b'key': returned None",
        "publish('projects/example-project-1/topics/events', b'payload', dpl_key='_wBrZXk=')",
        "result(timeout=30.0)",
        "publish 'events' key=b'\\xff\\x00key': returned None",
        "publish('projects/example-project-1/topics/events', b'payload', dpl_key='')",
        "result(timeout=30.0)",
        "publish 'events' key=b'': returned None",
        "publish('projects/example-project-1/topics/events', b'no key')",
        "result(timeout=30.0)",
        "publish 'events' key=None: returned None",
        "publish('projects/example-project-1/topics/dpl-events', b'', dpl_key='-_8=')",
        "result(timeout=30.0)",
        "publish 'dpl-events' key=b'\\xfb\\xff': returned None",
        (
            "publish('projects/example-project-1/topics/a.b~c+d%e-f_g', "
            'b\'{"event_id":"e-1","value":1.5}\', dpl_key=\'ZS0x\')'
        ),
        "result(timeout=30.0)",
        "publish 'a.b~c+d%e-f_g' key=b'e-1': returned None",
        "publish('projects/example-project-1/topics/Events', <100 bytes>)",
        "result(timeout=30.0)",
        "publish 'Events' key=None: returned None",
        "publish('projects/example-project-1/topics/events', b'x')",
        "result(timeout=5)",
        "with a timeout: returned None",
        "publish('projects/example-project-1/topics/events', <10000000 bytes>)",
        "result(timeout=30.0)",
        "the limit: returned None",
        (
            "above the limit: raised GcpPolicyError: the message exceeds Pub/Sub's 10 MB data "
            "limit [cause=None, context=None, suppressed=False]"
        ),
        (
            "publish to 'goog-events': raised ValueError: Pub/Sub topic IDs must not start "
            "with 'goog' [cause=None, context=None, suppressed=False]"
        ),
        (
            "publish to 'GOOGLE': raised ValueError: Pub/Sub topic IDs must not start with "
            "'goog' [cause=None, context=None, suppressed=False]"
        ),
        (
            "publish to '1events': raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "publish to 'ab': raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "publish to 'has space': raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "publish to 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx: raised ValueError: invalid "
            "Pub/Sub topic ID [cause=None, context=None, suppressed=False]"
        ),
        (
            "publish to 'über': raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "publish to 5: raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "text value: raised TypeError: value and key must be bytes [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "text key: raised TypeError: value and key must be bytes [cause=None, "
            "context=None, suppressed=False]"
        ),
        (
            "bytearray value: raised TypeError: value and key must be bytes [cause=None, "
            "context=None, suppressed=False]"
        ),
        "constants: returned ('dpl_key', 10000000)",
    ],
    "pubsub_consume": [
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        "nothing: returned None",
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=2.5)"
        ),
        (
            "message 0: returned BrokerMessage(topic='events', partition=0, offset=4242, "
            "key=b'\\xff\\x00key', value=b'payload')"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=2.5)"
        ),
        (
            "message 1: returned BrokerMessage(topic='events', partition=0, offset=4243, "
            "key=None, value=b'no key')"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=2.5)"
        ),
        (
            "message 2: returned BrokerMessage(topic='events', partition=0, offset=4244, "
            "key=None, value=b'other attributes')"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=2.5)"
        ),
        (
            "message 3: returned BrokerMessage(topic='events', partition=0, offset=4245, "
            "key=b'', value=b'')"
        ),
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-4242-1']})"
        ),
        "acknowledge: returned None",
        (
            "acknowledge again: raised GcpPolicyError: the message was not pulled by this "
            "broker or is already acknowledged [cause=None, context=None, suppressed=False]"
        ),
        (
            "acknowledge an unknown message: raised GcpPolicyError: the message was not pulled "
            "by this broker or is already acknowledged [cause=None, context=None, "
            "suppressed=False]"
        ),
        (
            "acknowledge on another topic: raised GcpPolicyError: the message was not pulled "
            "by this broker or is already acknowledged [cause=None, context=None, "
            "suppressed=False]"
        ),
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-4243-2']})"
        ),
        "acknowledge message 1: returned None",
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-4244-3']})"
        ),
        "acknowledge message 2: returned None",
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-4245-4']})"
        ),
        "acknowledge message 3: returned None",
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "a non-numeric ID: raised GcpError: pubsub pull failed: the message ID is not "
            'numeric. {"error": "pubsub pull failed: the message ID is not numeric.", '
            '"operation": "pubsub pull", "category": "the message ID is not numeric", '
            '"http_status": null, "reason": null} [cause=None, context=None, suppressed=False]'
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "a malformed key 'abc': raised GcpError: pubsub pull failed: the message key "
            'attribute is malformed. {"error": "pubsub pull failed: the message key attribute '
            'is malformed.", "operation": "pubsub pull", "category": "the message key '
            'attribute is malformed", "http_status": null, "reason": null} [cause=None, '
            "context=Error, suppressed=True]"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "a malformed key 'ü': raised GcpError: pubsub pull failed: the message key "
            'attribute is malformed. {"error": "pubsub pull failed: the message key attribute '
            'is malformed.", "operation": "pubsub pull", "category": "the message key '
            'attribute is malformed", "http_status": null, "reason": null} [cause=None, '
            "context=ValueError, suppressed=True]"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "delivered: returned BrokerMessage(topic='events', partition=0, offset=4247, "
            "key=None, value=b'first')"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "redelivered: returned BrokerMessage(topic='events', partition=0, offset=4247, "
            "key=None, value=b'again')"
        ),
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-4247-9']})"
        ),
        "acknowledge the redelivery: returned None",
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.audit', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "another group: returned BrokerMessage(topic='events', partition=0, offset=1, "
            "key=None, value=b'audited')"
        ),
        (
            "consume 'events' 'bad group': raised ValueError: invalid Pub/Sub subscription ID "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "pull(request={'subscription': 'projects/example-project-1/subscriptions/events.', "
            "'max_messages': 1}, timeout=10.0)"
        ),
        "consume 'events' '': returned None",
        (
            "consume 'goog' 'g': raised ValueError: Pub/Sub topic IDs must not start with "
            "'goog' [cause=None, context=None, suppressed=False]"
        ),
        (
            "consume 'ev' 'g': raised ValueError: invalid Pub/Sub topic ID [cause=None, "
            "context=None, suppressed=False]"
        ),
    ],
    "pubsub_failures_and_close": [
        "publish('projects/example-project-1/topics/events', b'x')",
        (
            "publish refused: raised GcpError: pubsub publish failed: permission denied (HTTP "
            '403). {"error": "pubsub publish failed: permission denied (HTTP 403).", '
            '"operation": "pubsub publish", "category": "permission denied", "http_status": '
            '403, "reason": null} [cause=None, context=PermissionDenied, suppressed=True]'
        ),
        "publish('projects/example-project-1/topics/events', b'x')",
        "result(timeout=30.0)",
        (
            "publish timed out: raised GcpError: pubsub publish failed: the request timed out "
            '(HTTP 504). {"error": "pubsub publish failed: the request timed out (HTTP 504).", '
            '"operation": "pubsub publish", "category": "the request timed out", '
            '"http_status": 504, "reason": null} [cause=None, context=DeadlineExceeded, '
            "suppressed=True]"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        (
            "pull from a missing subscription: raised GcpError: pubsub pull failed: not found "
            '(HTTP 404). {"error": "pubsub pull failed: not found (HTTP 404).", "operation": '
            '"pubsub pull", "category": "not found", "http_status": 404, "reason": null} '
            "[cause=None, context=NotFound, suppressed=True]"
        ),
        (
            "pull(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'max_messages': 1}, "
            "timeout=10.0)"
        ),
        "pull: returned BrokerMessage(topic='events', partition=0, offset=1, key=None, value=b'x')",
        (
            "acknowledge(request={'subscription': "
            "'projects/example-project-1/subscriptions/events.ingest', 'ack_ids': "
            "['ack-1-1']})"
        ),
        (
            "acknowledge fails: raised GcpError: pubsub acknowledge failed: the request was "
            'rejected as invalid (HTTP 400). {"error": "pubsub acknowledge failed: the request '
            'was rejected as invalid (HTTP 400).", "operation": "pubsub acknowledge", '
            '"category": "the request was rejected as invalid", "http_status": 400, "reason": '
            "null} [cause=None, context=FailedPrecondition, suppressed=True]"
        ),
        (
            "acknowledge after the failure: raised GcpPolicyError: the message was not pulled "
            "by this broker or is already acknowledged [cause=None, context=None, "
            "suppressed=False]"
        ),
        "stop()",
        "close()",
        "close: returned None",
        "close again: returned None",
        (
            "publish after close: raised GcpPolicyError: the Pub/Sub broker is closed "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "consume after close: raised GcpPolicyError: the Pub/Sub broker is closed "
            "[cause=None, context=None, suppressed=False]"
        ),
        (
            "acknowledge after close: raised GcpPolicyError: the Pub/Sub broker is closed "
            "[cause=None, context=None, suppressed=False]"
        ),
        "stop()",
        (
            "stop fails: raised GcpError: pubsub close failed: the service is unavailable "
            '(HTTP 503). {"error": "pubsub close failed: the service is unavailable (HTTP '
            '503).", "operation": "pubsub close", "category": "the service is unavailable", '
            '"http_status": 503, "reason": null} [cause=None, context=ServiceUnavailable, '
            "suppressed=True]"
        ),
        "close after the failure: returned None",
        (
            "publish after the failure: raised GcpPolicyError: the Pub/Sub broker is closed "
            "[cause=None, context=None, suppressed=False]"
        ),
    ],
    "pubsub_activation": [
        (
            "inactive None: raised GcpPolicyError: Pub/Sub is inactive: PUBSUB_TOPIC is empty. "
            "Pub/Sub requires billing, which is an owner decision (docs/google-cloud.md); "
            "Kafka remains the event broker. [cause=None, context=None, suppressed=False]"
        ),
        (
            "inactive '': raised GcpPolicyError: Pub/Sub is inactive: PUBSUB_TOPIC is empty. "
            "Pub/Sub requires billing, which is an owner decision (docs/google-cloud.md); "
            "Kafka remains the event broker. [cause=None, context=None, suppressed=False]"
        ),
        (
            "clients_factory(AdcCredentials(credentials=<adc credentials>, "
            "kind=<CredentialKind.USER: 'user'>, quota_project='example-project-1'))"
        ),
        "active: returned <PubSubEventBroker>",
        "publish('projects/example-project-1/topics/events', b'x', dpl_key='aw==')",
        "result(timeout=30.0)",
        "publish: returned None",
        "import_module('google.cloud.pubsub_v1')",
        "PublisherClient(credentials=<adc credentials>)",
        "SubscriberClient(credentials=<adc credentials>)",
        "default clients: returned (<PublisherClient>, <SubscriberClient>)",
        "import_module('google.cloud.pubsub_v1')",
        "PublisherClient(credentials=<adc credentials>)",
        "SubscriberClient(credentials=<adc credentials>)",
        "open by default: returned <PubSubEventBroker>",
        "import_module('google.cloud.pubsub_v1')",
        (
            "without the library: raised GcpError: open pubsub failed: google-cloud-pubsub is "
            'not installed (poetry install --extras pubsub). {"error": "open pubsub failed: '
            'google-cloud-pubsub is not installed (poetry install --extras pubsub).", '
            '"operation": "open pubsub", "category": "google-cloud-pubsub is not installed '
            '(poetry install --extras pubsub)", "http_status": null, "reason": null} '
            "[cause=None, context=ModuleNotFoundError, suppressed=True]"
        ),
        "import_module('google.cloud.pubsub_v1')",
        (
            "open without the library: raised GcpError: open pubsub failed: "
            'google-cloud-pubsub is not installed (poetry install --extras pubsub). {"error": '
            '"open pubsub failed: google-cloud-pubsub is not installed (poetry install '
            '--extras pubsub).", "operation": "open pubsub", "category": "google-cloud-pubsub '
            'is not installed (poetry install --extras pubsub)", "http_status": null, '
            '"reason": null} [cause=None, context=ModuleNotFoundError, suppressed=True]'
        ),
    ],
}

BIGQUERY_API_FROZEN: list[Any] = [
    {
        "query": {
            "useQueryCache": False,
            "maximumBytesBilled": "10485760",
            "queryParameters": [
                {"parameterType": {"type": "INT64"}, "parameterValue": {"value": "7"}, "name": "n"},
                {
                    "parameterType": {"type": "STRING"},
                    "parameterValue": {"value": "x"},
                    "name": "s",
                },
                {
                    "parameterType": {"type": "BOOL"},
                    "parameterValue": {"value": "true"},
                    "name": "flag",
                },
            ],
            "parameterMode": "NAMED",
        },
        "dryRun": True,
        "labels": {"dpl": "data-platform-lab", "dpl-operation": "dry-run"},
    },
    {
        "query": {
            "useQueryCache": False,
            "maximumBytesBilled": "10485760",
            "queryParameters": [
                {"parameterType": {"type": "INT64"}, "parameterValue": {"value": "7"}, "name": "n"},
                {
                    "parameterType": {"type": "STRING"},
                    "parameterValue": {"value": "x"},
                    "name": "s",
                },
                {
                    "parameterType": {"type": "BOOL"},
                    "parameterValue": {"value": "true"},
                    "name": "flag",
                },
            ],
            "parameterMode": "NAMED",
        },
        "dryRun": False,
        "labels": {"dpl": "data-platform-lab", "dpl-operation": "explore-data"},
    },
    {
        "query": {
            "useQueryCache": False,
            "maximumBytesBilled": "1024",
            "queryParameters": [
                {"parameterType": {"type": "INT64"}, "parameterValue": {"value": "2"}},
                {"parameterType": {"type": "STRING"}, "parameterValue": {"value": "a"}},
            ],
            "parameterMode": "POSITIONAL",
        },
        "dryRun": True,
        "labels": {"dpl": "data-platform-lab", "dpl-operation": "dry-run"},
    },
    {
        "query": {
            "useQueryCache": False,
            "maximumBytesBilled": "1024",
            "queryParameters": [
                {"parameterType": {"type": "INT64"}, "parameterValue": {"value": "2"}},
                {"parameterType": {"type": "STRING"}, "parameterValue": {"value": "a"}},
            ],
            "parameterMode": "POSITIONAL",
        },
        "dryRun": False,
        "labels": {"dpl": "data-platform-lab", "dpl-operation": "query"},
    },
    {
        "load": {
            "sourceFormat": "PARQUET",
            "writeDisposition": "WRITE_EMPTY",
            "createDisposition": "CREATE_IF_NEEDED",
            "schema": {
                "fields": [
                    {"name": "id", "type": "INT64", "mode": "REQUIRED"},
                    {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                ]
            },
        },
        "labels": {"dpl": "data-platform-lab", "dpl-run": "r1"},
    },
]


def _frozen(actual: object, expected: object) -> None:
    """Equal, and equal as JSON (key order included)."""
    assert actual == expected
    assert json.dumps(actual) == json.dumps(expected)


@pytest.mark.parametrize("name", sorted(GOOGLE_FROZEN))
def test_google_calls_and_outcomes_are_frozen(name: str) -> None:
    _frozen(SCENARIOS[name](), GOOGLE_FROZEN[name])


def test_every_google_scenario_is_frozen() -> None:
    assert set(SCENARIOS) == set(GOOGLE_FROZEN)


def test_no_frozen_output_carries_a_raw_error_message() -> None:
    assert SECRET not in json.dumps(GOOGLE_FROZEN)


def test_bigquery_job_configurations_reach_the_api_unchanged() -> None:
    """With the ``bigquery`` extra, the real library serialises what the adapter built."""
    sdk = pytest.importorskip("google.cloud.bigquery")
    _frozen(bigquery_api_configurations(sdk), BIGQUERY_API_FROZEN)
