"""The MotherDuck account behind a token: read in a hybrid session, matched and gated by plan.

An in-memory DuckDB database stands in for MotherDuck: ``md_user_info()`` is a table macro, so
the account is read with the statement a hybrid session sends. No test needs a token or network
access, and every name is a neutral example.
"""

from __future__ import annotations

from typing import Any

import pytest
from data_platform_core.errors import Rejected

from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy
from data_platform_connectors.analytical.motherduck.account import (
    LITE_PLANS,
    Account,
    read_account,
    require_account,
)

ORGANIZATION = "example_user's Organization"
USER = "example_user"
REGION = "example-region-1"


def _account(plan: str = "lite") -> Account:
    return Account(ORGANIZATION, USER, plan, REGION)


def _never() -> Any:
    raise AssertionError("the connector must not be called")


def _service(plan: str) -> Any:
    """A connector to a database whose ``md_user_info()`` reports the example account."""
    duckdb = pytest.importorskip("duckdb")

    organization = ORGANIZATION.replace("'", "''")

    def connect() -> Any:
        connection = duckdb.connect(":memory:")
        connection.execute(
            "CREATE MACRO md_user_info() AS TABLE SELECT 'u-1' AS user_id, "
            f"'{USER}' AS username, 'o-1' AS org_id, '{organization}' AS org_name, "
            f"'{plan}' AS org_type, '{REGION}' AS region"
        )
        return connection

    return connect


def test_lite_plans() -> None:
    assert frozenset({"lite", "free"}) == LITE_PLANS


def test_the_account_is_read_in_a_hybrid_session() -> None:
    with AnalyticalEngine(Policy.HYBRID, _service("free")) as engine:
        assert read_account(engine) == Account(ORGANIZATION, USER, "free", REGION)


@pytest.mark.parametrize("policy", [Policy.LOCAL, Policy.REMOTE])
def test_other_sessions_are_refused_before_connecting(policy: Policy) -> None:
    with pytest.raises(ValueError, match=r"md_user_info\(\) needs a hybrid session"):
        read_account(AnalyticalEngine(policy, _never))


@pytest.mark.parametrize(
    ("configured", "match"),
    [
        (None, "not-configured"),
        (ORGANIZATION, "organization-name"),
        (USER, "user-name"),
        ("Example_User", "mismatch"),
        ("another_org", "mismatch"),
    ],
)
def test_the_configured_organization_may_name_the_organization_or_the_user(
    configured: str | None, match: str
) -> None:
    account = _account()
    assert account.organization_match(configured) == match
    assert account.describe(configured) == {
        "organization_match": match,
        "plan": "lite",
        "plan_is_lite": True,
        "region": REGION,
    }


def test_the_description_names_neither_the_user_nor_the_organization() -> None:
    shown = repr(_account().describe(ORGANIZATION))
    assert USER not in shown and ORGANIZATION not in shown


@pytest.mark.parametrize("writes", [False, True])
def test_a_token_for_another_account_is_refused(writes: bool) -> None:
    with pytest.raises(Rejected, match="MOTHERDUCK_ORGANIZATION does not name"):
        require_account(_account(), "another_org", writes=writes)


@pytest.mark.parametrize("plan", ["lite", "free"])
@pytest.mark.parametrize("configured", [None, ORGANIZATION, USER])
def test_lite_plans_accept_reads_and_hosted_writes(plan: str, configured: str | None) -> None:
    for writes in (False, True):
        require_account(_account(plan), configured, writes=writes)


@pytest.mark.parametrize("plan", ["free_trial", "business", "Lite", ""])
def test_hosted_writes_are_refused_on_any_other_plan(plan: str) -> None:
    require_account(_account(plan), USER, writes=False)
    with pytest.raises(Rejected) as error:
        require_account(_account(plan), USER, writes=True)
    assert str(error.value) == (
        f"The organisation reports plan '{plan}', not Lite; hosted writes are refused."
    )


def test_the_plan_gate_reads_the_service_account() -> None:
    with AnalyticalEngine(Policy.HYBRID, _service("business")) as engine:
        account = read_account(engine)
    require_account(account, ORGANIZATION, writes=False)
    with pytest.raises(Rejected, match="plan 'business'"):
        require_account(account, ORGANIZATION, writes=True)
