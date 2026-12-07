"""The MotherDuck account behind the token: organisation, plan and region.

``md_user_info()`` is refused in SaaS mode, so it is read through a hybrid session. Only
the organisation match, the plan and the region are reported; user and organisation IDs
are never read.

MotherDuck documents ``org_type`` values such as ``free_trial``, ``lite`` and ``business``;
a Lite organisation has also been observed to report ``free``. Hosted writes (capability
probes and publications) are refused on any other plan, so an upgraded or trial
organisation is noticed before it is used: the lab's spending limit is $0.
"""

from __future__ import annotations

from dataclasses import dataclass

from data_platform_core.errors import Rejected

from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy

LITE_PLANS = frozenset({"lite", "free"})


@dataclass(frozen=True, slots=True)
class Account:
    organization_name: str
    user_name: str
    plan: str
    region: str

    def organization_match(self, configured: str | None) -> str:
        """How ``MOTHERDUCK_ORGANIZATION`` matches the token's account.

        MotherDuck names a personal organisation after its user ("<user>'s Organization"),
        so the configured value may be either the organisation's name or the user name.
        """
        if configured is None:
            return "not-configured"
        if configured == self.organization_name:
            return "organization-name"
        if configured == self.user_name:
            return "user-name"
        return "mismatch"

    def describe(self, configured: str | None) -> dict[str, object]:
        return {
            "organization_match": self.organization_match(configured),
            "plan": self.plan,
            "plan_is_lite": self.plan in LITE_PLANS,
            "region": self.region,
        }


def read_account(engine: AnalyticalEngine) -> Account:
    """Read the account through a hybrid session (SaaS mode refuses ``md_user_info()``)."""
    if engine.policy is not Policy.HYBRID:
        raise ValueError("md_user_info() needs a hybrid session.")
    (row,) = engine.query("SELECT org_name, username, org_type, region FROM md_user_info()").rows
    name, user, plan, region = (str(value) for value in row)
    return Account(name, user, plan, region)


def require_account(account: Account, configured: str | None, *, writes: bool) -> None:
    """Refuse a token for another account, and hosted writes on any plan but Lite."""
    if account.organization_match(configured) == "mismatch":
        raise Rejected(
            "The token belongs to an account that MOTHERDUCK_ORGANIZATION does not name."
        )
    if writes and account.plan not in LITE_PLANS:
        raise Rejected(
            f"The organisation reports plan '{account.plan}', not Lite; hosted writes are refused."
        )
