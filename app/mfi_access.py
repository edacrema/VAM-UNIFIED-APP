"""Explicit product access policies; machine OIDC remains a separate boundary."""

from dataclasses import dataclass
from typing import Protocol

from starlette.responses import JSONResponse

from app.shared.infrastructure.env import service_env


@dataclass(frozen=True)
class AccessDecision:
    allowed: bool
    principal: str | None = None
    status: int = 403


class AccessPolicy(Protocol):
    async def authorize(self, scope: dict) -> AccessDecision:
        """Decide access for every MFI HTTP request under the selected policy."""
        ...


class DenyAll:
    async def authorize(self, scope):
        return AccessDecision(False)


class PublicShared:
    """Approved shared test workspace, with no individual identity or ownership."""

    async def authorize(self, scope):
        # This identifies the shared workspace, never a verified human.
        # Headers and cookies cannot select a different principal or permission.
        return AccessDecision(True, principal="public:shared-workspace")


def configured_policy(environment, *, env_prefix: str = "MFI"):
    policies = {"deny-all-v1": DenyAll, "public-shared-v1": PublicShared}
    name = service_env(environment, env_prefix, "ACCESS_POLICY") or None
    if name not in policies:
        raise ValueError(f"An explicit reviewed {env_prefix} access policy is required")
    return policies[name]()


class AccessBoundary:
    def __init__(
        self,
        app,
        *,
        policy,
        service_label: str = "MFI",
        scope_key: str = "mfi_principal",
    ):
        self.app, self.policy = app, policy
        self.service_label = service_label
        self.scope_key = scope_key

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        try:
            decision = await self.policy.authorize(scope)
        except Exception:
            decision = AccessDecision(False, status=503)
        if not decision.allowed or not decision.principal:
            status = decision.status if decision.status in {401, 403, 503} else 403
            response = JSONResponse(
                {
                    "error": {
                        "code": "access_unavailable" if status == 503 else "access_denied",
                        "message": f"{self.service_label} access is not authorized",
                        "retryable": status == 503,
                    }
                },
                status_code=status,
            )
            return await response(scope, receive, send)
        # The selected policy supplies this label; public mode does not identify a human.
        scope = dict(scope, **{self.scope_key: decision.principal})
        return await self.app(scope, receive, send)
