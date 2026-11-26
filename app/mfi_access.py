"""Explicit product access policies; machine OIDC remains a separate boundary."""

from dataclasses import dataclass
from typing import Protocol

from starlette.responses import JSONResponse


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


def configured_policy(environment):
    policies = {"deny-all-v1": DenyAll, "public-shared-v1": PublicShared}
    name = environment.get("MFI_ACCESS_POLICY")
    if name not in policies:
        raise ValueError("An explicit reviewed MFI access policy is required")
    return policies[name]()


class AccessBoundary:
    def __init__(self, app, *, policy):
        self.app, self.policy = app, policy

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
                        "message": "MFI access is not authorized",
                        "retryable": status == 503,
                    }
                },
                status_code=status,
            )
            return await response(scope, receive, send)
        # The selected policy supplies this label; public mode does not identify a human.
        scope = dict(scope, mfi_principal=decision.principal)
        return await self.app(scope, receive, send)
