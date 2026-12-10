"""The FastAPI application: unified VAM host plus standalone MFI factory.

HTTP clients reach the unified host through `main.py` (`uvicorn main:app`); MFI
standalone tooling and isolated `mfi_tests` reach `create_app` without importing
or initializing sibling drafter resources.
"""
import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.bootstrap import bootstrap
from app.mfi_host import configure_optional_market_bulletin, configure_optional_mfi
from app.services.mfi_drafter.http import (
    DESCRIPTION,
    TITLE,
    VERSION,
    MfiHttpConfig,
    canonical_openapi,
    configure_cors,
    create_mfi_app,
    install_documentation,
    mount_mfi,
)
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.seasonal_outlook.router import router as seasonal_outlook_router
from app.shared.infrastructure.config import Settings


def create_app(
    settings: Settings | None = None, dependencies: MfiRuntime | None = None
) -> FastAPI:
    """Standalone MFI factory preserved for isolated MFI tests and local harness."""
    application = bootstrap(settings, dependencies)
    service = create_mfi_app(
        application.dependencies, MfiHttpConfig(application.settings.mode, None)
    )
    standalone = FastAPI(title=TITLE, version=VERSION, description=DESCRIPTION, openapi_url=None)
    standalone.state.settings = application.settings
    standalone.state.mfi_http = service
    configure_cors(standalone, application.settings.frontend_origin)

    def openapi():
        if standalone.openapi_schema is None:
            standalone.openapi_schema = canonical_openapi(service)
        return standalone.openapi_schema

    standalone.openapi = openapi
    install_documentation(standalone)
    mount_mfi(standalone, service)
    return standalone


_fastapi_root_path = (os.getenv("FASTAPI_ROOT_PATH") or "").strip()

app = FastAPI(
    title="VAM LLM Report Drafting API",
    description="Backend API for WFP market and food security report drafting",
    version="1.0.0",
    root_path=_fastapi_root_path or "",
)


def _get_cors_allow_origins() -> list[str]:
    raw = (os.getenv("CORS_ALLOW_ORIGINS") or os.getenv("ALLOW_ORIGINS") or "").strip()
    if not raw:
        return ["*"]
    if raw == "*":
        return ["*"]
    return [o.strip() for o in raw.split(",") if o.strip()]


_cors_allow_origins = _get_cors_allow_origins()
_cors_allow_credentials = _cors_allow_origins != ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_allow_origins,
    allow_credentials=_cors_allow_credentials,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(seasonal_outlook_router, prefix="/seasonal-outlook", tags=["Seasonal Outlook"])


@app.get("/")
def root():
    return {
        "status": "ok",
        "services": [
            {
                "id": "market-monitor",
                "name": "Market Bulletin Human Review",
                "endpoint": "/api/v1/market-bulletin/sessions",
            },
            {
                "id": "mfi-drafter",
                "name": "MFI Human Review",
                "endpoint": "/api/v1/mfi/sessions",
            },
            {
                "id": "seasonal-outlook",
                "name": "Seasonal Outlook Drafter",
                "endpoint": "/seasonal-outlook/info",
            },
        ],
    }


@app.get("/health")
def health():
    return {"status": "healthy"}


configure_optional_mfi(app, None)
configure_optional_market_bulletin(app, None)
