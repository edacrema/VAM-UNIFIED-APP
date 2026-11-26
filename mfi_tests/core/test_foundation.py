import importlib.util

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.shared.infrastructure.config import Settings
from scripts.check_architecture import check, inspect_frontend, inspect_python


@pytest.mark.parametrize("value", [None, "", "1", "0", "yes", "TRUE", "false "])
def test_mode_is_explicit(value):
    with pytest.raises(ValueError, match="LOCAL_MODE"):
        Settings.from_environment({} if value is None else {"LOCAL_MODE": value})


def test_cloud_mode_never_falls_back():
    settings = Settings.from_environment({"LOCAL_MODE": "false"})
    assert settings.mode == "gcp"
    with pytest.raises(RuntimeError, match="P13"):
        create_app(settings)


def test_health_and_cors_without_provider_sdks(tmp_path):
    import sys

    before_vendor = {
        name
        for name in sys.modules
        if name == "google" or name.startswith(("google.", "vertexai"))
    }
    with TestClient(
        create_app(
            Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(tmp_path)})
        )
    ) as client:
        response = client.get("/api/v1/health", headers={"Origin": "http://127.0.0.1:5173"})
        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"
        assert response.json()["report_generation_available"] is False
        assert response.json()["durable_persistence_available"] is True
    after_vendor = {
        name
        for name in sys.modules
        if name == "google" or name.startswith(("google.", "vertexai"))
    }
    assert after_vendor == before_vendor


@pytest.mark.parametrize(
    "path,source",
    [
        ("backend/app/services/mfi_drafter/nodes/draft.py", "import google.genai"),
        ("backend/app/shared/neutral.py", "from app.services.mfi_drafter import schemas"),
        ("backend/app/shared/neutral.py", "import streamlit as st"),
        ("backend/app/services/mfi_drafter/nodes/draft.py", "provider.generate(request)"),
        ("backend/app/shared/neutral.py", "__import__('google.cloud.storage')"),
        ("backend/app/shared/infrastructure/config.py", "project = env['GOOGLE_CLOUD_PROJECT']"),
    ],
)
def test_deliberate_forbidden_code_is_detected(path, source):
    assert inspect_python(path, source)


def test_frontend_provider_guard_and_clean_tree():
    assert inspect_frontend('import { GoogleGenAI } from "@google/genai"')
    assert inspect_frontend('fetch("https://api.reliefweb.int/v1/reports")')
    assert inspect_frontend("const key = import.meta.env.VITE_GEMINI_API_KEY")
    assert not inspect_frontend('const sourceLabel = "Google";')
    assert check() == []
