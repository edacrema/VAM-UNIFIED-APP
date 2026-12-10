"""FastAPI serves Market Monitor in the report language."""
import io

from docx import Document
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.services.market_monitor import router as mm_router
from app.services.market_monitor.i18n import t
from app.shared.runs import report_runs


def _legacy_market_client() -> TestClient:
    host = FastAPI()
    host.include_router(mm_router.router, prefix="/market-monitor")
    return TestClient(host)


def test_info_advertises_language():
    api = _legacy_market_client().get("/market-monitor/info").json()
    assert "language" in [item["name"] for item in api["inputs"]]


def test_async_run_records_the_language_and_translates_live_titles(monkeypatch, immediate_launch):
    def fake_run_report_generation(*, country, time_period, on_step, **_kwargs):
        on_step("data_agent", {"databridges_rows": [{"Country": country, "Commodity": "Maize", "Price": 1.0}]})
        on_step("news_retrieval", {"retriever_traces": [], "seerist_documents": [], "reliefweb_documents": []})
        return {"country": country, "time_period": time_period, "report_draft_sections": {}, "warnings": []}

    monkeypatch.setattr(mm_router, "run_report_generation", fake_run_report_generation)
    response = _legacy_market_client().post(
        "/market-monitor/generate-async",
        json={
            "country": "South Sudan",
            "time_period": "2025-01",
            "language": "fr",
            "commodity_list": ["Maize"],
            "admin1_list": [],
            "currency_code": "SSP",
            "enabled_modules": [],
            "use_mock_data": True,
        },
    )

    run = report_runs.get_run(response.json()["run_id"])
    assert run.status == "completed"
    assert run.metadata["language"] == "fr"
    assert run.metadata["language_source"] == "explicit"
    live = run.metadata["live_outputs"]
    for section, key in (
        ("databridges", "live.price_data.title"),
        ("seerist", "live.seerist.title"),
        ("reliefweb", "live.reliefweb.title"),
    ):
        assert live[section]["title"] == t("fr", key)
    assert t("fr", "live.price_data.title") != t("en", "live.price_data.title")


def test_docx_export_uses_the_report_language():
    from zipfile import ZipFile

    report_runs.create_run("run_es", service="market-monitor")
    report_runs.set_run_completed(
        "run_es",
        result={
            "country": "Colombia",
            "time_period": "2025-01",
            "language": "es",
            "report_draft_sections": {"HIGHLIGHTS": "Texto citado [S1]."},
            "visualizations": {},
            "document_references": [
                {
                    "label": "S1",
                    "provider": "reliefweb",
                    "source": "WFP",
                    "published_date": "2025-01-10",
                    "title": "Informe",
                    "url": "https://example.org/informe",
                },
                {
                    "label": "S2",
                    "provider": "seerist",
                    "source": "Seerist",
                    "published_date": "2025-01-15",
                    "title": "No citado",
                    "url": "https://app.seerist.com/content/uncited-2",
                },
            ],
        },
    )

    response = _legacy_market_client().post("/market-monitor/export-docx/run_es", json={})

    assert response.status_code == 200
    paragraphs = [p.text for p in Document(io.BytesIO(response.content)).paragraphs]
    assert t("es", "section.REFERENCES") in paragraphs
    assert t("es", "section.REFERENCES") != t("en", "section.REFERENCES")
    full_text = "\n".join(paragraphs)
    assert "[S1] Informe — WFP (2025)" in full_text
    assert "No citado" not in full_text
    with ZipFile(io.BytesIO(response.content)) as archive:
        rels = archive.read("word/_rels/document.xml.rels").decode("utf-8")
    assert "https://example.org/informe" in rels
    assert "uncited-2" not in rels
