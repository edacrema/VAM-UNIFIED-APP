from uuid import uuid4

from fastapi.testclient import TestClient
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes

from app.api import create_app
from app.bootstrap import compose
from app.services.mfi_drafter import data_loader
from app.services.mfi_drafter.preparation_service import read_json
from app.shared.infrastructure.config import Settings


def test_csv_validation_retains_one_loaded_assessment_without_starting_work(tmp_path, monkeypatch):
    settings = Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(tmp_path)})
    deps = compose(settings)
    load = data_loader.load_mfi_from_dataframe
    loaded_assessments = []

    def capture(*args, **kwargs):
        loaded = load(*args, **kwargs)
        loaded_assessments.append(loaded)
        return loaded

    monkeypatch.setattr(data_loader, "load_mfi_from_dataframe", capture)
    content = build_csv_bytes(SyntheticSpec(market_count=2))
    with TestClient(create_app(settings, deps)) as client:
        response = client.post(
            "/api/v1/mfi/validate-csv",
            data={"request_id": str(uuid4())},
            files={"file": ("assessment.csv", content, "text/csv")},
        )
        assert response.status_code == 200
        preview = response.json()
        assert preview["valid"] and preview["assessed_market_count"] == 2
        # One complete semantic pass supplies both preview and durable preparation.
        assert len(loaded_assessments) == 1
        retained = deps.repository.read("validated_inputs", preview["validation_id"])
        assert read_json(deps.artifacts, retained["loaded"]) == loaded_assessments[0]
        assert client.get("/api/v1/mfi/sessions").json()["sessions"] == []
