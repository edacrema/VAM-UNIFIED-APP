"""Explicit controlled P07 model, usable in actual worker/API processes."""

import json
import os
from pathlib import Path

from controlled_model import ControlledModel

from app.shared.llm.structured import ModelFailure, serialized_request
from app.shared.llm.structured_types import ModelResponse


class DraftModel(ControlledModel):
    def generate(self, request):
        self.requests.append(request)
        payload = json.loads(request.input_text)
        if self.root:
            path = Path(self.root) / "draft-model-calls.jsonl"
            with path.open("a", encoding="utf-8") as log:
                log.write(serialized_request(request) + "\n")
                log.flush()
                os.fsync(log.fileno())
        mode = self.modes[min(len(self.requests) - 1, len(self.modes) - 1)]
        if self.before_return:
            self.before_return()
        if mode == "timeout":
            raise TimeoutError("controlled")
        if mode == "authorization":
            raise ModelFailure("model_authorization_failed")
        document = {
            "blocks": [
                {
                    "type": "paragraph",
                    "content": [
                        {
                            "type": "text",
                            "text": "Controlled draft for "
                            + payload["unit"]["title"]
                            + ". Analyst review required.",
                        }
                    ],
                }
            ]
        }
        if payload["citations"]:
            document["blocks"][0]["content"].append(
                {"type": "citation", "source_id": payload["citations"][0]["source_id"]}
            )
        output = {
            "unit_id": payload["unit"]["unit_id"],
            "document": document,
            "analytical_constraints_sha256": payload["analytical_constraints_sha256"],
        }
        if mode == "invalid":
            output["unit_id"] = "00000000-0000-4000-8000-000000000000"
        return ModelResponse(
            text=json.dumps(output),
            finish_reason="stop",
            input_tokens=100,
            output_tokens=100,
            latency_ms=1,
        )
