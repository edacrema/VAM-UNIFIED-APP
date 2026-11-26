import copy
import json

import pytest
from pydantic import ValidationError

from app.services.mfi_drafter.context_schemas import ContextOutput
from app.services.mfi_drafter.drafting import DraftOutput
from app.services.mfi_drafter.schemas import ModelSettingsSnapshot
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.infrastructure.developer.response_schema import count_envelope, developer_schema


@pytest.mark.parametrize(
    "schema", [ContextOutput.model_json_schema(), DraftOutput.model_json_schema()]
)
def test_original_schema_and_full_count_are_preserved(schema):
    original = copy.deepcopy(schema)
    projected = developer_schema(schema)
    request = {
        "instructions": "Instructions",
        "input_text": "Complete evidence",
        "response_schema": schema,
    }
    envelope = json.loads(count_envelope(request))
    assert schema == original and envelope["request"] == request
    assert envelope["provider_response_schema"] == projected
    assert envelope["schema_projection"] == "gemini-json-bounded-v1"
    assert "$ref" not in json.dumps(projected) and "nullable" not in json.dumps(projected)


def test_json_schema_required_null_enum_formats_and_empty_arrays():
    original = {
        "type": "object",
        "properties": {
            "empty": {"type": "array", "items": {"type": "string"}, "maxItems": 0},
            "id": {"type": "string", "format": "uuid"},
            "date": {"anyOf": [{"type": "string", "format": "date"}, {"type": "null"}]},
            "tag": {"type": "string", "const": "list"},
            "level": {"type": "integer", "enum": [2, 3]},
            "values": {
                "type": "array",
                "items": {"type": "string"},
                "minItems": 1,
                "maxItems": 1000,
            },
        },
    }
    result = developer_schema(original)
    fields = result["properties"]
    assert fields["empty"]["maxItems"] == 0
    assert "UUID" in fields["id"]["description"]
    assert fields["date"]["anyOf"] == original["properties"]["date"]["anyOf"]
    assert fields["tag"]["enum"] == ["list"] and fields["level"]["enum"] == [2, 3]
    assert "maxItems" not in fields["values"] and fields["values"]["minItems"] == 1
    assert result["required"] == list(fields) and result["additionalProperties"] is False


def test_recursive_lists_and_final_application_limits():
    schema = {
        "$defs": {
            "List": {
                "type": "object",
                "properties": {"children": {"type": "array", "items": {"$ref": "#/$defs/List"}}},
            }
        },
        "$ref": "#/$defs/List",
    }
    result = developer_schema(schema)
    for _ in range(2):
        result = result["properties"]["children"]["items"]
    assert result["properties"]["children"]["maxItems"] == 0
    with pytest.raises(ValueError):
        developer_schema({"$ref": "https://untrusted.invalid/schema"})
    # Full domain validation still rejects a fourth nested list and overlong arrays.
    child = {"type": "list", "ordered": False, "items": [{"content": []}]}
    for _ in range(3):
        child = {"type": "list", "ordered": False, "items": [{"content": [], "children": [child]}]}
    with pytest.raises(ValidationError, match="three levels"):
        CanonicalDocument.model_validate({"blocks": [child]})
    with pytest.raises(ValidationError):
        ContextOutput.model_validate({"findings": [{}] * 101})


def test_legacy_settings_never_claim_developer_provenance():
    old = {
        "profile": "mfi_draft",
        "provider_version": "google-genai/1.75.0",
        "model_id": "gemini-3.1-pro-preview",
        "temperature": 1,
        "max_output_tokens": 4096,
        "location": "global",
        "response_schema_version": "vertex-subset-v3",
    }
    result = ModelSettingsSnapshot.model_validate(old)
    assert result.api_backend is None and result.api_version is None
    assert result.location == "global" and old.get("api_backend") is None
