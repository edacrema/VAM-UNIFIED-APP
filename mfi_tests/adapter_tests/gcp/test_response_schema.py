import copy
import json

import pytest

from app.shared.infrastructure.gcp.response_schema import count_envelope, vertex_schema


def test_count_includes_original_request_and_actual_provider_grammar():
    request = {
        "instructions": "Complete instructions",
        "input_text": "Required evidence",
        "response_schema": {"type": "object", "properties": {"result": {"type": "string"}}},
        "max_output_tokens": 4096,
        "timeout_seconds": 60,
    }
    counted = json.loads(count_envelope(request))
    assert counted["request"] == request
    assert counted["provider_response_schema"] == vertex_schema(request["response_schema"])
    assert counted["schema_projection"] == "vertex-subset-v3"


def test_vertex_subset_keeps_fields_tags_nullable_and_literal_integer_ranges():
    original = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "type": {"type": "string", "const": "heading"},
            "level": {"type": "integer", "enum": [2, 3]},
            "date": {"anyOf": [{"type": "string", "format": "date"}, {"type": "null"}]},
            "text": {"type": "string", "maxLength": 1000},
        },
        "required": ["level", "text"],
    }
    preserved = copy.deepcopy(original)
    result = vertex_schema(original)
    assert original == preserved
    assert result["properties"]["type"]["enum"] == ["heading"]
    assert result["properties"]["level"] == {"type": "integer", "minimum": 2, "maximum": 3}
    assert result["properties"]["date"]["type"] == "string"
    assert result["properties"]["date"]["nullable"] is True
    assert "YYYY-MM-DD" in result["properties"]["date"]["description"]
    assert result["required"] == ["level", "text", "type", "date"]
    assert result["properties"]["text"] == {"type": "string"}


def test_recursive_arrays_are_bounded_at_three_levels():
    schema = {
        "$defs": {
            "List": {
                "type": "object",
                "properties": {
                    "children": {"type": "array", "items": {"$ref": "#/$defs/List"}},
                },
            }
        },
        "$ref": "#/$defs/List",
    }
    result = vertex_schema(schema)
    third = result["properties"]["children"]["items"]["properties"]["children"]["items"]
    assert third["properties"]["children"] == {
        "type": "array",
        "items": {"type": "string"},
        "maxItems": 0,
    }


def test_remote_schema_references_fail_before_network():
    with pytest.raises(ValueError):
        vertex_schema({"$ref": "https://untrusted.invalid/schema"})


def test_large_array_limits_stay_in_validation_without_expanding_provider_grammar():
    from uuid import uuid4

    from pydantic import ValidationError

    from app.services.mfi_drafter.context_schemas import ContextOutput

    original = ContextOutput.model_json_schema()
    preserved = copy.deepcopy(original)
    native = vertex_schema(original)
    assert original == preserved
    assert original["properties"]["findings"]["maxItems"] == 100
    assert "maxItems" not in native["properties"]["findings"]
    finding = {
        "finding_id": str(uuid4()),
        "statement": "A supported finding.",
        "source_ids": [str(uuid4())],
        "assessment_period": {"start": "2026-06-10", "end": "2026-07-04"},
        "geographic_scope": "Haiti",
        "relevance_reason": "Assessment context.",
        "evidence_role": "direct_fact",
    }
    assert len(ContextOutput.model_validate({"findings": [finding] * 100}).findings) == 100
    with pytest.raises(ValidationError) as caught:
        ContextOutput.model_validate({"findings": [finding] * 101})
    assert any(
        error["type"] == "too_long" and error["loc"] == ("findings",)
        for error in caught.value.errors()
    )


def test_empty_only_arrays_remain_enforced_in_provider_grammar():
    native = vertex_schema({"type": "array", "items": {"type": "string"}, "maxItems": 0})
    assert native["maxItems"] == 0


def test_nonempty_lists_remain_nonempty_and_optional_children_have_empty_guidance():
    result = vertex_schema(
        {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "properties": {
                    "children": {"type": "array", "default": [], "items": {"type": "string"}}
                },
            },
        }
    )
    assert result["minItems"] == 1
    assert "empty array" in result["items"]["properties"]["children"]["description"]
