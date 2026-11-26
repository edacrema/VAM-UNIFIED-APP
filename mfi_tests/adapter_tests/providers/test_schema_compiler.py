"""Offline contract tests for the bounded JSON Schema compiler."""

import copy
import json

import pytest

from app.services.mfi_drafter.drafting import DraftOutput
from app.shared.infrastructure.providers.schema_compiler import (
    bounded_json_schema,
    schema_instruction_appendix,
    strip_markdown_json_fence,
)


def _walk_objects(node):
    if isinstance(node, dict):
        if node.get("type") == "object" or "properties" in node:
            yield node
        for value in node.values():
            yield from _walk_objects(value)
    elif isinstance(node, list):
        for item in node:
            yield from _walk_objects(item)


def test_draft_output_projects_to_strict_ref_free_schema():
    original = DraftOutput.model_json_schema()
    snapshot = copy.deepcopy(original)
    projected = bounded_json_schema(original)
    assert original == snapshot
    dumped = json.dumps(projected)
    assert "$ref" not in dumped
    assert "$defs" not in dumped
    assert '"oneOf"' not in dumped
    assert '"discriminator"' not in dumped
    assert '"const"' not in dumped
    assert '"maxItems": 1000' not in dumped

    for obj in _walk_objects(projected):
        assert obj["additionalProperties"] is False
        assert set(obj["required"]) == set(obj["properties"])

    assert "UUID" in projected["properties"]["unit_id"]["description"]
    assert "64-character" in projected["properties"]["analytical_constraints_sha256"]["description"]


def test_recursive_list_omits_optional_children_at_depth_three():
    schema = {
        "$defs": {
            "ListBlock": {
                "type": "object",
                "properties": {
                    "items": {
                        "type": "array",
                        "items": {"$ref": "#/$defs/ListItem"},
                    }
                },
                "required": ["items"],
            },
            "ListItem": {
                "type": "object",
                "properties": {
                    "text": {"type": "string"},
                    "children": {
                        "type": "array",
                        "default": [],
                        "items": {"$ref": "#/$defs/ListBlock"},
                    },
                },
                "required": ["text"],
            },
        },
        "$ref": "#/$defs/ListBlock",
    }
    projected = bounded_json_schema(schema)
    # Level 1 -> Level 2 -> Level 3 ListItem should omit optional children entirely.
    item1 = projected["properties"]["items"]["items"]
    assert "children" in item1["properties"]
    item2 = item1["properties"]["children"]["items"]["properties"]["items"]["items"]
    assert "children" in item2["properties"]
    item3 = item2["properties"]["children"]["items"]["properties"]["items"]["items"]
    assert "children" not in item3["properties"]
    assert "children" not in item3["required"]


def test_remote_schema_ref_rejected():
    with pytest.raises(ValueError, match="local response-schema"):
        bounded_json_schema({"$ref": "https://untrusted.invalid/schema.json"})


def test_schema_appendix_and_fence_stripping():
    appendix = schema_instruction_appendix(
        {"type": "object", "properties": {"ok": {"type": "boolean"}}}
    )
    assert "OUTPUT JSON CONTRACT" in appendix
    assert '"additionalProperties":false' in appendix
    assert strip_markdown_json_fence('```json\n{"ok": true}\n```') == '{"ok": true}'
    assert strip_markdown_json_fence('{"ok": true}') == '{"ok": true}'
