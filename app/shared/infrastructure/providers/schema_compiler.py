"""Bounded JSON Schema projection for strict OpenAI-compatible and Bedrock engines.

Original application Pydantic schemas remain authoritative for fingerprints, budgets and
domain validation. This compiler expands local $defs references, bounds recursive
definitions (e.g., three-level CanonicalDocument lists), requires all object properties,
forbids extra keys, and converts unsupported keywords into concise guidance.
"""

from __future__ import annotations

import json
import re
from typing import Any

OPENAI_STRICT_SCHEMA_VERSION = "openai-strict-v1"
JSON_OBJECT_SCHEMA_VERSION = "json-object-prompt-v1"
PROMPT_JSON_SCHEMA_VERSION = "prompt-json-v1"
BEDROCK_CONVERSE_SCHEMA_VERSION = "bedrock-converse-schema-v1"
BEDROCK_TOOL_SCHEMA_VERSION = "bedrock-tool-v1"

_SHA256_PATTERN = "^[0-9a-f]{64}$"
_FENCE_PATTERN = re.compile(r"^\s*```(?:json)?\s*\n?(.*?)\n?\s*```\s*$", re.IGNORECASE | re.DOTALL)


def _append_guidance(base: str | None, addition: str) -> str:
    if not base:
        return addition
    if addition in base:
        return base
    return f"{base.strip()} {addition}".strip()


def bounded_json_schema(
    schema: dict[str, Any],
    *,
    max_recursion_depth: int = 3,
    omit_deep_recursive_properties: bool = True,
) -> dict[str, Any]:
    """Project a Pydantic JSON Schema into a $ref-free strict-mode JSON Schema subset."""
    if not isinstance(schema, dict):
        raise ValueError("Response schema must be a JSON object")
    definitions = schema.get("$defs", {})
    if not isinstance(definitions, dict):
        raise ValueError("Schema $defs must be a JSON object")

    def _is_deep_recursive_array(node: dict[str, Any], references: tuple[str, ...]) -> bool:
        if node.get("type") != "array":
            return False
        items = node.get("items")
        if not isinstance(items, dict):
            return False
        ref = items.get("$ref")
        if not isinstance(ref, str) or not ref.startswith("#/$defs/"):
            return False
        name = ref.removeprefix("#/$defs/")
        return references.count(name) >= max_recursion_depth

    def convert(node: dict[str, Any], references: tuple[str, ...] = ()) -> dict[str, Any]:
        if "$ref" in node:
            reference = node["$ref"]
            if not isinstance(reference, str) or not reference.startswith("#/$defs/"):
                raise ValueError("Only local response-schema references are supported")
            name = reference.removeprefix("#/$defs/")
            if name not in definitions:
                raise ValueError(f"Unknown local response-schema reference: {name}")
            if references.count(name) >= max_recursion_depth:
                raise ValueError("Unbounded recursive scalar response schema")
            return convert(definitions[name], (*references, name))

        result: dict[str, Any] = {}
        for key in ("type", "description", "enum", "minimum", "maximum"):
            if key in node:
                result[key] = node[key]

        if "const" in node:
            result["enum"] = [node["const"]]

        fmt = node.get("format")
        if isinstance(fmt, str):
            guidance = {
                "uuid": (
                    "Use a valid UUID string in 8-4-4-4-12 hexadecimal form. "
                    "Never use labels such as S1 or f_1."
                ),
                "date": "Use an ISO calendar date in YYYY-MM-DD form.",
                "date-time": "Use an ISO date-time string.",
            }.get(fmt, f"String format: {fmt}.")
            result["description"] = _append_guidance(result.get("description"), guidance)

        if node.get("pattern") == _SHA256_PATTERN:
            result["description"] = _append_guidance(
                result.get("description"),
                "Copy the exact 64-character lowercase hexadecimal SHA-256 string from the input.",
            )

        alternatives = node.get("anyOf", node.get("oneOf"))
        if alternatives:
            result["anyOf"] = [convert(choice, references) for choice in alternatives]

        if "properties" in node:
            raw_required = set(node.get("required", ()))
            compiled_properties: dict[str, Any] = {}
            for prop_name, prop_schema in node["properties"].items():
                if (
                    omit_deep_recursive_properties
                    and prop_name not in raw_required
                    and isinstance(prop_schema, dict)
                    and _is_deep_recursive_array(prop_schema, references)
                ):
                    continue
                compiled_properties[prop_name] = convert(prop_schema, references)
            result["type"] = "object"
            result["properties"] = compiled_properties
            result["required"] = list(
                dict.fromkeys(
                    [
                        *(name for name in node.get("required", ()) if name in compiled_properties),
                        *compiled_properties,
                    ]
                )
            )
            result["additionalProperties"] = False

        if "items" in node:
            item = node["items"]
            if isinstance(item, dict) and _is_deep_recursive_array(node, references):
                result["items"] = {"type": "string"}
                result["maxItems"] = 0
            else:
                result["items"] = convert(item, references)
            if node.get("default") == []:
                result["description"] = _append_guidance(
                    result.get("description"),
                    "Use an empty array when there are no values; do not add placeholder objects.",
                )

        if node.get("maxItems") == 0:
            result["maxItems"] = 0

        return result

    return convert(schema)


def schema_instruction_appendix(schema: dict[str, Any]) -> str:
    """Compact deterministic schema reminder for explicit json_object / prompt_json modes."""
    projected = bounded_json_schema(schema)
    serialized = json.dumps(projected, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (
        "\n\nOUTPUT JSON CONTRACT (strictly required): Return ONLY one valid JSON object "
        "conforming to the following JSON Schema, with no surrounding prose or markdown fences:\n"
        + serialized
    )


def strip_markdown_json_fence(text: str) -> str:
    """Remove an outer markdown JSON code fence without modifying inner JSON text."""
    match = _FENCE_PATTERN.match(text)
    if match:
        return match.group(1).strip()
    return text.strip()
