"""Bounded JSON Schema for Developer API response_json_schema (SDK 1.75.0).

Keep the original application schema untouched. Expand local refs, bound recursive
document lists at three levels and omit positive array maxima from the grammar.
All original limits, formats and evidence rules remain application-validated.
"""

import json

SCHEMA_PROJECTION_VERSION = "gemini-json-bounded-v1"


def developer_schema(schema):
    definitions = schema.get("$defs", {})

    def convert(node, references=()):
        if "$ref" in node:
            reference = node["$ref"]
            if not reference.startswith("#/$defs/"):
                raise ValueError("Only local schema references are supported")
            name = reference.removeprefix("#/$defs/")
            if references.count(name) >= 3:
                raise ValueError("Unbounded recursive scalar response schema")
            return convert(definitions[name], (*references, name))
        result = {
            key: node[key]
            for key in ("type", "description", "enum", "minimum", "maximum", "minItems")
            if key in node
        }
        if "const" in node:
            result["enum"] = [node["const"]]
        if node.get("format") in {"date", "date-time", "time"}:
            result["format"] = node["format"]
        elif node.get("format") == "uuid":
            result["description"] = (
                node.get("description", "") + " Use a valid UUID in 8-4-4-4-12 hexadecimal form."
            ).strip()
        if "anyOf" in node or "oneOf" in node:
            result["anyOf"] = [
                convert(value, references) for value in node.get("anyOf", node.get("oneOf"))
            ]
        if "properties" in node:
            result["properties"] = {
                name: convert(value, references) for name, value in node["properties"].items()
            }
            result["required"] = list(
                dict.fromkeys([*node.get("required", []), *node["properties"]])
            )
            result["additionalProperties"] = False
        if "items" in node:
            item = node["items"]
            name = item.get("$ref", "").removeprefix("#/$defs/")
            if name and references.count(name) >= 3:
                result.update(items={"type": "string"}, maxItems=0)
            else:
                result["items"] = convert(item, references)
            if node.get("default") == []:
                result["description"] = (
                    result.get("description", "")
                    + " Use an empty array when there are no values; no placeholder objects."
                ).strip()
        if node.get("maxItems") == 0:
            result["maxItems"] = 0
        return result

    return convert(schema)


def count_envelope(request, _schema_projection=None):
    return json.dumps(
        {
            "request": request,
            "provider_response_schema": developer_schema(request["response_schema"]),
            "schema_projection": SCHEMA_PROJECTION_VERSION,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
