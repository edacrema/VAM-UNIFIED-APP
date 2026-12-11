"""Project JSON Schema to Vertex's bounded structured-output subset.

The original request/schema stays authoritative for counting, fingerprints and
application validation. Provider grammar omits annotations/string constraints
and positive array upper bounds to avoid expanding large provider grammars;
the application still enforces them before accepting any generated content.
Recursive arrays allow three occurrences of a definition, then require empty
arrays. This matches the canonical document's three-level list limit.
"""

import json

SCHEMA_PROJECTION_VERSION = "vertex-subset-v3"
SEASONAL_SCHEMA_PROJECTION_VERSION = "seasonal-vertex-v1"


def seasonal_vertex_schema(schema):
    """Inline Pydantic references and retain the exact documented Gemini schema subset used by Seasonal Outlook."""
    definitions = schema.get("$defs", {})
    allowed = {
        "type",
        "description",
        "enum",
        "format",
        "items",
        "minItems",
        "maxItems",
        "minimum",
        "maximum",
        "properties",
        "required",
        "anyOf",
        "nullable",
        "propertyOrdering",
    }

    def walk(node, trail=()):
        if isinstance(node, list):
            return [walk(x, trail) for x in node]
        if not isinstance(node, dict):
            return node
        if "$ref" in node:
            ref = node["$ref"]
            if not ref.startswith("#/$defs/") or ref in trail:
                raise ValueError("Unsupported or recursive schema reference")
            node = {
                **definitions[ref.rsplit("/", 1)[-1]],
                **{k: v for k, v in node.items() if k != "$ref"},
            }
            trail = (*trail, ref)
        node = dict(node)
        if "const" in node:
            node["enum"] = [node.pop("const")]
        result = {
            k: (
                {name: walk(v, trail) for name, v in value.items()}
                if k == "properties"
                else walk(value, trail)
            )
            for k, value in node.items()
            if k in allowed
        }
        if "properties" in result:
            result["propertyOrdering"] = list(result["properties"])
        return result

    return walk(schema)


def count_envelope(request, schema_projection=None):
    if schema_projection == "seasonal_vertex_v1":
        projected = seasonal_vertex_schema(request["response_schema"])
        version = SEASONAL_SCHEMA_PROJECTION_VERSION
    else:
        projected = vertex_schema(request["response_schema"])
        version = SCHEMA_PROJECTION_VERSION
    return json.dumps(
        {
            "request": request,
            "provider_response_schema": projected,
            "schema_projection": version,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def vertex_schema(schema):
    definitions = schema.get("$defs", {})

    def convert(node, references=()):
        if "$ref" in node:
            reference = node["$ref"]
            if not reference.startswith("#/$defs/"):
                raise ValueError("Only local response-schema references are supported")
            name = reference.removeprefix("#/$defs/")
            if references.count(name) >= 3:
                raise ValueError("Unbounded recursive scalar response schema")
            return convert(definitions[name], (*references, name))
        result = {key: node[key] for key in ("type", "description", "required") if key in node}
        if "minItems" in node:
            result["minItems"] = node["minItems"]
        # Positive upper bounds can expand nested provider grammars enough to
        # produce INVALID_ARGUMENT. Application validation retains those bounds.
        # Empty-only arrays remain essential for unsupported market links and
        # the existing recursive document cutoff.
        if node.get("maxItems") == 0:
            result["maxItems"] = 0
        if node.get("type") == "array" and node.get("default") == []:
            result["description"] = " ".join(
                value
                for value in (
                    node.get("description"),
                    "Use an empty array when there are no values; do not add empty placeholder objects.",
                )
                if value
            )
        if node.get("format"):
            guidance = {
                "uuid": "Use a valid UUID string in 8-4-4-4-12 hexadecimal form. Never use labels such as f_1 or S1.",
                "date": "Use an ISO calendar date in YYYY-MM-DD form.",
                "date-time": "Use an ISO date-time string.",
            }.get(node["format"], "String format: " + node["format"] + ".")
            result["description"] = " ".join(
                value for value in (node.get("description"), guidance) if value
            )
        alternatives = node.get("anyOf", node.get("oneOf"))
        if alternatives:
            nonnull = [value for value in alternatives if value.get("type") != "null"]
            if len(nonnull) < len(alternatives):
                result["nullable"] = True
            choices = [convert(value, references) for value in nonnull]
            if len(choices) == 1:
                result.update(choices[0])
            elif choices:
                result["anyOf"] = choices
        if "properties" in node:
            result["properties"] = {
                key: convert(value, references) for key, value in node["properties"].items()
            }
            # Require every declared output field, including defaulted arrays.
            # Otherwise Vertex can legally return only schema_version and omit
            # the task's findings/document. Nullable fields still accept null.
            result["required"] = list(
                dict.fromkeys([*node.get("required", []), *node["properties"]])
            )
        if "items" in node:
            item = node["items"]
            reference = item.get("$ref", "").removeprefix("#/$defs/")
            if reference and references.count(reference) >= 3:
                result.update(items={"type": "string"}, maxItems=0)
            else:
                result["items"] = convert(item, references)
        values = node.get("enum", [node["const"]] if "const" in node else [])
        if values and all(isinstance(value, str) for value in values):
            result["enum"] = list(values)
        elif values and all(type(value) is int for value in values):
            # Native Vertex enums accept strings; consecutive integer literals
            # retain their exact allowed range without changing output types.
            allowed = sorted(set(values))
            if allowed == list(range(allowed[0], allowed[-1] + 1)):
                result.update(minimum=allowed[0], maximum=allowed[-1])
        return result

    return convert(schema)
