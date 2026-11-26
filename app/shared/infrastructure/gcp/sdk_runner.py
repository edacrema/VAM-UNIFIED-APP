"""Explicit Vertex AI client, executed only in the locked SDK runtime."""

import sys
from pathlib import Path

from google import genai

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gcp.response_schema import count_envelope, vertex_schema
from gemini.sdk_common import main


def create_client(payload, options):
    return genai.Client(
        vertexai=True,
        project=payload["project"],
        location=payload["location"],
        http_options=options,
    )


def schema_config(schema):
    return {"response_schema": vertex_schema(schema)}


if __name__ == "__main__":
    main(create_client, schema_config, count_envelope, "vertex_ai")
