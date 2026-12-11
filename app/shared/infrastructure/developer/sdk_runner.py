"""Explicit Developer API client; executed only in the locked SDK runtime."""

import os
import sys
from pathlib import Path

from google import genai

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from developer.response_schema import count_envelope, developer_schema
from gemini.sdk_common import main


def create_client(payload, options):
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        raise ValueError("GEMINI_API_KEY is required")
    return genai.Client(
        vertexai=False,
        api_key=key,
        http_options=options.model_copy(
            update={
                "base_url": "https://generativelanguage.googleapis.com/",
                "api_version": "v1beta",
            }
        ),
    )


def schema_config(schema, _schema_projection=None):
    return {"response_json_schema": developer_schema(schema)}


if __name__ == "__main__":
    main(create_client, schema_config, count_envelope, "gemini_developer_api")
