"""Isolated SDK entry point with explicit Cloud Run metadata credentials."""

import sys
from pathlib import Path

from google import genai
from google.auth.compute_engine import Credentials

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gcp.response_schema import count_envelope, vertex_schema
from gemini.sdk_common import main


def create_client(payload, options):
    email = payload["runtime_email"]
    if not email.endswith(".iam.gserviceaccount.com"):
        raise ValueError("Explicit runtime service account required")
    credentials = Credentials(
        service_account_email=email,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
        universe_domain="googleapis.com",
    )
    return genai.Client(
        vertexai=True,
        project=payload["project"],
        location=payload["location"],
        credentials=credentials,
        http_options=options,
    )


def schema_config(schema):
    return {"response_schema": vertex_schema(schema)}


if __name__ == "__main__":
    main(create_client, schema_config, count_envelope, "vertex_ai")
