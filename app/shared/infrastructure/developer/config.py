"""Only the documented AI Studio key is accepted; no implicit SDK discovery."""

import os


def api_key():
    value = os.environ.get("GEMINI_API_KEY", "").strip()
    if not value:
        raise ValueError("Set GEMINI_API_KEY privately in backend/.env and restart API and worker")
    return value
