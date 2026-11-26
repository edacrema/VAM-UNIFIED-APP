"""Private transport message contract, independent of a queue provider."""

from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field

IDENTITY = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"


class AuthenticationError(ValueError):
    pass


class AuthenticationUnavailable(RuntimeError):
    pass


def https_url(value):
    url = urlsplit(value)
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        raise ValueError("Explicit HTTPS URL without credentials/query required")
    return value


class DispatchMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: int = Field(default=1, ge=1, le=1)
    session_id: str = Field(pattern=IDENTITY)
    operation_id: str = Field(pattern=IDENTITY)
    generation: str = Field(pattern=IDENTITY)
