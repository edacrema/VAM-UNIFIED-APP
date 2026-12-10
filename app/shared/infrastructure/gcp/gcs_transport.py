"""Bounded GCS JSON API v1 transport using the already locked HTTP client.

Authentication is injected, never discovered. Automatic retries are disabled;
an uncertain upload is reconciled by the next conditional create and verification.
"""

import re
from urllib.parse import quote

import httpx

from app.shared.persistence.ports import StorageError

_ALLOWED_PREFIX_RE = re.compile(
    r"(?:phase5|mfi|market-bulletin|seasonal-outlook)/[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)?"
)


class GCSJsonTransport:
    def __init__(self, bucket, prefix, token_provider, *, client=None):
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]", bucket):
            raise ValueError("Explicit GCS bucket required")
        if not isinstance(prefix, str) or not _ALLOWED_PREFIX_RE.fullmatch(prefix) or not callable(
            token_provider
        ):
            raise ValueError("Explicit synthetic prefix and token provider required")
        self.bucket, self.prefix, self.token_provider = bucket, prefix, token_provider
        self.client = client or httpx.Client(
            timeout=10,
            limits=httpx.Limits(max_connections=12, max_keepalive_connections=8),
            follow_redirects=False,
        )
        self.closed = False

    def _headers(self):
        return {"Authorization": "Bearer " + self.token_provider(), "Accept-Encoding": "identity"}

    def _object(self, identity):
        return quote(self.prefix + "/" + identity + ".blob", safe="")

    def create(self, identity, content, mime_type):
        try:
            response = self.client.post(
                f"https://storage.googleapis.com/upload/storage/v1/b/{self.bucket}/o",
                params={
                    "uploadType": "media",
                    "name": self.prefix + "/" + identity + ".blob",
                    "ifGenerationMatch": "0",
                },
                headers={**self._headers(), "Content-Type": mime_type},
                content=content,
            )
            if response.status_code not in (200, 201, 412):
                raise StorageError("GCS conditional creation failed")
        except httpx.HTTPError:
            raise StorageError("GCS upload transport failed") from None

    def read(self, identity, generation, size):
        url = (
            f"https://storage.googleapis.com/storage/v1/b/{self.bucket}/o/{self._object(identity)}"
        )
        try:
            meta = self.client.get(url, headers=self._headers())
            if meta.status_code != 200:
                raise StorageError("Referenced GCS artifact is missing or unreadable")
            info = meta.json()
            actual = str(info["generation"])
            if int(info["size"]) != size or (generation is not None and actual != generation):
                raise StorageError("GCS size or generation mismatch")
            with self.client.stream(
                "GET",
                url,
                headers=self._headers(),
                params={"alt": "media", "ifGenerationMatch": actual},
            ) as response:
                if response.status_code != 200:
                    raise StorageError("GCS artifact generation is no longer available")
                content = bytearray()
                for chunk in response.iter_bytes(chunk_size=65536):
                    content.extend(chunk)
                    if len(content) > size:
                        raise StorageError("GCS artifact exceeds expected size")
            return bytes(content), actual
        except (httpx.HTTPError, KeyError, ValueError):
            raise StorageError("GCS verified read failed") from None

    def close(self):
        if not self.closed:
            self.closed = True
            self.client.close()
