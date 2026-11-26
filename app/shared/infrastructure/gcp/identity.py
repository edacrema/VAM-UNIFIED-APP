"""Supported Google OIDC validation. No ADC, SDK initialization or I/O at import."""

import time
from types import SimpleNamespace

import httpx
from google.auth import exceptions
from google.oauth2 import id_token

from app.shared.infrastructure.dispatch import (
    AuthenticationError,
    AuthenticationUnavailable,
    https_url,
)


class CertificateRequest:
    """Bounded google-auth Request protocol over the locked HTTPX transport."""

    def __init__(self, client=None):
        self.client = client or httpx.Client(
            timeout=5,
            follow_redirects=False,
            trust_env=False,
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=1),
        )
        self.closed = False

    def __call__(self, url, method="GET", **kwargs):
        if url != "https://www.googleapis.com/oauth2/v1/certs" or method != "GET":
            raise exceptions.TransportError("Unsupported certificate endpoint")
        try:
            response = self.client.get(url)
            return SimpleNamespace(
                status=response.status_code, data=response.content, headers=response.headers
            )
        except httpx.HTTPError:
            raise exceptions.TransportError("Certificate transport unavailable") from None

    def close(self):
        if not self.closed:
            self.closed = True
            self.client.close()


class GoogleIdentity:
    def __init__(self, audience, email, subject, *, request=None):
        https_url(audience)
        if not email.endswith(".iam.gserviceaccount.com") or not subject.isdecimal():
            raise ValueError("Explicit service account email and numeric subject required")
        self.audience, self.email, self.subject = audience, email, subject
        self.request = request if request is not None else CertificateRequest()
        self.closed = False

    def authenticate(self, authorization):
        if (
            not authorization
            or not authorization.startswith("Bearer ")
            or len(authorization) > 8192
        ):
            raise AuthenticationError("unauthorized")
        try:
            info = id_token.verify_oauth2_token(
                authorization[7:], self.request, audience=self.audience, clock_skew_in_seconds=0
            )
            now = time.time()
            if (
                info.get("email") != self.email
                or info.get("sub") != self.subject
                or info.get("email_verified") is not True
                or info.get("aud") != self.audience
                or not all(type(info.get(k)) is int for k in ("iat", "exp"))
                or info["exp"] <= now
                or info["iat"] > now
                or info["exp"] <= info["iat"]
                or ("nbf" in info and (type(info["nbf"]) is not int or info["nbf"] > now))
            ):
                raise AuthenticationError("unauthorized")
        except exceptions.TransportError:
            raise AuthenticationUnavailable("identity_dependency_unavailable") from None
        except (exceptions.GoogleAuthError, ValueError, KeyError, TypeError):
            raise AuthenticationError("unauthorized") from None

    def close(self):
        if not self.closed:
            self.closed = True
            self.request.close()
