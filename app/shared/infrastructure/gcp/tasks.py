"""Concrete Cloud Tasks REST v2 adapter; explicit credentials and transport."""

import base64
import hashlib
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx

from app.shared.infrastructure.dispatch import DispatchMessage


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


@dataclass(frozen=True)
class TasksConfig:
    project: str
    region: str
    queue: str
    worker_url: str
    service_account: str
    audience: str
    dispatch_deadline: int = 300

    def __post_init__(self):
        for value in (self.project, self.region, self.queue):
            if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9-]{0,99}", value):
                raise ValueError("Explicit project, region and queue required")
        https_url(self.worker_url)
        https_url(self.audience)
        if not re.fullmatch(
            r"[a-zA-Z0-9-]+@[a-zA-Z0-9-]+\.iam\.gserviceaccount\.com", self.service_account
        ):
            raise ValueError("Explicit delivery service account required")
        if type(self.dispatch_deadline) is not int or not (
            15 <= self.dispatch_deadline <= 1800
        ):
            raise ValueError(
                "Supported execution contract requires integer task deadline between 15 and 1800 seconds"
            )

    @property
    def parent(self):
        return f"projects/{self.project}/locations/{self.region}/queues/{self.queue}"


class CloudTasksTransport:
    def __init__(self, config: TasksConfig, token_provider, *, client=None):
        if not callable(token_provider):
            raise ValueError("Explicit access token provider required")
        self.config, self.token_provider = config, token_provider
        self.client = client or httpx.Client(
            timeout=httpx.Timeout(5),
            follow_redirects=False,
            trust_env=False,
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=1),
        )
        self.closed = False

    def request(self, message: DispatchMessage):
        body = message.model_dump_json().encode()
        name = hashlib.sha256(body).hexdigest()
        return {
            "task": {
                "name": self.config.parent + "/tasks/" + name,
                "dispatchDeadline": f"{self.config.dispatch_deadline}s",
                "httpRequest": {
                    "url": self.config.worker_url,
                    "httpMethod": "POST",
                    "headers": {"Content-Type": "application/json"},
                    "body": base64.b64encode(body).decode("ascii"),
                    "oidcToken": {
                        "serviceAccountEmail": self.config.service_account,
                        "audience": self.config.audience,
                    },
                },
            }
        }

    def send(self, message: DispatchMessage):
        try:
            token = self.token_provider()
            if not isinstance(token, str) or not token or "\r" in token or "\n" in token:
                return "rejected"
            response = self.client.post(
                "https://cloudtasks.googleapis.com/v2/" + self.config.parent + "/tasks",
                headers={"Authorization": "Bearer " + token},
                json=self.request(message),
            )
            if response.status_code == 200:
                return "accepted"
            if response.status_code == 409:
                return "exists"
            if response.status_code in {408, 429} or response.status_code >= 500:
                return "unknown"
            return "rejected"
        except httpx.HTTPError:
            return "unknown"
        except Exception:
            # Credential errors are sanitized and retried by the persistent
            # dispatcher, never by rerunning a domain command.
            return "unavailable"

    def close(self):
        if not self.closed:
            self.closed = True
            self.client.close()
