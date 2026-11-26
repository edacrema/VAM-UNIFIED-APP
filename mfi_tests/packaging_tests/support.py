"""Test-only ports and signed synthetic principal; never packaged in production."""

import json
import os
import runpy
import socket
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from cloud_support import ControlledObjectTransport
from draft_model import DraftModel
from execution_support import ControlledQueue, ControlledSource, identity, keys, token
from google.oauth2 import id_token

from app import execution_server
from app.mfi_access import AccessDecision
from app.mfi_host import build_packaged_app
from app.shared.infrastructure.gcp.identity import CertificateRequest
from app.shared.infrastructure.gcp.tasks import CloudTasksTransport


def settings(schema):
    return {
        "MFI_ENABLED": "true",
        "MFI_POSTGRES_DSN": os.environ["MFI_TEST_POSTGRES_DSN"],
        "MFI_POSTGRES_SCHEMA": schema,
        "MFI_TASKS_PROJECT": "synthetic",
        "MFI_TASKS_REGION": "europe-west8",
        "MFI_TASKS_QUEUE": "execution",
        "MFI_WORKER_URL": "https://worker.synthetic/execute",
        "MFI_WORKER_AUDIENCE": "https://worker.synthetic",
        "MFI_WORKER_EMAIL": "delivery@synthetic.iam.gserviceaccount.com",
        "MFI_WORKER_SUBJECT": "123456",
        "MFI_RECONCILER_EMAIL": "reconcile@synthetic.iam.gserviceaccount.com",
        "MFI_RECONCILER_SUBJECT": "654321",
        "MFI_RECONCILER_AUDIENCE": "https://reconciler.synthetic",
        "MFI_ARTIFACT_BUCKET": "synthetic-bucket",
        "MFI_ARTIFACT_PREFIX": "phase5/synthetic",
        "FRONTEND_ORIGIN": "https://frontend.synthetic",
        "MFI_ACCESS_POLICY": "deny-all-v1",
    }


def user_token(root, **changes):
    return token(
        root,
        "worker",
        aud="https://product.synthetic",
        sub="777777",
        email="analyst@example.test",
        **changes,
    )


class SyntheticPolicy:
    def __init__(self, root):
        self.root = Path(root)
        self.seen = []

    async def authorize(self, scope):
        self.seen.append((scope["method"], scope["path"]))
        headers = dict(scope.get("headers", []))
        auth = headers.get(b"authorization", b"").decode()
        if not auth.startswith("Bearer "):
            return AccessDecision(False, status=401)
        request = CertificateRequest(
            httpx.Client(
                transport=httpx.MockTransport(
                    lambda _: httpx.Response(
                        200, json={"synthetic": (self.root / "public.pem").read_text()}
                    )
                )
            )
        )
        try:
            info = id_token.verify_oauth2_token(
                auth[7:], request, audience="https://product.synthetic"
            )
            allowed = info.get("sub") == "777777" and info.get("email") == "analyst@example.test"
            return AccessDecision(allowed, "synthetic:analyst" if allowed else None)
        except Exception:
            return AccessDecision(False, status=401)
        finally:
            request.close()


class Providers:
    def __init__(self, root):
        self.model = DraftModel(root=Path(root))
        self.sources = {name: ControlledSource(root, name) for name in ("reliefweb", "seerist")}
        self.token = lambda: "synthetic-access-token"
        self.closes = 0

    def close(self):
        self.closes += 1
        for value in self.sources.values():
            value.close()


@contextmanager
def builders(root, schema, *, boundary=None, pipe=None):
    from app.services.mfi_drafter import operation_runtime
    from app.shared.persistence.ports import StorageConflict

    keys(root)
    queue = ControlledQueue(root)
    made = []
    executions = []
    original = execution_server.compose_execution
    original_fence = operation_runtime.fence

    def observed_fence(tx, operation_id, token):
        try:
            return original_fence(tx, operation_id, token)
        except StorageConflict as error:
            operation = tx.get("operations", operation_id)
            session = tx.get("sessions", operation["session_id"]) if operation else None
            with (Path(root) / "fence-diagnostics.jsonl").open("a", encoding="utf-8") as log:
                log.write(
                    json.dumps(
                        {
                            "pid": os.getpid(),
                            "code": error.code,
                            "now": operation_runtime.now().isoformat(),
                            "operation": operation,
                            "session_revision": session.get("revision") if session else None,
                            "active_operation_id": session.get("active_operation_id")
                            if session
                            else None,
                        }
                    )
                    + "\n"
                )
            raise

    def providers(*args, **kwargs):
        value = Providers(root)
        made.append(value)
        return value

    def transports(config, *args):
        return (
            ControlledObjectTransport(Path(root) / "objects.sqlite"),
            CloudTasksTransport(
                config.tasks,
                lambda: "synthetic-access-token",
                client=httpx.Client(transport=httpx.MockTransport(queue.request)),
            ),
        )

    def compose(*args, **kwargs):
        value = original(*args, **kwargs)
        executions.append(value)
        if boundary:
            from execution_support import install_boundary

            install_boundary(value, boundary, pipe)
        return value

    policy = SyntheticPolicy(root)
    builder = partial(
        build_packaged_app, provider_factory=providers, policy_factory=lambda _: policy
    )
    with (
        patch.object(operation_runtime, "fence", observed_fence),
        patch.object(execution_server, "execution_transports", transports),
        patch.object(
            execution_server,
            "execution_identity",
            lambda audience, email, subject: identity(
                root, "worker" if subject == "123456" else "reconciler"
            ),
        ),
        patch.object(execution_server, "compose_execution", compose),
    ):
        yield SimpleNamespace(
            build=builder,
            policy=policy,
            providers=made,
            executions=executions,
            environment=settings(schema),
        )


def assembled_host(environment, builder):
    import app
    from app import mfi_host

    original = mfi_host.configure_optional_mfi

    def configure(host, env):
        return original(host, environment, builder=builder)

    with patch.object(mfi_host, "configure_optional_mfi", configure):
        # Executes exactly the assembled VAM composition, with one app package.
        return runpy.run_path(str(Path(app.__file__).parent / "api.py"))["app"]


def server_process(root, schema, role, pipe, boundary=None):
    import uvicorn

    with builders(root, schema, boundary=boundary, pipe=pipe) as controls:
        app = (
            assembled_host(controls.environment, controls.build)
            if role == "api"
            else controls.build(role, controls.environment)
        )
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

        class Server(uvicorn.Server):
            async def startup(self, sockets=None):
                await super().startup(sockets=sockets)
                pipe.send(
                    {
                        "event": "ready",
                        "pid": os.getpid(),
                        "port": port,
                        "role": role,
                        "app_file": __import__("app").__file__,
                    }
                )

        Server(
            uvicorn.Config(
                app,
                log_level="error",
                access_log=False,
                timeout_graceful_shutdown=8,
                proxy_headers=False,
            )
        ).run(sockets=[sock])


def disallow_standalone(*args, **kwargs):
    raise AssertionError("A historical helper tried to replace the assembled API")


def load_workflow_helpers():
    # Historical modules import this factory even when only their HTTP helper
    # functions are used. A fail-fast test-only sentinel forbids calling it.
    import app.api

    if not hasattr(app.api, "create_app"):
        app.api.create_app = disallow_standalone


def claim_send_child(root, schema, oid, barrier, pipe):
    # Spawn imports the target module before pytest fixtures can run. Install
    # the same fail-fast import sentinel in the child, then use the unchanged
    # historical race implementation and assertions.
    load_workflow_helpers()
    from test_additional_boundaries import claim_send_child as historical_child

    historical_child(root, schema, oid, barrier, pipe)
