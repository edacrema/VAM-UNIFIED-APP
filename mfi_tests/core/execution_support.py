"""Phase-6 test doubles only; not a complete Cloud Tasks emulator."""

import base64
import json
import multiprocessing as mp
import os
import socket
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import httpx
from cloud_support import ControlledObjectTransport, EmptySource, pg_config
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from draft_model import DraftModel
from google.auth import crypt, jwt

from app.execution_http import create_private_app
from app.execution_server import compose_execution, public_app
from app.shared.infrastructure.gcp.identity import CertificateRequest, GoogleIdentity
from app.shared.infrastructure.gcp.tasks import CloudTasksTransport, TasksConfig

WORKER_EMAIL = "delivery@synthetic.iam.gserviceaccount.com"
RECONCILER_EMAIL = "reconcile@synthetic.iam.gserviceaccount.com"
WORKER_AUDIENCE = "https://worker.synthetic"
RECONCILER_AUDIENCE = "https://reconciler.synthetic"


class ControlledSource(EmptySource):
    def __init__(self, root, name):
        self.root, self.name = Path(root), name

    def fetch(self, **kwargs):
        from app.shared.context.articles.models import SourceFailure

        if (self.root / ("fail-" + self.name)).exists():
            raise SourceFailure("temporary_unavailable")
        return super().fetch(**kwargs)


def keys(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    if (root / "public.pem").exists():
        return
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    (root / "private.pem").write_bytes(
        private.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    (root / "public.pem").write_bytes(
        private.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )


def token(root, role="worker", **changes):
    now = int(time.time())
    payload = {
        "iss": "https://accounts.google.com",
        "aud": WORKER_AUDIENCE if role == "worker" else RECONCILER_AUDIENCE,
        "sub": "123456" if role == "worker" else "654321",
        "email": WORKER_EMAIL if role == "worker" else RECONCILER_EMAIL,
        "email_verified": True,
        "iat": now - 1,
        "exp": now + 1800,
    }
    payload.update(changes)
    signer = crypt.RSASigner.from_string(
        (Path(root) / "private.pem").read_bytes(), key_id="synthetic"
    )
    return "Bearer " + jwt.encode(signer, payload).decode()


def identity(root, role):
    request = CertificateRequest(
        httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200, json={"synthetic": (Path(root) / "public.pem").read_text()}
                )
            )
        )
    )
    return GoogleIdentity(
        WORKER_AUDIENCE if role == "worker" else RECONCILER_AUDIENCE,
        WORKER_EMAIL if role == "worker" else RECONCILER_EMAIL,
        "123456" if role == "worker" else "654321",
        request=request,
    )


class ControlledQueue:
    """Durable SQLite acceptance, tombstones and delivery/ack records."""

    def __init__(self, root):
        self.path = Path(root) / "queue.sqlite"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS tasks (
                  name TEXT PRIMARY KEY, request TEXT NOT NULL, status TEXT NOT NULL,
                  deliveries INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY,value TEXT);
                CREATE TABLE IF NOT EXISTS events (
                  seq INTEGER PRIMARY KEY AUTOINCREMENT, pid INTEGER, event TEXT, name TEXT);
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        try:
            with db:
                yield db
        finally:
            db.close()

    def mode(self, value):
        with self.connect() as db:
            db.execute("INSERT OR REPLACE INTO settings VALUES('mode',?)", (value,))

    def request(self, request):
        assert request.method == "POST"
        assert str(request.url).startswith("https://cloudtasks.googleapis.com/v2/")
        task = json.loads(request.content)["task"]
        with self.connect() as db:
            row = db.execute("SELECT value FROM settings WHERE key='mode'").fetchone()
            mode = row[0] if row else "normal"
            if mode == "unavailable":
                return httpx.Response(503)
            old = db.execute("SELECT request FROM tasks WHERE name=?", (task["name"],)).fetchone()
            if old:
                assert json.loads(old[0]) == task
                return httpx.Response(409)
            db.execute(
                "INSERT INTO tasks(name,request,status) VALUES(?,?,'active')",
                (task["name"], json.dumps(task)),
            )
            db.execute(
                "INSERT INTO events(pid,event,name) VALUES(?,?,?)",
                (os.getpid(), "accepted", task["name"]),
            )
            if mode == "lost_response":
                db.execute("UPDATE settings SET value='normal' WHERE key='mode'")
        if mode == "lost_response":
            raise httpx.ReadTimeout("synthetic accepted response lost")
        return httpx.Response(200, json={"name": task["name"]})

    def tasks(self, status="active"):
        with self.connect() as db:
            return [
                json.loads(r[0])
                for r in db.execute(
                    "SELECT request FROM tasks WHERE status=? ORDER BY name", (status,)
                )
            ]

    def deliver(self, task, url, root, *, ack=True):
        body = base64.b64decode(task["httpRequest"]["body"])
        with self.connect() as db:
            db.execute("UPDATE tasks SET deliveries=deliveries+1 WHERE name=?", (task["name"],))
        response = httpx.post(
            url + "/execute",
            content=body,
            headers={"Authorization": token(root), "Content-Type": "application/json"},
            timeout=180,
            trust_env=False,
        )
        with self.connect() as db:
            db.execute(
                "INSERT INTO events(pid,event,name) VALUES(?,?,?)",
                (os.getpid(), "http_" + str(response.status_code), task["name"]),
            )
            if ack and 200 <= response.status_code < 300:
                db.execute("UPDATE tasks SET status='tombstone' WHERE name=?", (task["name"],))
        return response


def execution(root, schema, *, migrate=False):
    queue = ControlledQueue(root)
    tasks = CloudTasksTransport(
        TasksConfig(
            "synthetic",
            "europe-west8",
            "execution",
            WORKER_AUDIENCE + "/execute",
            WORKER_EMAIL,
            WORKER_AUDIENCE,
        ),
        lambda: "synthetic-access-token",
        client=httpx.Client(transport=httpx.MockTransport(queue.request)),
    )
    return compose_execution(
        pg_config(schema),
        ControlledObjectTransport(Path(root) / "objects.sqlite"),
        tasks,
        model=DraftModel(root=Path(root)),
        sources={n: ControlledSource(root, n) for n in ("reliefweb", "seerist")},
        migrate=migrate,
    )


def seed(executed, *, status="pending"):
    from test_checkpoints import seed as seed_records

    from app.services.mfi_drafter.operation_runtime import claim

    sid, oid = str(uuid4()), str(uuid4())
    seed_records(executed.runtime.repository, sid, oid)
    if status != "pending":
        context = claim(executed.runtime.repository, oid)
        if status != "running":
            context.finish(status)
    return sid, oid


def force_due(executed, operation_id, *, expire_claim=False):
    with executed.outbox.db.connection() as db:
        db.execute(
            "UPDATE dispatch_outbox SET revision=revision+1,due_at=clock_timestamp()-interval '1 second'"
            + (",lease_until=clock_timestamp()-interval '1 second'" if expire_claim else "")
            + " WHERE operation_id=%s",
            (operation_id,),
        )


def server_process(root, schema, role, pipe, boundary=None):
    import uvicorn

    value = execution(root, schema)
    if boundary:
        install_boundary(value, boundary, pipe)
    if role == "api":
        app = public_app(value, "http://localhost")
    else:
        auth = identity(root, role)
        value.identities.append(auth)
        app = create_private_app(
            identity=auth,
            delivery=value.delivery if role == "worker" else None,
            reconciler=value.reconciler if role == "reconciler" else None,
            close=value.close,
        )
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]

    class Server(uvicorn.Server):
        async def startup(self, sockets=None):
            await super().startup(sockets=sockets)
            pipe.send({"event": "ready", "pid": os.getpid(), "port": port})

    Server(
        uvicorn.Config(app, log_level="error", access_log=False, timeout_graceful_shutdown=300)
    ).run(sockets=[sock])


class HTTPProcess:
    def __init__(self, root, schema, role, *, boundary=None):
        parent, child = mp.get_context("spawn").Pipe()
        self.pipe = parent
        self.process = mp.get_context("spawn").Process(
            target=server_process, args=(str(root), schema, role, child, boundary)
        )
        self.process.start()
        assert parent.poll(40), "HTTP process startup bound"
        self.ready = parent.recv()
        assert self.ready["event"] == "ready"
        self.url = "http://127.0.0.1:" + str(self.ready["port"])

    def close(self):
        if self.process.is_alive():
            self.process.terminate()
        self.process.join(15)
        assert not self.process.is_alive()


class HTTPWorkers:
    """Test facade required by historical full-review helpers; dispatches via HTTP."""

    def __init__(self, root, schema):
        self.root, self.schema = Path(root), schema
        self.queue = ControlledQueue(root)
        self.api = HTTPProcess(root, schema, "api")
        self.workers = [HTTPProcess(root, schema, "worker") for _ in range(2)]
        self.reconciler = HTTPProcess(root, schema, "reconciler")
        self.events = [self.api.ready, self.reconciler.ready, *[w.ready for w in self.workers]]
        self.index = 0

    def run_once(self):
        response = httpx.post(
            self.reconciler.url + "/reconcile",
            content=b'{"version":1}',
            headers={
                "Authorization": token(self.root, "reconciler"),
                "Content-Type": "application/json",
            },
            timeout=30,
        )
        assert response.status_code == 200, response.text
        tasks = self.queue.tasks()
        if not tasks:
            return False
        for task in tasks:
            worker = self.workers[self.index % 2]
            self.index += 1
            response = self.queue.deliver(task, worker.url, self.root)
            assert response.status_code == 204, response.text
            self.events.append(
                {"event": "delivered", "worker_pid": worker.ready["pid"], "name": task["name"]}
            )
        return True

    def close(self):
        for child in [*self.workers, self.reconciler, self.api]:
            child.close()


def install_boundary(value, boundary, pipe):
    """Hooks in test child only; parent kills the interpreter after receiving event."""
    from app.services.mfi_drafter import operation_runtime

    def stop(label):
        if boundary == label:
            pipe.send({"event": "boundary", "boundary": label, "pid": os.getpid()})
            pipe.recv()

    original_claim = operation_runtime.claim

    def claim(*args, **kwargs):
        result = original_claim(*args, **kwargs)
        if result:
            stop("claim")
        return result

    operation_runtime.claim = claim
    original_generate = value.runtime.model.generate

    def generate(request):
        result = original_generate(request)
        stop("model_response")
        return result

    value.runtime.model.generate = generate
    original_publish = operation_runtime.OperationContext.publish

    def publish(self, accept):
        result = original_publish(self, accept)
        with value.runtime.repository.transaction() as tx:
            calls = tx.scan("draft_calls", session_id=self.session_id)
            candidates = tx.scan("draft_candidates", session_id=self.session_id)
            saved = tx.get("operation_results", self.operation_id)
        if any(c["status"] == "received" for c in calls):
            stop("response_saved")
        if candidates:
            stop("candidate_saved")
        if saved:
            stop("domain_published")
        return result

    operation_runtime.OperationContext.publish = publish
    original_finish = operation_runtime.OperationContext.finish

    def finish(self, *args, **kwargs):
        stop("checkpoint_saved")
        result = original_finish(self, *args, **kwargs)
        stop("before_ack")
        return result

    operation_runtime.OperationContext.finish = finish
    original_send = value.tasks.send

    def send(message):
        result = original_send(message)
        stop("task_accepted")
        return result

    value.tasks.send = send
