"""Private machine endpoints, deliberately separate from the product HTTP v1."""

import json
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

from app.shared.infrastructure.dispatch import (
    AuthenticationError,
    AuthenticationUnavailable,
    DispatchMessage,
)
from app.shared.infrastructure.telemetry import emit
from app.shared.persistence.ports import StorageConflict, StorageError


def _valid_reconcile_message(body: bytearray) -> bool:
    try:
        # Keep object members as pairs so duplicate keys and arrays stay distinct.
        fields = json.loads(body.decode("utf-8"), object_pairs_hook=tuple)
    except (ValueError, RecursionError):
        return False
    if not isinstance(fields, tuple) or len(fields) != 1:
        return False
    name, value = fields[0]
    return name == "version" and type(value) is int and value == 1


def create_private_app(*, identity, delivery=None, reconciler=None, close=lambda: None):
    if (delivery is None) == (reconciler is None):
        raise ValueError("Exactly one private role is required")

    @asynccontextmanager
    async def lifespan(app):
        app.state.ready = True
        try:
            yield
        finally:
            app.state.ready = False
            close()

    app = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)
    app.state.ready = False

    @app.get("/health")
    async def health():
        return {"status": "alive"}

    @app.get("/ready")
    async def ready():
        return JSONResponse({"ready": app.state.ready}, status_code=200 if app.state.ready else 503)

    async def authenticate(request):
        try:
            identity.authenticate(request.headers.get("authorization"))
        except AuthenticationUnavailable:
            return JSONResponse({"code": "identity_dependency_unavailable"}, status_code=503)
        except AuthenticationError:
            return JSONResponse({"code": "unauthorized"}, status_code=401)
        return None

    @app.post("/dependencies")
    async def dependencies(request: Request):
        denied = await authenticate(request)
        if denied:
            return denied
        try:
            owner = delivery if delivery is not None else reconciler.delivery
            # Separate from health/readiness; no implicit provider or queue calls.
            with owner.repository.database.connection() as conn:
                conn.execute("SELECT 1")
            return {"database": "available"}
        except StorageError:
            return JSONResponse({"code": "storage_unavailable"}, status_code=503)

    async def execute(request: Request):
        started = time.monotonic()
        denied = await authenticate(request)
        if denied:
            return denied
        status, reason = 503, "storage_unavailable"
        try:
            media_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
            if media_type != "application/json":
                status, reason = 400, "invalid_content_type"
                return JSONResponse({"code": reason}, status_code=status)
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > 1024:
                    status, reason = 413, "message_too_large"
                    return JSONResponse({"code": reason}, status_code=status)
                body.extend(chunk)
            if delivery is not None:
                message = DispatchMessage.model_validate_json(body)
                if "version" not in message.model_fields_set:
                    status, reason = 400, "invalid_message"
                    return JSONResponse({"code": "invalid_message"}, status_code=400)
                # Intentionally synchronous and request-scoped, one computation
                # per interpreter. No detached task survives an HTTP response.
                budget_seconds = getattr(delivery, "delivery_budget_seconds", 280)
                status, reason = delivery.deliver(
                    message, budget_deadline=started + budget_seconds
                )
            else:
                # The scheduler cannot select arbitrary batch sizes/configuration.
                if not _valid_reconcile_message(body):
                    status, reason = 400, "invalid_message"
                    return JSONResponse({"code": "invalid_message"}, status_code=400)
                result = reconciler.run_batch()
                status, reason = 200, "batch_complete"
                return JSONResponse(result)
        except ValidationError:
            status, reason = 400, "invalid_message"
        except StorageConflict as error:
            status = (
                400
                if error.code in {"invalid_delivery_identity", "missing_durable_dispatch"}
                else 503
            )
            reason = "invalid_delivery" if status == 400 else "ownership_lost"
        except StorageError:
            pass
        finally:
            emit(
                None,
                "delivery_response",
                level=logging.WARNING if status >= 400 else logging.INFO,
                status=status,
                reason=reason,
                duration_ms=round((time.monotonic() - started) * 1000),
            )
        return (
            Response(status_code=204)
            if status == 204
            else JSONResponse({"code": reason}, status_code=status)
        )

    app.add_api_route("/execute" if delivery else "/reconcile", execute, methods=["POST"])
    return app
