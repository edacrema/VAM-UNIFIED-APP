"""Reuse unchanged production-topology assertions with real PostgreSQL savers."""

from types import SimpleNamespace

import pytest
import test_checkpoint_contracts as historical
from test_checkpoints import seed

from app.services.mfi_drafter.operation_runtime import claim
from app.services.mfi_drafter.worker import checkpoint_owner


@pytest.mark.parametrize("namespace", historical.NAMESPACES)
def test_production_topology_restart(stores, tmp_path, monkeypatch, namespace):
    sid, op = str(historical.SESSION), str(historical.OPERATION)
    seed(stores.repository, sid, op)
    owner = checkpoint_owner(claim(stores.repository, op))
    wrapper = SimpleNamespace(open=lambda ns: stores.checkpoints.open(ns, owner=owner))
    deps = SimpleNamespace(
        repository=stores.repository, artifacts=stores.artifacts, checkpoints=wrapper, sources={}
    )
    monkeypatch.setattr(historical, "composition", lambda _: deps)
    if namespace.startswith("mfi-preparation"):
        historical.test_preparation_restore_resumes_preserved_topology(
            tmp_path, monkeypatch, namespace
        )
    else:
        historical.test_review_interrupt_restore_and_authoritative_resume(
            tmp_path, monkeypatch, namespace
        )


@pytest.mark.parametrize("namespace", historical.NAMESPACES[1:3])
def test_production_source_interrupt_restore(stores, tmp_path, monkeypatch, namespace):
    sid, op = str(historical.SESSION), str(historical.OPERATION)
    seed(stores.repository, sid, op)
    owner = checkpoint_owner(claim(stores.repository, op))
    wrapper = SimpleNamespace(open=lambda ns: stores.checkpoints.open(ns, owner=owner))
    monkeypatch.setattr(
        historical,
        "composition",
        lambda _: SimpleNamespace(
            repository=stores.repository,
            artifacts=stores.artifacts,
            checkpoints=wrapper,
            sources={},
        ),
    )
    historical.test_source_interrupt_restore_uses_durable_decision(tmp_path, monkeypatch, namespace)
