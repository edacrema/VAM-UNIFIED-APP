"""Negative overlay tests and replay/rollback over immutable source archives."""

import json
import os
import sys
from pathlib import Path

import build_vam_overlay as overlay
import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def sources():
    tree = Path(os.environ["MFI_PACKAGING_TREE"])
    manifest = json.loads((tree.parent / "manifest.json").read_text())
    vam_root = Path(os.environ["MFI_PACKAGING_VAM_REPOSITORY"])
    hitl = overlay.snapshot(ROOT, manifest["hitl_commit"])
    policy = json.loads(hitl["deploy/mfi-hitl/overlay-policy.json"])
    vam = overlay.snapshot(vam_root, policy["vam_commit"])
    return vam, hitl, policy, vam_root, manifest["hitl_commit"]


def test_exact_sources_replay_and_preservation(sources):
    vam, hitl, policy, _, _ = sources
    first, changes = overlay.compose(vam, hitl, policy)
    second, again = overlay.compose(vam, hitl, policy)
    assert first == second and changes == again
    changed = {item["path"] for item in changes}
    assert all(first[name] == raw for name, raw in vam.items() if name not in changed)
    for path in (
        "app/shared/config.py",
        "app/shared/cloud.py",
        "app/shared/llm/client.py",
        "app/shared/context/news.py",
        "app/shared/context/retrievers.py",
        "app/shared/documents/docx.py",
        *policy["preserve_exports"],
        *policy["reuse"],
    ):
        assert first.get(path) == vam.get(path)
    assert all(
        first[name] == raw for name, raw in vam.items() if name.startswith("app/shared/runs/")
    )


@pytest.mark.parametrize("path", ["app/mfi_host.py", "app/shared/infrastructure/factory.py"])
def test_undeclared_collision_rejected(sources, path):
    vam, hitl, policy, _, _ = sources
    with pytest.raises(ValueError, match="collision"):
        overlay.compose({**vam, path: b"# unapproved collision"}, hitl, policy)


def test_unclassified_source_rejected(sources):
    vam, hitl, policy, _, _ = sources
    with pytest.raises(ValueError, match="Unclassified"):
        overlay.compose(vam, {**hitl, "backend/app/unclassified.py": b"x=1"}, policy)


def test_shared_semantic_difference_is_not_silently_overwritten(sources):
    vam, hitl, policy, _, _ = sources
    changed = dict(hitl)
    path = "backend/app/shared/countries.py"
    changed[path] = changed[path].replace(b'"Myanmar"', b'"Changed country"')
    with pytest.raises(ValueError, match="beyond type annotation"):
        overlay.compose(vam, changed, policy)


@pytest.mark.parametrize("destination", ["reference", "reference_child", "source"])
def test_unsafe_destinations_rejected_before_writes(sources, monkeypatch, destination):
    _, _, _, vam_root, commit = sources
    path = {"reference": vam_root, "reference_child": vam_root / "never-created", "source": ROOT}[
        destination
    ]
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "overlay",
            "--hitl-repository",
            str(ROOT),
            "--hitl-commit",
            commit,
            "--vam-repository",
            str(vam_root),
            "--output",
            str(path),
        ],
    )
    with pytest.raises(ValueError, match="destination forbidden"):
        overlay.main()
    assert not (vam_root / "never-created").exists()


def test_branch_names_are_not_immutable_sources(sources):
    with pytest.raises(ValueError, match="Full immutable"):
        overlay.snapshot(ROOT, "HEAD")


def test_cli_replay_detects_tampering_and_rollback_is_baseline(sources, tmp_path, monkeypatch):
    vam, _, _, vam_root, commit = sources
    destination = tmp_path / "candidate"
    args = [
        "overlay",
        "--hitl-repository",
        str(ROOT),
        "--hitl-commit",
        commit,
        "--vam-repository",
        str(vam_root),
        "--output",
        str(destination),
    ]
    monkeypatch.setattr(sys, "argv", args)
    overlay.main()
    manifest = (destination / "manifest.json").read_bytes()
    monkeypatch.setattr(sys, "argv", args + ["--verify"])
    overlay.main()
    assert (destination / "manifest.json").read_bytes() == manifest
    target = destination / "assembled/app/shared/config.py"
    target.write_bytes(target.read_bytes() + b"\n# tampered")
    with pytest.raises(ValueError, match="tree drift"):
        overlay.main()
    restored = tmp_path / "rollback"
    overlay.write_tree(restored, vam)
    actual = {
        p.relative_to(restored).as_posix(): p.read_bytes()
        for p in restored.rglob("*")
        if p.is_file()
    }
    assert actual == vam
    assert all((destination / "baseline" / name).read_bytes() == raw for name, raw in vam.items())
