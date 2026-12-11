"""Offline coherent backup/restore; never replace or delete an existing store."""

import argparse
import hashlib
import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(root):
    result = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("Bundle cannot contain symbolic links")
        if path.is_file():
            result[path.relative_to(root).as_posix()] = {
                "sha256": digest(path),
                "bytes": path.stat().st_size,
            }
    return result


def snapshot(source, destination, *, services_stopped):
    source, destination = Path(source).resolve(), Path(destination).resolve()
    if not services_stopped:
        raise ValueError(
            "Stop every API/worker using this store before taking an offline bundle"
        )
    if not (
        (source / "domain.sqlite").is_file()
        or (source / "market_bulletin" / "domain.sqlite").is_file()
        or (source / "seasonal_outlook" / "domain.sqlite").is_file()
    ):
        raise ValueError("Source is not a local HITL store")
    if destination.is_relative_to(source) or source.is_relative_to(destination):
        raise ValueError("Source and destination must be separate trees")
    destination.mkdir(parents=True, exist_ok=False)
    data = destination / "data"
    data.mkdir()
    databases = []
    # API/worker must be stopped: sequential SQLite backups alone are not a cross-DB snapshot.
    for path in sorted(source.rglob("*")):
        if path.is_symlink():
            raise ValueError("Refusing linked paths in local store")
        if not path.is_file() or path.name.endswith(("-wal", "-shm", "-journal")):
            continue
        relative = path.relative_to(source)
        target = data / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if path.suffix in {".sqlite", ".db", ".sqlite3"}:
            with (
                sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as old,
                sqlite3.connect(target) as new,
            ):
                if old.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise ValueError("Source database failed integrity check")
                old.backup(new)
            databases.append(relative.as_posix())
        else:
            shutil.copy2(path, target)
    code = destination / "code"
    code.mkdir()
    files = (
        subprocess.check_output(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=ROOT,
        )
        .decode()
        .split("\0")
    )
    for name in sorted(set(files) - {""}):
        original = ROOT / name
        if original.is_file():
            if (
                original.is_symlink()
                or original.name == ".env"
                or original.name.startswith(".env.")
                and original.name != ".env.example"
            ):
                raise ValueError(
                    "Private configuration or linked file cannot enter code bundle"
                )
            target = code / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(original, target)
    manifest = {
        "format": "mfi-local-bundle-v1",
        "consistency": "all_services_stopped",
        "code_head": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "code_includes_worktree": True,
        "domain_schema": 1,
        "databases": databases,
        "data": inventory(data),
        "code": inventory(code),
        "credentials_included": False,
    }
    (destination / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    return manifest


def verify(bundle):
    bundle = Path(bundle).resolve()
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    if manifest["format"] != "mfi-local-bundle-v1":
        raise ValueError("Unsupported bundle format")
    for name in ("code", "data"):
        if inventory(bundle / name) != manifest[name]:
            raise ValueError(f"Bundle {name} hash/inventory mismatch")
    return manifest


def restore(bundle, destination):
    bundle, destination = Path(bundle).resolve(), Path(destination).resolve()
    manifest = verify(bundle)
    if destination.is_relative_to(bundle) or bundle.is_relative_to(destination):
        raise ValueError("Restore must use a separate new location")
    destination.mkdir(parents=True, exist_ok=False)
    for name in ("code", "data"):
        shutil.copytree(bundle / name, destination / name)
        if inventory(destination / name) != manifest[name]:
            raise ValueError("Restored bytes failed verification")
    shutil.copy2(bundle / "manifest.json", destination / "manifest.json")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("backup", "restore", "verify"))
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path, nargs="?")
    parser.add_argument(
        "--services-stopped",
        action="store_true",
        help="Operator attestation: ALL processes using the source store are stopped",
    )
    args = parser.parse_args()
    if args.action != "verify" and args.destination is None:
        parser.error("A fresh destination is required")
    result = (
        snapshot(args.source, args.destination, services_stopped=args.services_stopped)
        if args.action == "backup"
        else restore(args.source, args.destination)
        if args.action == "restore"
        else verify(args.source)
    )
    print(
        json.dumps(
            {
                "status": "verified",
                "databases": result["databases"],
                "data_files": len(result["data"]),
                "code_files": len(result["code"]),
            }
        )
    )


if __name__ == "__main__":
    main()
