import asyncio
import hashlib
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from mvp.app.devices import DeviceHub, RemoteWorkspace
from mvp.app.models import Budget, RunState, now
from mvp.app.store import Store
from mvp.worker.agent import Worker


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "backup_data.py"


def backup(*args):
    return subprocess.run(
        [sys.executable, "-X", "utf8", str(SCRIPT), *map(str, args)],
        capture_output=True, text=True, encoding="utf-8", timeout=15,
    )


def test_controller_backup_restores_run_history_and_files(tmp_path):
    source = tmp_path / "controller"
    (source / "artifacts" / "run_backup").mkdir(parents=True)
    (source / "workspace").mkdir()
    marker = "备份演练\n".encode()
    artifact = Path("artifacts/run_backup/result.txt")
    workspace_file = Path("workspace/验收.txt")
    for path in (artifact, workspace_file):
        (source / path).write_bytes(marker)

    run = RunState(id="run_backup", goal="备份演练", budget=Budget(), status="succeeded")
    with closing(Store(str(source / "cluster.db"))) as store:
        store.create_run(run)
        event = store.append_event({
            "id": "completed", "run_id": run.id, "type": "run.completed", "ts": now(),
            "payload": {"status": "succeeded"},
        })

    snapshot = tmp_path / "snapshot"
    restored = tmp_path / "restored"
    for origin, target in ((source, snapshot), (snapshot, restored)):
        result = backup("controller", origin, target)
        assert result.returncode == 0, result.stderr

    with closing(Store(str(restored / "cluster.db"))) as store:
        assert store.get_run_status(run.id) == "succeeded"
        assert store.get_events(run.id) == [{**event, "task_id": None}]
    for path in (artifact, workspace_file):
        assert hashlib.sha256((restored / path).read_bytes()).digest() == hashlib.sha256(marker).digest()


@pytest.mark.parametrize("journal_in_workspace", [False, True])
def test_worker_backup_restores_receipt_without_repeating_append(tmp_path, journal_in_workspace):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    journal = (workspace if journal_in_workspace else tmp_path) / "receipts.db"
    args = {"path": "result.txt", "content": "record\n", "append": True}
    remote = RemoteWorkspace(DeviceHub(), "device", str(workspace))
    operation = remote.operation_key("write_file", args, "backup-write", "run_backup", "task_backup")
    call = {
        "id": "first", "op": "fs.write", "args": {**args, "workspace": str(workspace)},
        "operation": operation,
    }
    first = asyncio.run(Worker([workspace], journal_path=journal).handle_call("device", call))
    assert first["ok"]

    snapshot = tmp_path / "backup"
    result = backup("worker", workspace, journal, snapshot)
    assert result.returncode == 0, result.stderr
    assert (snapshot / "workspace" / "result.txt").read_bytes() == b"record\n"
    assert not (snapshot / "workspace" / "receipts.db").exists()

    workspace.rename(tmp_path / "original-workspace")
    if not journal_in_workspace:
        journal.rename(tmp_path / "original.db")
    (snapshot / "workspace").rename(workspace)
    (snapshot / "worker-receipts.db").rename(journal)
    restored = Worker([workspace], journal_path=journal)
    lookup = {"id": "lookup", "op": "operation.status", "operation": operation}
    reply = asyncio.run(restored.handle_call("device", lookup))
    assert reply["result"] == {"status": "confirmed", "result": first["result"]}
    duplicate = asyncio.run(restored.handle_call("device", {**call, "id": "retry"}))
    assert duplicate == {**first, "id": "retry"}
    assert (workspace / "result.txt").read_bytes() == b"record\n"


def test_controller_backup_includes_committed_rows_from_wal(tmp_path):
    source = tmp_path / "controller"
    (source / "artifacts").mkdir(parents=True)
    (source / "workspace").mkdir()
    db_path = source / "cluster.db"
    run = RunState(id="run_wal", goal="检查 WAL", budget=Budget(), status="succeeded")
    with closing(Store(str(db_path))):
        pass
    with closing(sqlite3.connect(db_path)) as settings_db:
        assert settings_db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    with closing(Store(str(db_path))) as store:
        store.create_run(run)
        assert db_path.with_name("cluster.db-wal").stat().st_size > 0
        result = backup("controller", source, tmp_path / "snapshot")
        assert result.returncode == 0, result.stderr

    with closing(Store(str(tmp_path / "snapshot" / "cluster.db"))) as store:
        assert store.get_run_status(run.id) == "succeeded"


def test_backup_rejects_existing_destination_or_copy_into_workspace(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    journal = tmp_path / "receipts.db"
    Worker([workspace], journal_path=journal)
    existing = tmp_path / "existing"
    existing.mkdir()
    marker = existing / "keep.txt"
    marker.write_bytes(b"keep")
    nested = workspace / "recursive"

    result = backup("worker", workspace, journal, existing)
    assert result.returncode != 0 and "already exists" in result.stderr
    assert list(existing.iterdir()) == [marker]
    assert marker.read_bytes() == b"keep"
    result = backup("worker", workspace, journal, nested)
    assert result.returncode != 0 and "inside a source directory" in result.stderr
    assert not nested.exists()


def test_backup_rejects_wrong_database_without_leaving_snapshot(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    db_path = tmp_path / "cluster.db"
    with closing(Store(str(db_path))):
        pass
    destination = tmp_path / "backup"

    result = backup("worker", workspace, db_path, destination)
    assert result.returncode != 0 and "receipts" in result.stderr
    assert not destination.exists()
