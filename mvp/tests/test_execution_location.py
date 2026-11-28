import asyncio
import hashlib
import json

import httpx

from mvp.app import main
from mvp.app import tools
from mvp.app.devices import RemoteWorkspace
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, new_id, now
from mvp.worker.agent import Worker


def test_local_location_and_receipts_survive_in_history(lifecycle_runner, tmp_path, monkeypatch):
    runner = lifecycle_runner
    runner.settings.data_dir = tmp_path / "data"
    runner.settings.artifact_dir = runner.settings.data_dir / "artifacts"
    for name, value in (("store", runner.store), ("settings", runner.settings), ("orchestrator", runner)):
        monkeypatch.setattr(main, name, value)
    for model in ("test-planner", "test-writer"):
        runner.store.upsert_provider(None, model, "http://test", "", model)
    contents = "集群验收\n"
    digest = hashlib.sha256(contents.encode()).hexdigest()

    async def plan(run):
        return [TaskState(
            id=new_id("task"), run_id=run.id, order=0, title="验收",
            instruction="生成验收文件", capability="writing",
        )]

    async def chat(messages, tools, *, step=None, **kwargs):
        if step == 0:
            return LLMResponse(tool_calls=[
                ToolCall("write", "write_file", {"path": "check/../cluster-check.txt", "content": contents}),
                ToolCall("save", "save_artifact", {"name": "cluster-check.txt", "content": contents}),
            ])
        return LLMResponse(content="验收文件已生成")

    monkeypatch.setattr(runner, "_plan", plan)
    monkeypatch.setattr(runner.llm, "chat", chat)

    async def scenario():
        transport = httpx.ASGITransport(app=main.app)
        async with (
            httpx.AsyncClient(transport=transport, base_url="http://test") as desktop,
            httpx.AsyncClient(transport=transport, base_url="http://test") as phone,
        ):
            for client in (desktop, phone):
                assert (await client.post("/api/auth/login", json={"token": "test-token"})).status_code == 200
            headers = {"X-Requested-With": "XMLHttpRequest"}
            response = await phone.post("/api/runs", json={"goal": "生成验收文件"}, headers=headers)
            assert response.status_code == 201
            run_id = response.json()["run_id"]
            await asyncio.wait_for(asyncio.gather(*runner._bg), 5)
            run = (await desktop.get(f"/api/runs/{run_id}")).json()
            location = {"device_id": None, "device_name": "服务器本机", "workspace": str(runner.settings.workspace_dir)}
            assert run["cluster"]["location"] == location
            assert run["status"] == "succeeded"
            assert (runner.settings.workspace_dir / "cluster-check.txt").read_bytes() == contents.encode()
            events = runner.store.get_events(run_id)
            called = [event["payload"] for event in events if event["type"] == "tool.called"]
            results = [event["payload"] for event in events if event["type"] == "tool.result"]
            assert [event["operation_id"] for event in called] == [event["operation_id"] for event in results]
            assert len({event["operation_id"] for event in called}) == 2
            assert called[0]["args"]["path"] == "check/../cluster-check.txt"
            assert results[0]["receipt"] == {**location, "path": "cluster-check.txt", "sha256": digest}
            assert results[1]["receipt"]["artifact"] == "cluster-check.txt"

            artifacts = (await phone.get(f"/api/runs/{run_id}/artifacts")).json()["artifacts"]
            assert artifacts == [{"name": "cluster-check.txt", "size": len(contents.encode())}]
            download = await phone.get(f"/api/runs/{run_id}/artifacts/cluster-check.txt")
            assert download.status_code == 200
            assert hashlib.sha256(download.content).hexdigest() == results[1]["receipt"]["sha256"]

            runner.settings.workspace_dir = tmp_path / "new-workspace"
            runner.settings.workspace_dir.mkdir()
            history = (await desktop.get("/api/runs")).json()["runs"]
            assert next(item for item in history if item["id"] == run_id)["cluster"]["location"] == location
            rerun = await desktop.post(f"/api/runs/{run_id}/rerun", headers=headers)
            assert rerun.status_code == 409
            assert "工作区" in rerun.json()["detail"]

    asyncio.run(scenario())


def test_remote_receipt_reports_worker_location_and_command_evidence(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    root = runner.settings.workspace_dir
    worker = Worker([root])
    runner.settings.shell_enabled = True

    async def call(device_id, operation, args, timeout):
        assert device_id == "test-device"
        return await worker.handle(operation, args)

    monkeypatch.setattr(runner.devices, "call", call)

    async def scenario():
        location = {"device_id": "test-device", "device_name": "原设备名", "workspace": str(root)}
        ctx = tools.build_context(
            runner.store, runner.settings, "run_remote", "task_remote",
            remote=RemoteWorkspace(runner.devices, "test-device", str(root)), location=location,
        )
        receipt = {}
        await tools.call("write_file", {"path": "files/../cluster-check.txt", "content": "first\n"}, ctx, receipt=receipt)
        assert receipt == {**location, "path": "cluster-check.txt", "sha256": hashlib.sha256(b"first\n").hexdigest()}

        receipt = {}
        result = await tools.call("run_command", {
            "command": "echo checked>cluster-check.txt",
            "verify_paths": ["cluster-check.txt", "absent.txt"],
        }, ctx, receipt=receipt)
        assert json.loads(result)["exit_code"] == receipt["exit_code"] == 0
        assert receipt["workspace"] == str(root)
        assert receipt["path"] == "."
        assert receipt["file_evidence"] == [{
            "path": "cluster-check.txt", "before": hashlib.sha256(b"first\n").hexdigest(),
            "after": hashlib.sha256((root / "cluster-check.txt").read_bytes()).hexdigest(),
        }]

    asyncio.run(scenario())


def test_remote_rerun_snapshots_renamed_device_without_rewriting_history(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    for name, value in (("store", runner.store), ("orchestrator", runner), ("device_hub", runner.devices)):
        monkeypatch.setattr(main, name, value)
    monkeypatch.setattr(runner.devices, "online", lambda device_id: True)
    root = str(runner.settings.workspace_dir)
    device = runner.store.create_device("原设备名", "test-hash")
    runner.store.update_device(device["id"], workspaces=[root])

    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=main.app), base_url="http://test",
            headers={"Authorization": "Bearer test-token"},
        ) as client:
            created = await client.post("/api/runs", json={"goal": "检查报告", "device_id": device["id"]})
            assert created.status_code == 201
            first_id = created.json()["run_id"]
            await asyncio.wait_for(asyncio.gather(*runner._bg), 5)
            runner.store.update_device(device["id"], name="新设备名")
            rerun = await client.post(f"/api/runs/{first_id}/rerun")
            assert rerun.status_code == 201
            second_id = rerun.json()["run_id"]
            await asyncio.wait_for(asyncio.gather(*runner._bg), 5)
            runs = {item["id"]: item for item in (await client.get("/api/runs")).json()["runs"]}
            expected = {"device_id": device["id"], "workspace": root}
            assert runs[first_id]["cluster"]["location"] == {**expected, "device_name": "原设备名"}
            assert runs[second_id]["cluster"]["location"] == {**expected, "device_name": "新设备名"}

    asyncio.run(scenario())


def test_legacy_run_records_location_when_dispatching_a_new_round(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = RunState(id="run_legacy", goal="整理结果", status="succeeded", budget=Budget(), deadline_at=now())
    runner.store.create_run(run)

    async def lead(*args, **kwargs):
        return {"action": "team", "reply": "交给专家团", "guides": [], "tasks": [
            {"title": "复核", "instruction": "复核结果", "capability": "analysis", "depends_on": []},
        ]}

    monkeypatch.setattr(runner, "_lead_decision", lead)

    async def scenario():
        async with asyncio.timeout(5):
            async for _ in runner.front_chat(run.id, "请复核"):
                pass
            await asyncio.gather(*runner._bg)
        history = runner.store.get_run(run.id)
        assert "location" not in history["cluster"]
        assert history["cluster"]["round_location"] == {
            "device_id": None, "device_name": "服务器本机", "workspace": str(runner.settings.workspace_dir),
        }
        round_event = next(event for event in runner.store.get_events(run.id) if event["type"] == "round.started")
        assert round_event["payload"]["location"] == history["cluster"]["round_location"]

    asyncio.run(scenario())
