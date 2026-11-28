import asyncio
import json

import httpx
import pytest

from mvp.app import main
from mvp.app.approvals import ApprovalManager
from mvp.app.bus import EventBus
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, now
from mvp.app.orchestrator import Orchestrator
from mvp.app.store import Store
from mvp.worker.agent import Worker
from test_remote_operations import WorkerSocket


@pytest.mark.parametrize("interruption", [
    "waiting", "approved", "expired", "approved-expired", "cancelled", "arguments", "workspace", "confirmed",
])
def test_command_approval_across_restart(lifecycle_runner, tmp_path, monkeypatch, interruption):
    runner = lifecycle_runner
    runner.settings.command_approval = True
    runner.settings.shell_enabled = True
    run = RunState(id="run_approval", goal="记录核对结果", budget=Budget(), status="failed", deadline_at=now() + 60)
    task = TaskState(id="task_approval", run_id=run.id, order=0, title="记录", instruction="追加记录",
                     capability="code", status="failed")
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    steps = []
    output = runner.settings.workspace_dir / "log.txt"

    async def model(messages, tools, *, step, **kwargs):
        steps.append(step)
        if step == 0:
            return LLMResponse(tool_calls=[ToolCall("command", "run_command", {"command": "echo OK>>log.txt"})])
        return LLMResponse(content="检查完成")

    monkeypatch.setattr(runner.llm, "chat", model)
    stopped_before_dispatch = interruption in ("approved", "approved-expired", "cancelled", "arguments", "workspace")

    async def scenario():
        waiting, approved_wait, tool_finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
        publish, request = runner.bus.publish, runner.approvals.request

        async def track(run_id, event, *args, **kwargs):
            saved = await publish(run_id, event, *args, **kwargs)
            if event == "tool.approval_required":
                waiting.set()
            if event == "tool.result" and interruption == "confirmed":
                tool_finished.set()
                await asyncio.Event().wait()
            return saved

        async def gate(*args, **kwargs):
            answer = await request(*args, **kwargs)
            if answer and stopped_before_dispatch:
                approved_wait.set()
                await asyncio.Event().wait()
            return answer

        monkeypatch.setattr(runner.bus, "publish", track)
        monkeypatch.setattr(runner.approvals, "request", gate)
        async with asyncio.timeout(5):
            assert await runner.resume(run.id)
            await waiting.wait()
            pending = runner.approvals.list_pending(run.id)[0]
            if stopped_before_dispatch or interruption == "confirmed":
                assert await runner.approvals.resolve(pending["id"], True)
                await (tool_finished if interruption == "confirmed" else approved_wait).wait()
            if interruption == "cancelled":
                assert await runner.cancel(run.id)
            else:
                await runner.shutdown()
            assert output.exists() == (interruption == "confirmed")

            if interruption == "arguments":
                saved = runner.store.load_run_state(run.id).tasks[0]
                function = saved.checkpoint["messages"][-1]["tool_calls"][0]["function"]
                function["arguments"] = json.dumps({"command": "echo CHANGED>>log.txt"})
                runner.store.update_task(saved)
            if interruption == "workspace":
                changed = tmp_path / "changed"
                changed.mkdir()
                runner.settings.workspace_dir = changed
            runner.settings.command_approval = False

            restarted_store = Store(str(tmp_path / "test.db"))
            restarted_bus = EventBus(restarted_store)
            restarted_approvals = ApprovalManager(restarted_bus)
            restarted = Orchestrator(restarted_store, restarted_bus, runner.llm, runner.registry, runner.settings,
                                     approvals=restarted_approvals)
            try:
                if interruption in ("expired", "approved-expired"):
                    with restarted_store._conn:
                        restarted_store._conn.execute("UPDATE approvals SET expires_at=? WHERE id=?", (now() - 1, pending["id"]))
                if interruption == "waiting":
                    assert [item["id"] for item in restarted_approvals.list_pending(run.id)] == [pending["id"]]
                else:
                    assert not restarted_approvals.list_pending(run.id)
                if interruption == "cancelled":
                    assert await restarted.resume(run.id)
                else:
                    assert await restarted.recover_interrupted_runs() == [run.id]
                parent = restarted._run_tasks[run.id]

                monkeypatch.setattr(main, "approvals", restarted_approvals)
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=main.app), base_url="http://test",
                    headers={"Authorization": "Bearer test-token"},
                ) as client:
                    url = f"/api/approvals/{pending['id']}"
                    if interruption == "waiting":
                        listing = await client.get("/api/approvals", params={"run_id": run.id})
                        assert listing.json()["approvals"] == [pending]
                        assert (await client.post(url, json={"approved": True, "scope": "run"})).status_code == 422
                    decision = await client.post(url, json={"approved": True})
                    if interruption in ("expired", "cancelled"):
                        assert decision.status_code == (410 if interruption == "expired" else 409)
                    else:
                        assert decision.status_code == 200
                        assert (await client.post(url, json={"approved": True})).json() == decision.json()
                        assert (await client.post(url, json={"approved": False})).status_code == 409
                    await parent
                    if interruption in ("waiting", "approved", "confirmed"):
                        assert (await client.post(url, json={"approved": True})).json() == decision.json()
            finally:
                await restarted.shutdown()
                restarted_store.close()

        refreshed = runner.store.load_run_state(run.id)
        if interruption in ("arguments", "workspace"):
            assert refreshed.status == "failed"
            assert "目标或参数" in refreshed.tasks[0].error
            assert steps == [0]
        else:
            assert refreshed.status == "succeeded"
            assert steps == [0, 1]
        if interruption in ("waiting", "approved", "confirmed"):
            assert output.read_text().strip() == "OK"
        else:
            assert not output.exists()
            assert not (runner.settings.workspace_dir / "log.txt").exists()
        events = runner.store.get_events(run.id)
        requests = [event for event in events if event["type"] == "tool.approval_required"]
        assert len(requests) == 1
        assert requests[0]["payload"]["operation_id"] == pending["operation_id"]
        resolutions = [event for event in events if event["type"] == "tool.approval_resolved"]
        assert len(resolutions) == (0 if interruption == "expired" else 1)
        assert not restarted_approvals._waiters

    asyncio.run(scenario())


@pytest.mark.parametrize("interruption", ["before-write", "after-write"])
def test_approved_remote_command_reconciles_without_redispatch(lifecycle_runner, tmp_path, monkeypatch, interruption):
    runner = lifecycle_runner
    runner.settings.command_approval = True
    runner.settings.shell_enabled = True
    root = runner.settings.workspace_dir
    journal = tmp_path / "worker-receipts.db"
    run = RunState(
        id="run_remote", goal="记录设备核对结果", budget=Budget(), status="failed", deadline_at=now() + 60,
        cluster={"device": {"id": "device", "workspace": str(root)}},
    )
    task = TaskState(
        id="task_remote", run_id=run.id, order=0, title="记录", instruction="追加记录", capability="code", status="failed",
    )
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    steps = []

    async def model(messages, tools, *, step, **kwargs):
        steps.append(step)
        if step == 0:
            return LLMResponse(tool_calls=[ToolCall("command", "run_command", {"command": "echo OK>>log.txt"})])
        return LLMResponse(content="检查完成")

    monkeypatch.setattr(runner.llm, "chat", model)
    monkeypatch.setenv("DEVICE_WAIT_SEC", "0")

    async def scenario():
        queue = await runner.bus.subscribe(run.id)
        first = WorkerSocket(runner.devices, Worker([root], journal_path=journal), runner.store, interruption)
        await first.connect()
        async with asyncio.timeout(5):
            assert await runner.resume(run.id)
            parent = runner._run_tasks[run.id]
            while True:
                event = await queue.get()
                if event["type"] == "tool.approval_required":
                    break
            pending = event["payload"]
            assert not first.sent
            assert pending["target"] == {"device_id": "device", "workspace": str(root), "cwd": "."}
            await runner.approvals.resolve(pending["id"], True)
            await parent
            assert [payload["op"] for payload in first.sent] == ["shell.run"]
            assert first.sent[0]["operation"]["id"] == pending["operation_id"]
            saved = runner.store.load_run_state(run.id)
            assert saved.status == "failed"
            assert saved.tasks[0].checkpoint["pending_batch"]["calls"][0]["status"] == "unknown"

            restarted_store = Store(str(tmp_path / "test.db"))
            bus = EventBus(restarted_store)
            approvals = ApprovalManager(bus)
            restarted = Orchestrator(restarted_store, bus, runner.llm, runner.registry, runner.settings, approvals=approvals)
            try:
                second = WorkerSocket(restarted.devices, Worker([root], journal_path=journal), restarted_store)
                await second.connect()
                assert (await approvals.resolve(pending["id"], True))["dispatched_at"] is not None
                assert await restarted.resume(run.id)
                await restarted._run_tasks[run.id]
                assert [payload["op"] for payload in second.sent] == ["operation.status"]
                assert not approvals.list_pending(run.id)
            finally:
                await restarted.shutdown()
                restarted_store.close()

        output = root / "log.txt"
        saved = runner.store.load_run_state(run.id)
        if interruption == "after-write":
            assert output.read_text().strip() == "OK"
            assert saved.status == "succeeded"
            assert steps == [0, 1]
        else:
            assert not output.exists()
            assert saved.status == "failed"
            assert "结果未知" in saved.tasks[0].error
            assert steps == [0]

    asyncio.run(scenario())
