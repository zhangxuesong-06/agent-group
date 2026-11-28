import asyncio

import pytest

from mvp.app.bus import EventBus
from mvp.app import main
from mvp.app.devices import DeviceBusy, DeviceDisconnected, DeviceHub, RemoteWorkspace
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, now
from mvp.app.orchestrator import Orchestrator
from mvp.app.store import Store
from mvp.worker.agent import Worker
from test_devices_ws import FakeWebSocket, paired_device


class WorkerSocket(FakeWebSocket):
    def __init__(self, hub, worker, store, interruption=None, *, legacy=False):
        super().__init__()
        self.hub = hub
        self.worker = worker
        self.store = store
        self.interruption = interruption
        self.legacy = legacy

    async def connect(self):
        if self.legacy:
            await self.hub.attach("device", self)
        else:
            await self.hub.attach("device", self, capabilities=["operation_receipts_v1"])

    async def send_json(self, payload):
        await super().send_json(payload)
        operation = payload["op"]
        if operation == "fs.write":
            task = self.store.load_run_state("run_remote").tasks[0]
            entries = task.checkpoint["pending_batch"]["calls"]
            index = 1 if payload["args"]["content"] == "B" else 0
            entry = entries[index]
            assert entry["status"] == "dispatched"
            if not self.legacy:
                assert payload["operation"]["id"] == entry["id"]
        if self.interruption == "before-write":
            await self.hub.detach("device", self)
            return
        if self.legacy:
            result = await self.worker.handle(operation, payload["args"])
            reply = {"type": "result", "id": payload["id"], "ok": True, "result": result}
        else:
            reply = await self.worker.handle_call("device", payload)
        if self.interruption == "after-write" or (
            self.interruption == "partial-batch" and operation == "fs.write" and payload["args"]["content"] == "B"
        ):
            await self.hub.detach("device", self)
        else:
            self.hub.resolve("device", reply)


@pytest.mark.parametrize("interruption", [
    "before-dispatch", "before-write", "after-write", "after-receipt", "legacy", "partial-batch",
])
def test_restart_reconciles_append_without_resending(lifecycle_runner, tmp_path, monkeypatch, interruption):
    runner = lifecycle_runner
    root = runner.settings.workspace_dir
    journal = tmp_path / "worker-receipts.db"
    run = RunState(
        id="run_remote", goal="记录核对结果", budget=Budget(), status="failed", deadline_at=now() + 60,
        cluster={"device": {"id": "device", "workspace": str(root)}},
    )
    task = TaskState(
        id="task_remote", run_id=run.id, order=0, title="记录", instruction="追加记录", capability="writing",
        status="failed",
    )
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    monkeypatch.setenv("DEVICE_WAIT_SEC", "0")
    model_steps = []
    contents = "AB" if interruption == "partial-batch" else "A"

    async def model(messages, tools, *, step, **kwargs):
        model_steps.append(step)
        if step == 0:
            return LLMResponse(tool_calls=[
                ToolCall(f"write-{letter}", "write_file", {"path": "log.txt", "content": letter, "append": True})
                for letter in contents
            ])
        assert [m["tool_call_id"] for m in messages if m["role"] == "tool"] == [f"write-{letter}" for letter in contents]
        return LLMResponse(content="记录完成")

    publish = runner.bus.publish

    async def stop_after_receipt(run_id, event, *args, **kwargs):
        result = await publish(run_id, event, *args, **kwargs)
        if interruption == "after-receipt" and event == "tool.result":
            raise RuntimeError("一次性中断发生在批次提交前")
        return result

    monkeypatch.setattr(runner.llm, "chat", model)
    monkeypatch.setattr(runner.bus, "publish", stop_after_receipt)

    async def scenario():
        legacy = interruption == "legacy"
        trigger = "after-write" if legacy else interruption
        first = WorkerSocket(
            runner.devices, Worker([root], journal_path=None if legacy else journal), runner.store,
            trigger if trigger in ("before-write", "after-write", "partial-batch") else None, legacy=legacy,
        )
        if interruption != "before-dispatch":
            await first.connect()
        async with asyncio.timeout(5):
            assert await runner.resume(run.id)
            await runner._run_tasks[run.id]
            failed = runner.store.load_run_state(run.id)
            assert failed.status == "failed"
            entries = failed.tasks[0].checkpoint["pending_batch"]["calls"]
            assert [entry["status"] for entry in entries] == {
                "before-dispatch": ["pending"], "before-write": ["unknown"],
                "after-write": ["unknown"], "after-receipt": ["confirmed"], "legacy": ["unknown"],
                "partial-batch": ["confirmed", "unknown"],
            }[interruption]

            monkeypatch.setattr(runner.bus, "publish", publish)
            restarted_store = Store(str(tmp_path / "test.db"))
            try:
                restarted = Orchestrator(
                    restarted_store, EventBus(restarted_store), runner.llm, runner.registry, runner.settings,
                )
                second = WorkerSocket(restarted.devices, Worker([root], journal_path=journal), restarted_store)
                await second.connect()
                assert await restarted.resume(run.id)
                await restarted._run_tasks[run.id]
            finally:
                restarted_store.close()

        saved = runner.store.load_run_state(run.id)
        history = runner.store.get_events(run.id)
        related = [[event for event in history if event["payload"].get("operation_id") == entry["id"]]
                   for entry in entries]
        assert all(any(event["type"] == "tool.called" for event in events) for events in related)
        expected_resends = ["fs.write"] if interruption == "before-dispatch" else []
        assert [payload["op"] for payload in second.sent if payload["op"] == "fs.write"] == expected_resends
        if interruption in ("before-write", "legacy"):
            assert saved.status == "failed"
            assert "结果未知" in saved.tasks[0].error
            if interruption == "legacy":
                assert (root / "log.txt").read_text() == "A"
                assert not second.sent
            else:
                assert not (root / "log.txt").exists()
            assert model_steps == [0]
        else:
            assert saved.status == "succeeded"
            assert (root / "log.txt").read_text() == contents
            assert model_steps == [0, 1]
            assert all(any(event["type"] == "tool.result" for event in events) for events in related)

    asyncio.run(scenario())


def test_worker_reuses_receipt_only_for_bound_operation(tmp_workspace, tmp_path):
    journal = tmp_path / "receipts.db"
    args = {"path": "log.txt", "content": "A", "append": True}
    remote = RemoteWorkspace(DeviceHub(), "device", str(tmp_workspace))
    operation = remote.operation_key("write_file", args, "op_write", "run_remote", "task_remote")
    payload = {"id": "first", "op": "fs.write", "args": {**args, "workspace": str(tmp_workspace)},
               "operation": operation}

    async def scenario():
        worker = Worker([tmp_workspace], journal_path=journal)
        first = await worker.handle_call("device", payload)
        assert first["ok"]
        worker = Worker([tmp_workspace], journal_path=journal)
        duplicate = await worker.handle_call("device", {**payload, "id": "retry"})
        assert duplicate == {**first, "id": "retry"}
        lookup = {"id": "status", "op": "operation.status", "operation": operation}
        assert (await worker.handle_call("device", lookup))["result"]["status"] == "confirmed"
        assert (await worker.handle_call("other-device", lookup))["result"]["status"] == "unknown"
        wrong_run = {**lookup, "operation": {**operation, "run_id": "run_other"}}
        assert (await worker.handle_call("device", wrong_run))["result"]["status"] == "unknown"
        wrong_args = {**payload, "args": {**payload["args"], "path": "other.txt"}}
        assert not (await worker.handle_call("device", wrong_args))["ok"]
        assert (tmp_workspace / "log.txt").read_text() == "A"
        assert not (tmp_workspace / "other.txt").exists()

    asyncio.run(scenario())


@pytest.mark.parametrize("written", [False, True])
def test_reconnected_device_requires_bound_receipt_before_next_write(tmp_workspace, tmp_path, written):
    async def scenario():
        hub = DeviceHub()
        journal = tmp_path / "receipts.db"
        remote = RemoteWorkspace(hub, "device", str(tmp_workspace))

        class ReceiptSocket(FakeWebSocket):
            def __init__(self, disconnect=False):
                super().__init__()
                self.worker = Worker([tmp_workspace], journal_path=journal)
                self.disconnect = disconnect

            async def send_json(self, payload):
                await super().send_json(payload)
                reply = await self.worker.handle_call("device", payload) if not self.disconnect or written else None
                if self.disconnect:
                    await hub.detach("device", self)
                else:
                    hub.resolve("device", reply, self)

        first = ReceiptSocket(disconnect=True)
        await hub.attach("device", first, capabilities=first.worker.capabilities)
        args = {"path": "log.txt", "content": "A", "append": True}
        binding = remote.operation_key("write_file", args, "op_a", "run_remote", "task_remote")
        with pytest.raises(DeviceDisconnected):
            await remote.call("write_file", args, operation=binding)

        second = ReceiptSocket()
        await hub.attach("device", second, capabilities=second.worker.capabilities)
        args = {**args, "content": "B"}
        next_binding = remote.operation_key("write_file", args, "op_b", "run_remote", "task_remote")
        if written:
            await remote.call("write_file", args, operation=next_binding)
            assert (tmp_workspace / "log.txt").read_text() == "AB"
        else:
            with pytest.raises(DeviceBusy, match="结果未知"):
                await remote.call("write_file", args, operation=next_binding)
            assert not (tmp_workspace / "log.txt").exists()
        assert second.sent[0]["operation"] == binding
        assert [payload["op"] for payload in second.sent] == (
            ["operation.status", "fs.write"] if written else ["operation.status"]
        )

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_worker_socket_routes_bound_receipt(client, paired_device, tmp_workspace, tmp_path):
    device, token = paired_device
    worker = Worker([tmp_workspace], journal_path=tmp_path / "receipts.db")
    remote = RemoteWorkspace(main.device_hub, device["id"], str(tmp_workspace))
    args = {"path": "log.txt", "content": "A", "append": True}
    operation = remote.operation_key("write_file", args, "op_ws", "run_remote", "task_remote")

    async def request():
        return await remote.call("write_file", args, operation=operation)

    with client.websocket_connect(f"/api/worker/ws?token={token}") as socket:
        socket.send_json({"type": "hello", "workspaces": [str(tmp_workspace)], "capabilities": worker.capabilities})
        assert socket.receive_json()["type"] == "welcome"
        socket.send_json({"type": "heartbeat"})
        assert socket.receive_json()["type"] == "pong"
        fulfilled = client.portal.start_task_soon(request)
        invocation = socket.receive_json()
        reply = asyncio.run(worker.handle_call(device["id"], invocation))
        socket.send_json({**reply, "operation": {**operation, "task_id": "other-task"}, "result": "stale"})
        socket.send_json(reply)
        assert '"path": "log.txt"' in fulfilled.result(timeout=5)
    assert (tmp_workspace / "log.txt").read_text() == "A"
