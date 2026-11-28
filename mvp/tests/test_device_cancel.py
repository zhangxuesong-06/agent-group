import asyncio
import json
import socket as net_socket
import sys

import pytest
import uvicorn
import websockets

from mvp.app import devices, main
from mvp.app.devices import DeviceHub, OPERATION_CANCEL, hash_worker_token, new_worker_token
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, now
from mvp.worker import agent
from mvp.worker.agent import Worker, run_session


class FakeWebSocket:
    def __init__(self, hub=None, device_id="device"):
        self.hub = hub
        self.device_id = device_id
        self.sent = []

    async def send_json(self, payload):
        self.sent.append(payload)
        if payload.get("type") == "cancel" and self.hub is not None:
            self.hub.resolve_cancel(
                self.device_id,
                {
                    "type": "cancel_ack",
                    "id": payload["id"],
                    "status": "cancelled",
                    "operation": payload.get("operation"),
                },
                self,
            )

    async def close(self, code=1000, reason=""):
        return None


def operation(operation_id):
    return {
        "id": operation_id,
        "run_id": "run_device_cancel",
        "task_id": "task_device_cancel",
        "digest": "digest",
    }


@pytest.mark.parametrize("cancel_queued", [False, True])
def test_device_mutations_are_serial_and_queued_cancelled(tmp_path, cancel_queued):
    async def scenario():
        hub = DeviceHub()
        ws = FakeWebSocket(hub)
        worker = Worker([tmp_path])
        await hub.attach("device", ws, capabilities=[OPERATION_CANCEL])
        states = []

        async def deliver(payload):
            reply = await worker.handle_call("device", payload)
            assert reply["ok"]
            hub.resolve("device", reply, ws)

        async def on_state(status, payload):
            states.append((status, payload))

        first = asyncio.create_task(
            hub.call(
                "device",
                "fs.write",
                {"workspace": str(tmp_path), "path": "log.txt", "content": "A", "append": True},
                operation=operation("op_a"),
                on_state=on_state,
            )
        )
        while len(ws.sent) < 1:
            await asyncio.sleep(0)
        second = asyncio.create_task(
            hub.call(
                "device",
                "fs.write",
                {"workspace": str(tmp_path), "path": "log.txt", "content": "B", "append": True},
                operation=operation("op_b"),
                on_state=on_state,
            )
        )
        await asyncio.sleep(0)
        assert [payload["args"]["content"] for payload in ws.sent] == ["A"]
        assert ("queued", {"operation_id": "op_b"}) in states
        if cancel_queued:
            second.cancel()
            with pytest.raises(asyncio.CancelledError):
                await second
            assert ("cancelled", {"operation_id": "op_b", "phase": "queued"}) in states
        await deliver(ws.sent[0])
        assert (await first)["path"] == "log.txt"
        if not cancel_queued:
            while len(ws.sent) < 2:
                await asyncio.sleep(0)
            await deliver(ws.sent[1])
            assert (await second)["path"] == "log.txt"
        assert (tmp_path / "log.txt").read_text() == ("A" if cancel_queued else "AB")

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_active_mutation_cancellation_waits_for_worker_ack():
    async def scenario():
        hub = DeviceHub()
        ws = FakeWebSocket(hub)
        await hub.attach("device", ws, capabilities=[OPERATION_CANCEL])
        states = []

        async def on_state(status, payload):
            states.append((status, payload))

        call = asyncio.create_task(
            hub.call(
                "device",
                "shell.run",
                {"workspace": "C:/work", "command": "long"},
                operation=operation("op_running"),
                on_state=on_state,
            )
        )
        while len(ws.sent) < 1:
            await asyncio.sleep(0)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert [payload["type"] for payload in ws.sent] == ["call", "cancel"]
        assert ("cancelling", {"operation_id": "op_running"}) in states
        assert ("cancelled", {"operation_id": "op_running", "phase": "worker"}) in states

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["legacy", "disconnect", "wrong-binding"])
def test_unconfirmed_active_cancellation_stays_unknown(monkeypatch, mode):
    monkeypatch.setattr(devices, "CANCEL_ACK_TIMEOUT", 0.05)

    async def scenario():
        hub = DeviceHub()
        states = []

        class UnconfirmedSocket(FakeWebSocket):
            async def send_json(self, payload):
                await super().send_json(payload)
                if payload["type"] != "cancel":
                    return
                if mode == "disconnect":
                    await hub.detach("device", self)
                else:
                    hub.resolve_cancel("device", {
                        "id": payload["id"], "status": "cancelled", "operation": operation("different"),
                    }, self)

        ws = UnconfirmedSocket()
        capabilities = [] if mode == "legacy" else [OPERATION_CANCEL, devices.OPERATION_RECEIPTS]
        await hub.attach("device", ws, capabilities=capabilities)

        async def on_state(status, payload):
            states.append((status, payload))

        call = asyncio.create_task(
            hub.call(
                "device",
                "shell.run",
                {"workspace": "C:/work", "command": "long"},
                operation=operation("op_legacy"),
                on_state=on_state,
            )
        )
        while len(ws.sent) < 1:
            await asyncio.sleep(0)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        reason = {
            "legacy": "Worker 不支持取消确认",
            "disconnect": "设备断开，无法确认操作停止",
            "wrong-binding": "等待 Worker 取消确认超时",
        }[mode]
        assert states[-1] == ("unknown", {"operation_id": "op_legacy", "reason": reason})
        assert [payload["type"] for payload in ws.sent] == (["call"] if mode == "legacy" else ["call", "cancel"])

    asyncio.run(scenario())


def test_worker_cancels_process_tree_and_confirms_exit(tmp_path):
    async def scenario():
        worker = Worker([tmp_path])
        child = "from pathlib import Path; import time; Path('started').touch(); time.sleep(30)"
        command = f'"{sys.executable}" -c "{child}"'
        running = asyncio.create_task(
            worker.handle_call(
                "device",
                {
                    "type": "call",
                    "id": "call_long",
                    "op": "shell.run",
                    "args": {"workspace": str(tmp_path), "command": command},
                },
            )
        )
        async with asyncio.timeout(5):
            while not (tmp_path / "started").exists():
                await asyncio.sleep(0.01)
            process = worker.active_calls["call_long"]
            acknowledgement = await worker.cancel_call("call_long")
            reply = await running
        assert acknowledgement["status"] == "cancelled"
        assert process.returncode is not None
        assert reply["ok"] is False
        assert "取消" in reply["error"]
        assert "call_long" not in worker.active_calls

    asyncio.run(scenario())


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job launcher only")
@pytest.mark.parametrize("failure", ["assign", "cancel-before-assign"])
def test_windows_launcher_closes_stdin_when_starting_is_aborted(tmp_path, monkeypatch, failure):
    async def scenario():
        process = None
        spawn = asyncio.create_subprocess_exec
        created = asyncio.Event()
        release = asyncio.Event()

        async def create_process(*args, **kwargs):
            nonlocal process
            process = await spawn(*args, **kwargs)
            communicate = process.communicate

            async def communicate_legacy(input=None):
                if input is None:
                    await process.wait()
                return await communicate(input)

            monkeypatch.setattr(process, "communicate", communicate_legacy)
            created.set()
            if failure == "cancel-before-assign":
                await release.wait()
            return process

        def reject_assignment(self, pid):
            assert failure == "assign"
            raise OSError("test assignment failure")

        monkeypatch.setattr(agent._WindowsJob, "assign", reject_assignment)
        monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
        worker = Worker([tmp_path])
        command = f'"{sys.executable}" -c "from pathlib import Path; Path(\'ran\').touch()"'
        running = asyncio.create_task(worker.run_command(str(tmp_path), {"command": command}))
        try:
            await asyncio.wait_for(created.wait(), 3)
            if failure == "cancel-before-assign":
                running.cancel()
                await asyncio.sleep(0)
                release.set()
                expected = agent.CommandCancelled
            else:
                expected = OSError
            done, _ = await asyncio.wait({running}, timeout=3)
            assert running in done, "launcher still waiting for stdin"
            with pytest.raises(expected):
                await running
            assert process.returncode == 1
            assert not (tmp_path / "ran").exists()
        finally:
            release.set()
            if process is not None and process.returncode is None:
                process.stdin.close()
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
                await asyncio.wait_for(process.wait(), 5)
            await asyncio.gather(running, return_exceptions=True)

    asyncio.run(scenario())


def test_new_connection_cannot_replace_worker_before_bound_cancel_ack():
    async def scenario():
        hub = DeviceHub()
        old_call_seen = asyncio.Event()
        old_cancel_seen = asyncio.Event()

        class OldSocket(FakeWebSocket):
            async def send_json(self, payload):
                self.sent.append(payload)
                if payload.get("type") == "cancel":
                    old_cancel_seen.set()
                else:
                    old_call_seen.set()

        old = OldSocket()
        await hub.attach("device", old, capabilities=[OPERATION_CANCEL])
        first = asyncio.create_task(
            hub.call(
                "device",
                "shell.run",
                {"workspace": "C:/work", "command": "first"},
                operation=operation("op_first"),
            )
        )
        try:
            await old_call_seen.wait()
            first.cancel()
            await old_cancel_seen.wait()
            new = FakeWebSocket()
            ack = {"id": old.sent[0]["id"], "status": "cancelled"}
            hub.resolve_cancel("device", ack, new)
            hub.resolve_cancel("device", {**ack, "operation": operation("other")}, old)
            with pytest.raises(RuntimeError, match="仍有写操作"):
                await hub.attach("device", new, capabilities=[OPERATION_CANCEL])
            assert not new.sent
            hub.resolve_cancel("device", ack, old)
            with pytest.raises(asyncio.CancelledError):
                await first
            await hub.attach("device", new, capabilities=[OPERATION_CANCEL])
            second = asyncio.create_task(hub.call("device", "fs.write", {}, wait=0))
            await asyncio.sleep(0)
            assert new.sent[0]["op"] == "fs.write"
            reply = {"id": new.sent[0]["id"], "ok": True, "result": "second"}
            hub.resolve("device", {**reply, "result": "stale"}, old)
            hub.resolve("device", reply, new)
            assert await second == "second"
        finally:
            await hub.detach("device")
            await asyncio.gather(first, return_exceptions=True)

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_reconnected_worker_keeps_mutations_paused_after_old_disconnect():
    async def scenario():
        hub = DeviceHub()
        old = FakeWebSocket()
        await hub.attach("device", old, capabilities=[OPERATION_CANCEL])
        first = asyncio.create_task(
            hub.call(
                "device",
                "shell.run",
                {"workspace": "C:/work", "command": "first"},
                operation=operation("op_first"),
            )
        )
        while len(old.sent) < 1:
            await asyncio.sleep(0)
        await hub.detach("device", old)

        new = FakeWebSocket()
        await hub.attach("device", new, capabilities=[OPERATION_CANCEL])
        second = asyncio.create_task(
            hub.call(
                "device",
                "fs.write",
                {"workspace": "C:/work", "path": "later", "content": "B"},
                operation=operation("op_second"),
                wait=0,
            )
        )
        with pytest.raises(devices.DeviceBusy, match="结果未知"):
            await second
        assert new.sent == []
        with pytest.raises(devices.DeviceDisconnected):
            await first

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_orchestrator_cancel_and_retry_preserves_remote_cancellation(
    lifecycle_runner, tmp_path, monkeypatch
):
    runner = lifecycle_runner
    runner.settings.command_approval = False
    runner.settings.shell_enabled = True
    root = runner.settings.workspace_dir
    token = new_worker_token()
    device_id = runner.store.create_device("test worker", hash_worker_token(token))["id"]
    run = RunState(
        id="run_device_cancel",
        goal="停止远程命令",
        budget=Budget(),
        status="failed",
        deadline_at=now() + 60,
        cluster={"device": {"id": device_id, "workspace": str(root)}},
    )
    task = TaskState(
        id="task_device_cancel",
        run_id=run.id,
        order=0,
        title="执行命令",
        instruction="执行并等待",
        capability="code",
        status="failed",
    )
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    worker = Worker([root], journal_path=tmp_path / "receipts.db")
    model_steps = []

    async def model(messages, tools, *, step, **kwargs):
        model_steps.append(step)
        command = f'"{sys.executable}" -c "import time; time.sleep(30)"'
        return LLMResponse(
            tool_calls=[ToolCall("command", "run_command", {"command": command})]
        )

    monkeypatch.setattr(runner.llm, "chat", model)
    monkeypatch.setattr(main, "store", runner.store)
    monkeypatch.setattr(main, "device_hub", runner.devices)

    async def scenario():
        with net_socket.socket() as server_socket:
            server_socket.bind(("127.0.0.1", 0))
            port = server_socket.getsockname()[1]
            uri = f"ws://127.0.0.1:{port}/api/worker/ws"
            server = uvicorn.Server(uvicorn.Config(main.app, lifespan="off", log_level="error"))
            serving = asyncio.create_task(server.serve(sockets=[server_socket]))
            worker_session = None
            try:
                async with asyncio.timeout(7):
                    while not server.started:
                        await asyncio.sleep(0.01)
                    worker_session = asyncio.create_task(
                        run_session(uri, token, worker, "test worker")
                    )
                    assert await runner.devices.wait_online(device_id, 3)
                    assert await runner.resume(run.id)
                    while not worker.active_calls:
                        await asyncio.sleep(0.01)
                    major = int(websockets.__version__.split(".", 1)[0])
                    header_key = "additional_headers" if major >= 14 else "extra_headers"
                    headers = {header_key: {"Authorization": f"Bearer {token}"}}
                    async with websockets.connect(uri, **headers) as replacement:
                        await replacement.send(json.dumps({"type": "hello", "name": "replacement", "workspaces": []}))
                        with pytest.raises(websockets.exceptions.ConnectionClosedError) as rejected:
                            await replacement.recv()
                        assert rejected.value.rcvd.code == 1013
                    assert runner.store.get_device(device_id)["workspaces"] == [str(root)]
                    assert worker.active_calls
                    assert await runner.cancel(run.id)
                    cancelled = runner.store.load_run_state(run.id)
                    assert cancelled.status == "cancelled"
                    assert await runner.resume(run.id)
                    await runner._run_tasks[run.id]
            finally:
                if worker_session is not None:
                    worker_session.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(worker_session, 5)
                server.should_exit = True
                await asyncio.wait_for(serving, 5)
                await runner.shutdown()
        saved = runner.store.load_run_state(run.id)
        assert saved.status == "failed"
        assert model_steps == [0]
        assert saved.tasks[0].checkpoint["pending_batch"]["calls"][0]["status"] == "cancelled"
        statuses = [
            event["payload"]["status"]
            for event in runner.store.get_events(run.id)
            if event["type"] == "device.operation"
        ]
        assert statuses == ["dispatched", "cancelling", "cancelled"]
        assert not worker.active_calls

    asyncio.run(scenario())
