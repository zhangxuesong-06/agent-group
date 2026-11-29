import asyncio
import json

import httpx
import pytest

from mvp.app import main
from mvp.app.devices import path_within
from mvp.app.models import (
    Budget,
    CreateRunRequest,
    LLMResponse,
    RunLocationInput,
    RunState,
    TaskState,
    ToolCall,
    new_id,
    now,
)
from mvp.worker.agent import Worker
from test_devices_ws import FakeWebSocket


def make_run(run_id="run_cross_device", local_workspace="/srv/controller-workspace"):
    local = {
        "device_id": None,
        "device_name": "服务器本机",
        "workspace": str(local_workspace),
    }
    return RunState(
        id=run_id,
        goal="跨设备只读盘点",
        status="running",
        budget=Budget(),
        deadline_at=now() + 60,
        cluster={"location": local, "locations": [local]},
    )


def test_authorized_path_check_uses_worker_path_semantics():
    assert path_within("C:/Work/Reports", "c:\\work")
    assert path_within("/srv/project/sub", "/srv/project")
    assert not path_within("C:/workspace-other", "C:/workspace")
    assert not path_within("/srv/Reports/sub", "/srv/reports")
    assert not path_within("C:work/reports", "C:/work")


def test_task_location_snapshot_persists_and_legacy_task_uses_run_location(
    lifecycle_runner,
):
    runner = lifecycle_runner
    run = make_run()
    remote = {
        "device_id": "device-a",
        "device_name": "书房电脑",
        "workspace": "D:/reports",
    }
    run.cluster["locations"].append(remote)

    tasks = runner._task_states_from_plan(
        run,
        [{
            "title": "读取书房目录",
            "instruction": "只读列出目录",
            "capability": "research",
            "location": remote,
        }],
        round_no=1,
    )
    assert tasks[0].location == remote
    run.tasks = tasks
    runner.store.create_run(run)
    runner.store.create_tasks(tasks)
    loaded = runner.store.load_run_state(run.id)
    assert loaded is not None
    assert loaded.tasks[0].location == remote

    legacy = TaskState(
        id=new_id("task"),
        run_id=run.id,
        order=1,
        title="旧任务",
        instruction="沿用运行位置",
        capability="research",
    )
    assert runner._task_location(run, legacy) == run.cluster["location"]


@pytest.mark.parametrize(("failure", "reason"), [
    ("outside-run", "本次运行"),
    ("offline", "离线"),
    ("revoked", "当前授权"),
])
def test_invalid_task_location_fails_before_agent_dispatch(lifecycle_runner, monkeypatch, failure, reason):
    runner = lifecycle_runner
    run = make_run("run_invalid_location", lifecycle_runner.settings.workspace_dir)
    device = runner.store.create_device("离线电脑", "hash-offline")
    root = runner.settings.workspace_dir / "authorized"
    root.mkdir()
    runner.store.update_device(device["id"], workspaces=[str(root)])
    remote = {
        "device_id": device["id"],
        "device_name": device["name"],
        "workspace": str(root),
    }
    invalid = remote if failure != "outside-run" else {
        "device_id": device["id"],
        "device_name": device["name"],
        "workspace": str(runner.settings.workspace_dir / "outside"),
    }
    if failure == "revoked":
        runner.store.update_device(device["id"], workspaces=[])
    run.cluster["locations"] = [run.cluster["location"], remote]
    blocked = TaskState(
        id="task_blocked_location",
        run_id=run.id,
        order=0,
        title="离线或越权目录",
        instruction="不要执行",
        capability="research",
        location=invalid,
    )
    local = TaskState(
        id="task_local_location",
        run_id=run.id,
        order=1,
        title="本机目录",
        instruction="执行本机只读任务",
        capability="research",
    )
    run.tasks = [blocked, local]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    dispatched = []

    async def fake_agent(current_run, task, agent, provider_id=None):
        dispatched.append(task.id)
        task.result = "本机完成"

    monkeypatch.setattr(runner, "_agent_loop", fake_agent)
    monkeypatch.setattr(runner.devices, "online", lambda device_id: failure != "offline")

    async def scenario():
        await runner._schedule(run)

    asyncio.run(scenario())

    assert dispatched == [local.id]
    assert blocked.status == "failed"
    assert blocked.failure_category == "location"
    assert reason in blocked.error
    assert local.status == "done"
    failed = [event for event in runner.store.get_events(run.id) if event["type"] == "task.failed"]
    assert failed[-1]["payload"]["category"] == "location"


@pytest.mark.parametrize("attempt", [
    "inventory", "builtin-mock", "remote-output", "write_file", "mcp__filesystem__write",
    "revoked", "no-list", "invalid-output",
])
def test_inventory_through_api_runs_on_bound_workers_and_only_writes_at_destination(
    lifecycle_runner, tmp_path, monkeypatch, attempt,
):
    runner = lifecycle_runner
    sources = []
    for name in ("alpha", "beta"):
        root = tmp_path / name
        root.mkdir()
        (root / f"{name}.txt").write_text(name, encoding="utf-8")
        device = runner.store.create_device(name, f"hash-{name}")
        runner.store.update_device(device["id"], workspaces=[str(root)])
        sources.append((device["id"], root))
    for name, value in (
        ("store", runner.store), ("settings", runner.settings),
        ("orchestrator", runner), ("device_hub", runner.devices),
    ):
        monkeypatch.setattr(main, name, value)

    class InventorySocket(FakeWebSocket):
        def __init__(self, device_id, root):
            super().__init__()
            self.device_id = device_id
            self.worker = Worker([root])

        async def send_json(self, payload):
            await super().send_json(payload)
            result = await self.worker.handle_call(self.device_id, payload)
            runner.devices.resolve(self.device_id, result, self)

    sockets = [InventorySocket(device_id, root) for device_id, root in sources]
    destination = {"device_id": None, "workspace": None}
    output_root = runner.settings.workspace_dir
    if attempt == "remote-output":
        output_root = tmp_path / "separate-output"
        output_root.mkdir()
        device = runner.store.create_device("汇总电脑", "hash-destination")
        runner.store.update_device(device["id"], workspaces=[str(output_root)])
        destination = {"device_id": device["id"], "workspace": str(output_root)}
        sockets.append(InventorySocket(device["id"], output_root))

    async def model(messages, tools, *, step=None, task=None, **kwargs):
        names = {schema["function"]["name"] for schema in tools or []}
        if task is None:
            return LLMResponse(content="汇总完成")
        if task.depends_on:
            assert names == {"write_file"}
            context = messages[1]["content"]
            assert all(f"{root.name}.txt" in context for _, root in sources)
            if step == 0:
                return LLMResponse(tool_calls=[
                    ToolCall("output", "write_file", {
                        "path": "other.md" if attempt == "invalid-output" else task.outputs[0],
                        "content": "alpha.txt\nbeta.txt\n",
                    }),
                ])
            return LLMResponse(content="清单已写入")
        assert names == {"list_files"}
        if step == 0:
            if task.order == 0 and attempt == "no-list":
                return LLMResponse(content="声称完成但没有读取")
            if task.order == 0 and attempt == "revoked" and task.attempts == 1:
                runner.store.update_device(sources[0][0], workspaces=[])
            tool = attempt if task.order == 0 and attempt in {"write_file", "mcp__filesystem__write"} else "list_files"
            return LLMResponse(tool_calls=[
                ToolCall("source", tool, {"path": "."} if tool == "list_files" else {
                    "path": "unexpected.txt", "content": "unexpected",
                }),
            ])
        return LLMResponse(content=next(
            message["content"] for message in messages if message["role"] == "tool"
        ))

    if attempt != "builtin-mock":
        monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        for socket in sockets:
            await runner.devices.attach(socket.device_id, socket)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=main.app), base_url="http://test",
            headers={"Authorization": "Bearer test-token"},
        ) as client:
            response = await client.post("/api/runs", json={
                "goal": "盘点两个目录并汇总清单",
                "locations": [destination, *[
                    {"device_id": device_id, "workspace": str(root)} for device_id, root in sources
                ]],
            })
            assert response.status_code == 201
            run_id = response.json()["run_id"]
            job = runner._run_tasks.get(run_id)
            if job is not None:
                await asyncio.wait_for(job, 5)
            history = (await client.get(f"/api/runs/{run_id}")).json()
            assert len(history["tasks"]) == 3
            source_tasks, output_task = history["tasks"][:2], history["tasks"][2]
            assert [task["location"]["workspace"] for task in source_tasks] == [
                str(root) for _, root in sources
            ]
            assert output_task["location"]["workspace"] == str(output_root)
            output = output_root / output_task["outputs"][0]
            assert [call["op"] for call in sockets[1].sent] == ["fs.list"]
            if attempt in {"inventory", "builtin-mock", "remote-output"}:
                assert history["status"] == "succeeded"
                assert output_task["validation_status"] == "passed"
                contents = output.read_text(encoding="utf-8")
                assert "alpha.txt" in contents and "beta.txt" in contents
                assert [call["op"] for call in sockets[0].sent] == ["fs.list"]
                if attempt == "remote-output":
                    assert [call["op"] for call in sockets[2].sent] == ["fs.write"]
                    assert not (runner.settings.workspace_dir / output.name).exists()
            if attempt == "inventory":
                original_locations = history["cluster"]["locations"]
                rerun = await client.post(f"/api/runs/{run_id}/rerun")
                assert rerun.status_code == 201
                rerun_id = rerun.json()["run_id"]
                job = runner._run_tasks.get(rerun_id)
                if job is not None:
                    await asyncio.wait_for(job, 5)
                repeated = (await client.get(f"/api/runs/{rerun_id}")).json()
                assert repeated["status"] == "succeeded"
                assert repeated["cluster"]["locations"] == original_locations
                runner.store.update_device(sources[0][0], workspaces=[])
                assert (await client.post(f"/api/runs/{run_id}/rerun")).status_code == 400
            elif attempt == "invalid-output":
                assert history["status"] == "failed"
                assert output_task["status"] == "failed"
                assert not output.exists()
                assert not (runner.settings.workspace_dir / "other.md").exists()
            elif attempt not in {"builtin-mock", "remote-output"}:
                assert history["status"] == "failed"
                assert source_tasks[0]["status"] == "failed"
                assert output_task["status"] == "skipped"
                assert not sockets[0].sent
                assert not output.exists()
                if attempt == "revoked":
                    device_id, root = sources[0]
                    runner.store.update_device(device_id, workspaces=[str(root)])
                    retry = await client.post(f"/api/runs/{run_id}/tasks/{source_tasks[0]['id']}/retry")
                    assert retry.status_code == 200
                    job = runner._run_tasks.get(run_id)
                    if job is not None:
                        await asyncio.wait_for(job, 5)
                    recovered = (await client.get(f"/api/runs/{run_id}")).json()
                    assert recovered["status"] == "succeeded"
                    assert [call["op"] for call in sockets[0].sent] == ["fs.list"]
                    assert [call["op"] for call in sockets[1].sent] == ["fs.list"]
                    assert output.is_file()
            assert all(not (root / "unexpected.txt").exists() for _, root in sources)

    asyncio.run(scenario())


def test_parallel_read_only_tasks_use_their_bound_workers_and_handoff_location(
    lifecycle_runner, monkeypatch,
):
    runner = lifecycle_runner
    run = make_run("run_two_workers")
    roots = {}
    locations = []
    tasks = []
    for index, name in enumerate(("device-a", "device-b")):
        device = runner.store.create_device(name, f"hash-{name}")
        root = runner.settings.workspace_dir / name
        root.mkdir()
        roots[device["id"]] = root
        runner.store.update_device(device["id"], workspaces=[str(root)])
        location = {
            "device_id": device["id"],
            "device_name": name,
            "workspace": str(root),
        }
        locations.append(location)
        tasks.append(TaskState(
            id=f"task_{name}",
            run_id=run.id,
            order=index,
            title=f"读取 {name}",
            instruction="只读列出目录",
            capability="research",
            location=location,
        ))
    run.cluster["locations"] = locations
    run.tasks = tasks
    runner.store.create_run(run)
    runner.store.create_tasks(tasks)
    remote_calls = []

    async def fake_device_call(device_id, operation, args, timeout=120.0, wait=None, **kwargs):
        remote_calls.append((device_id, operation, args["workspace"]))
        return json.dumps({"files": [{"path": f"{device_id}.txt"}]}, ensure_ascii=False)

    monkeypatch.setattr(runner.devices, "online", lambda device_id: True)
    monkeypatch.setattr(runner.devices, "call", fake_device_call)

    async def model(messages, tools, *, step, **kwargs):
        title = next(message["content"] for message in messages if message["role"] == "user")
        if step == 0:
            return LLMResponse(tool_calls=[ToolCall(
                f"call-{step}-{title[-8:]}", "list_files", {"path": "."},
            )])
        return LLMResponse(content="只读盘点完成")

    monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        await runner._schedule(run)

    asyncio.run(scenario())

    assert sorted((device_id, workspace) for device_id, _, workspace in remote_calls) == sorted(
        (location["device_id"], location["workspace"]) for location in locations
    )
    assert all(task.status == "done" for task in tasks)
    downstream = TaskState(
        id="task_merge",
        run_id=run.id,
        order=2,
        title="汇总",
        instruction="汇总两个只读结果",
        capability="analysis",
        depends_on=[task.id for task in tasks],
    )
    for task, location in zip(tasks, locations):
        task.result = f"{location['device_name']} 已完成"
        task.artifacts = [{"name": "inventory.json", "workspace": location["workspace"], "sha256": "abc"}]
    run.tasks.append(downstream)
    summary = runner._upstream_summary(run, downstream)
    assert "执行位置" in summary
    assert all(location["workspace"] in summary for location in locations)


def test_create_run_passes_multiple_authorized_locations_to_orchestrator(
    lifecycle_runner, monkeypatch,
):
    from mvp.app import main

    runner = lifecycle_runner
    devices = []
    locations = []
    for index in range(2):
        device = runner.store.create_device(f"电脑-{index}", f"hash-api-{index}")
        root = runner.settings.workspace_dir / f"api-{index}"
        root.mkdir()
        runner.store.update_device(device["id"], workspaces=[str(root)])
        devices.append(device)
        locations.append(RunLocationInput(device_id=device["id"], workspace=str(root)))

    class OnlineHub:
        def online(self, device_id):
            return device_id in {device["id"] for device in devices}

    class CaptureOrchestrator:
        def __init__(self):
            self.received = None

        async def start(self, goal, budget=None, cluster=None, device=None, locations=None):
            self.received = locations
            return "run_api_locations"

    capture = CaptureOrchestrator()
    monkeypatch.setattr(main, "store", runner.store)
    monkeypatch.setattr(main, "device_hub", OnlineHub())
    monkeypatch.setattr(main, "orchestrator", capture)
    monkeypatch.setattr(main, "build_cluster_snapshot", lambda *args, **kwargs: {})

    response = asyncio.run(main.create_run(CreateRunRequest(
        goal="分别读取两台电脑",
        locations=locations,
    )))

    assert response == {"run_id": "run_api_locations", "status": "planning"}
    assert capture.received == [
        {
            "device_id": device["id"],
            "device_name": device["name"],
            "workspace": str(runner.settings.workspace_dir / f"api-{index}"),
        }
        for index, device in enumerate(devices)
    ]
