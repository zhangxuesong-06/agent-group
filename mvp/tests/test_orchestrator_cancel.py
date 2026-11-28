import asyncio
import json

import httpx
import pytest

from mvp.app import main
from mvp.app.models import LLMResponse, ToolCall
from mvp.app.orchestrator import tool_registry
from test_orchestrator_locks import chat, stored_task, team_decision


def assert_stopped(runner, run_id, task_statuses):
    saved = runner.store.load_run_state(run_id)
    assert saved.status == "cancelled"
    assert [task.status for task in saved.tasks] == task_statuses
    events = runner.store.get_events(run_id)
    stops = [event for event in events if event["type"] == "run.cancelled"]
    assert len(stops) == 1
    assert stops[0]["payload"]["controller_stopped"] is True
    assert all(event["type"] not in ("run.completed", "round.completed", "chat.message") for event in events)
    assert run_id not in runner._run_tasks
    assert run_id not in runner._running_tasks
    assert not runner.approvals.list_pending(run_id)


async def cancel_twice(runner, run_id):
    results = await asyncio.wait_for(
        asyncio.gather(runner.cancel(run_id), runner.cancel(run_id)), 5
    )
    assert any(results)
    assert not await runner.cancel(run_id)


@pytest.mark.parametrize("phase", ["before-start", "planner", "agent", "direct"])
def test_cancel_initial_work(lifecycle_runner, monkeypatch, phase):
    runner = lifecycle_runner

    async def scenario():
        waiting = asyncio.Event()
        calls = []

        async def model(*args, **kwargs):
            calls.append(kwargs.get("task"))
            waiting.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(runner.llm, "chat", model)
        if phase == "planner":
            runner.llm.settings.llm_base_url = "http://127.0.0.1:9"
        run_id = await runner.start("核对", cluster={"single_model": phase == "direct"})
        if phase == "before-start":
            async with asyncio.timeout(5):
                assert await runner.cancel(run_id)
        else:
            await asyncio.wait_for(waiting.wait(), 5)
            await cancel_twice(runner, run_id)
        assert_stopped(runner, run_id, ["skipped"] * {"agent": 4, "direct": 1}.get(phase, 0))
        assert len(calls) == (0 if phase == "before-start" else 1)

    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["approval", "summary", "task-completed"])
def test_cancel_expert_round(lifecycle_runner, monkeypatch, phase):
    runner = lifecycle_runner
    run = stored_task(runner)

    async def scenario():
        waiting = asyncio.Event()
        cancelling = asyncio.Event()
        release_cleanup = asyncio.Event()
        calls = []
        publish = runner.bus.publish

        async def lead(*args, **kwargs):
            return team_decision()

        async def model(*args, **kwargs):
            task = kwargs.get("task")
            calls.append("agent" if task else "summary")
            if not task:
                waiting.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelling.set()
                    await release_cleanup.wait()
            if phase == "approval":
                return LLMResponse(tool_calls=[ToolCall("approval", "run_command", {"cmd": "echo ok"})])
            return LLMResponse(content="核对完成")

        async def publish_with_gate(run_id, event_type, *args, **kwargs):
            event = await publish(run_id, event_type, *args, **kwargs)
            if phase == "approval" and event_type == "tool.approval_required":
                waiting.set()
            if phase == "task-completed" and event_type == "task.completed":
                waiting.set()
                await asyncio.Event().wait()
            return event

        async def forbidden_tool(*args, **kwargs):
            pytest.fail("取消时不得执行待审批工具")

        runner.settings.command_approval = True
        monkeypatch.setattr(runner, "_lead_decision", lead)
        monkeypatch.setattr(runner.llm, "chat", model)
        monkeypatch.setattr(runner.bus, "publish", publish_with_gate)
        monkeypatch.setattr(tool_registry, "call", forbidden_tool)
        stream = asyncio.create_task(chat(runner, run.id))
        try:
            await asyncio.wait_for(waiting.wait(), 5)
            if phase == "summary":
                assert runner.store.load_run_state(run.id).status == "running"
                assert runner._runs[run.id].status == "running"
                stop = asyncio.create_task(cancel_twice(runner, run.id))
                try:
                    await asyncio.wait_for(cancelling.wait(), 5)
                    feedback = await chat(runner, run.id)
                    assert any(event["type"] == "error" and "停止" in event["error"] for event in feedback)
                    assert not stop.done()
                finally:
                    release_cleanup.set()
                    await stop
            elif phase == "approval":
                monkeypatch.setattr(main, "store", runner.store)
                monkeypatch.setattr(main, "bus", runner.bus)
                monkeypatch.setattr(main, "orchestrator", runner)
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=main.app), base_url="http://test",
                    headers={"Authorization": "Bearer test-token"},
                ) as client:
                    async with asyncio.timeout(5):
                        response = await client.post(f"/api/runs/{run.id}/cancel")
                        history = await client.get(f"/api/runs/{run.id}/events")
                assert response.status_code == 200
                assert response.json() == {"cancelled": True}
                assert history.status_code == 200
                assert history.text.endswith("event: end\ndata: {}\n\n")
                replayed = [
                    json.loads(line[6:]).get("type")
                    for line in history.text.splitlines() if line.startswith("data: ")
                ]
                assert replayed.count("run.cancelled") == 1
                assert "round.completed" not in replayed
            else:
                await cancel_twice(runner, run.id)
            events = await stream
            assert events[-1]["type"] == "error"
        finally:
            release_cleanup.set()
            await asyncio.wait_for(runner.shutdown(), 5)
            await asyncio.gather(stream, return_exceptions=True)
        assert_stopped(runner, run.id, ["done", "skipped" if phase == "approval" else "done"])
        assert calls == (["agent", "summary"] if phase == "summary" else ["agent"])

    asyncio.run(scenario())


def test_shutdown_leaves_inflight_work_recoverable(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner

    async def scenario():
        waiting = asyncio.Event()

        async def model(*args, **kwargs):
            waiting.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(runner.llm, "chat", model)
        run_id = await runner.start("核对")
        await asyncio.wait_for(waiting.wait(), 5)
        assert await runner.recover_interrupted_runs() == []
        await asyncio.wait_for(runner.shutdown(), 5)
        stored = runner.store.load_run_state(run_id)
        assert stored.status == "running"
        assert stored.tasks[0].status == "pending"
        assert not runner._runs and not runner._run_tasks and not runner._running_tasks

        async def recovered_model(*args, **kwargs):
            return LLMResponse(content="核对完成")

        monkeypatch.setattr(runner.llm, "chat", recovered_model)
        assert await runner.recover_interrupted_runs() == [run_id]
        await asyncio.wait_for(runner._run_tasks[run_id], 5)
        assert runner.store.load_run_state(run_id).status == "succeeded"
        events = [event["type"] for event in runner.store.get_events(run_id)]
        assert events.count("run.completed") == 1
        assert "run.cancelled" not in events

    asyncio.run(scenario())
