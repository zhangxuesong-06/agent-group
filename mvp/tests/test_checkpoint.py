import asyncio
import json
from copy import copy

import httpx
import pytest

from mvp.app import main
from mvp.app.agents import AgentRegistry
from mvp.app.bus import EventBus
from mvp.app.config import settings
from mvp.app.llm import LLMClient, LLMError
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, now
from mvp.app.orchestrator import Orchestrator


@pytest.fixture
def runner(store, tmp_workspace, monkeypatch):
    config = copy(settings)
    config.workspace_dir = tmp_workspace
    config.llm_base_url = ""
    instance = Orchestrator(store, EventBus(store), LLMClient(config), AgentRegistry(), config)
    monkeypatch.setattr(main, "store", store)
    monkeypatch.setattr(main, "orchestrator", instance)
    return instance


def seed(runner, *, status="failed", checkpoint=None, budget=None):
    run = RunState(
        id="run_retry", goal="记录批次", status=status, budget=budget or Budget(),
        steps=2, tokens=50, prompt_tokens=30, completion_tokens=20, cost_usd=0.125,
        deadline_at=now() + 60,
    )
    task = TaskState(
        id="task_write", run_id=run.id, order=0, title="记录", instruction="追加记录",
        capability="writing", status="pending" if status == "running" else "failed",
        checkpoint=checkpoint,
    )
    run.tasks = [task]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    return run, task


async def retry(runner, run, task):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=main.app), base_url="http://test",
        headers={"Authorization": "Bearer test-token"},
    ) as client:
        response = await client.post(f"/api/runs/{run.id}/tasks/{task.id}/retry")
        assert response.status_code == 200, response.text
    await asyncio.wait_for(asyncio.gather(*runner._bg), timeout=5)
    return runner.store.load_run_state(run.id)


@pytest.mark.parametrize("variant", ["clean", "incomplete-legacy-tail", "missing-observations"])
def test_retry_after_completed_batch(runner, tmp_workspace, monkeypatch, variant):
    run, task = seed(runner, status="running")
    steps = []

    async def chat(messages, tools, *, step, observations, **kwargs):
        steps.append(step)
        if step == 0:
            return LLMResponse(tool_calls=[
                ToolCall(letter, "write_file", {"path": "log", "content": letter, "append": True})
                for letter in "AB"
            ], prompt_tokens=11, completion_tokens=5)
        if len(steps) == 2:
            raise LLMError("injected failure", retryable=False)
        assert [msg["tool_call_id"] for msg in messages if msg["role"] == "tool"] == ["A", "B"]
        assert messages[-1]["role"] == "tool"
        assert [args["content"] for _, args, _ in observations] == ["A", "B"]
        return LLMResponse(content="记录完成", prompt_tokens=7, completion_tokens=3)

    monkeypatch.setattr(runner.llm, "chat", chat)

    async def scenario():
        await runner._continue_run(run)
        failed = runner.store.load_run_state(run.id)
        assert failed.status == failed.tasks[0].status == "failed"
        assert "injected failure" in failed.tasks[0].error
        assert failed.tasks[0].checkpoint["next_step"] == 1
        assert (tmp_workspace / "log").read_text() == "AB"
        saved = failed.tasks[0]
        if variant == "incomplete-legacy-tail":
            saved.checkpoint["messages"].append({
                "role": "assistant", "content": "", "tool_calls": [
                    {"id": "C", "type": "function", "function": {"name": "read_file", "arguments": "{}"}}
                ],
            })
            runner.store.update_task(saved)
        elif variant == "missing-observations":
            del saved.checkpoint["observations"]
            runner.store.update_task(saved)
        return await retry(runner, run, task)

    finished = asyncio.run(scenario())
    assert (tmp_workspace / "log").read_text() == "AB"
    assert steps == [0, 1, 1]
    assert finished.status == "succeeded"
    result = finished.tasks[0]
    assert (result.result, result.steps, result.tokens, result.checkpoint) == ("记录完成", 2, 26, None)
    assert (finished.steps, finished.tokens, finished.prompt_tokens,
            finished.completion_tokens, finished.cost_usd) == (4, 76, 48, 28, 0.125)


@pytest.mark.parametrize("checkpoint", [
    None, {}, {"messages": [], "next_step": 1},
    {"messages": [None], "next_step": "invalid"},
    {"messages": [{"role": "assistant", "tool_calls": [{"id": "missing"}]}], "next_step": 1},
    {"messages": [
        {"role": "assistant", "tool_calls": [{"id": "bad-function"}]},
        {"role": "tool", "tool_call_id": "bad-function", "content": "result"},
    ], "next_step": 1},
])
def test_legacy_retry_starts_fresh_and_keeps_usage(runner, monkeypatch, checkpoint):
    run, task = seed(runner, checkpoint=checkpoint)
    task.steps, task.tokens = 1, 12
    runner.store.update_task(task)

    async def chat(messages, tools, *, step, observations, **kwargs):
        assert step == 0 and not observations
        assert [msg["role"] for msg in messages] == ["system", "user"]
        return LLMResponse(content="重新完成", prompt_tokens=5, completion_tokens=2)

    monkeypatch.setattr(runner.llm, "chat", chat)
    finished = asyncio.run(retry(runner, run, task))
    assert finished.status == "succeeded"
    assert (finished.tasks[0].steps, finished.tasks[0].tokens) == (2, 19)
    assert (finished.steps, finished.tokens, finished.cost_usd) == (3, 57, 0.125)


def test_retry_cannot_replenish_exhausted_budget(runner):
    run, task = seed(runner, budget=Budget(max_steps=2))
    finished = asyncio.run(retry(runner, run, task))
    assert finished.status == "failed"
    assert "步数预算" in finished.tasks[0].error
    assert (finished.steps, finished.tokens) == (2, 50)


def test_partial_batch_cannot_overwrite_saved_checkpoint(runner):
    run, task = seed(runner)
    args = {"path": "log"}
    calls = [{"id": "A", "type": "function", "function": {"name": "read_file", "arguments": '{"path":"log"}'}}]
    messages = [
        {"role": "system", "content": "agent"}, {"role": "user", "content": "read"},
        {"role": "assistant", "content": "", "tool_calls": calls},
        {"role": "tool", "tool_call_id": "A", "content": "result"},
    ]
    observations = [("read_file", args, "result")]
    runner._save_checkpoint(task, messages, observations, False, 1)
    original = runner.store.load_run_state(run.id).tasks[0].checkpoint
    assert original["next_step"] == 1
    messages.append({"role": "assistant", "content": "", "tool_calls": calls})
    calls[0]["id"] = "B"
    args["path"] = "later"
    assert task.checkpoint == original
    runner._save_checkpoint(task, messages, observations, False, 2)
    assert runner.store.load_run_state(run.id).tasks[0].checkpoint == original


@pytest.mark.parametrize("status", ["failed", "cancelled"])
def test_retry_keeps_cancelled_batch_entry_and_confirmed_sibling(runner, monkeypatch, status):
    run, task = seed(runner, status=status)
    run.cluster = {"device": {"id": "device", "workspace": str(runner.settings.workspace_dir)}}
    runner.store.update_run(run)
    calls = [
        ToolCall("confirmed", "write_file", {"path": "b.txt", "content": "B"}),
        ToolCall("cancelled", "write_file", {"path": "a.txt", "content": "A"}),
    ]
    messages = [
        {"role": "system", "content": "agent"},
        {"role": "user", "content": "write"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": call.id,
                    "type": "function",
                    "function": {
                        "name": call.name,
                        "arguments": json.dumps(call.arguments),
                    },
                }
                for call in calls
            ],
        },
    ]
    batch = runner._prepare_tool_batch(run, task, {"remote": runner._remote_for(run)}, messages, calls, 0)
    batch["calls"][0].update(status="confirmed", result='{"path":"b.txt"}', receipt={})
    batch["calls"][1]["status"] = "cancelled"
    task.steps, task.tokens = 1, 12
    runner.store.update_task(task)
    dispatched = []
    model_steps = []

    async def chat(messages, tools, *, step, **kwargs):
        model_steps.append(step)
        return LLMResponse(content="完成")

    monkeypatch.setattr(runner.llm, "chat", chat)

    async def forbidden_call(*args, **kwargs):
        dispatched.append((args, kwargs))
        raise AssertionError("cancelled batch was dispatched")

    monkeypatch.setattr(runner.devices, "call", forbidden_call)

    async def scenario():
        assert await runner.resume(run.id)
        await asyncio.wait_for(runner._run_tasks[run.id], 5)

    asyncio.run(scenario())
    saved = runner.store.load_run_state(run.id)
    assert saved.status == saved.tasks[0].status == "failed"
    assert "已取消" in saved.tasks[0].error
    assert saved.tasks[0].checkpoint["pending_batch"] == batch
    assert (saved.tasks[0].steps, saved.tasks[0].tokens) == (1, 12)
    assert (saved.steps, saved.tokens, saved.cost_usd) == (2, 50, 0.125)
    assert model_steps == []
    assert dispatched == []
