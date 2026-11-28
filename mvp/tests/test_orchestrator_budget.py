import asyncio
import json

import pytest

from mvp.app.config import Settings
from mvp.app.llm import LLMError
from mvp.app.models import Budget, LLMResponse, RunState, TaskState, ToolCall, now
from test_orchestrator_locks import chat, team_decision


def seed_run(runner, *, run_id="run_budget", status="succeeded", tasks=(), **usage):
    run = RunState(
        id=run_id, goal="整理预算测试资料", status=status, budget=usage.pop("budget", Budget()),
        deadline_at=now() - 10, **usage,
    )
    run.tasks = [
        TaskState(
            id=f"{run.id}_{index}", run_id=run.id, order=index, title=title,
            instruction=title, capability="analysis", status=task_status,
        )
        for index, (title, task_status) in enumerate(tasks)
    ]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    return run


async def wait_for_run(runner, run_id):
    if run_id in runner._run_tasks:
        await asyncio.wait_for(runner._run_tasks[run_id], 5)
    return runner.store.load_run_state(run_id)


def use_priced_model(runner, monkeypatch):
    monkeypatch.setattr(runner.llm, "resolve", lambda provider_id=None: {"api_style": "openai_chat"})
    runner.settings.price_in_per_m = 1.0
    runner.settings.price_out_per_m = 2.0


def test_two_expert_rounds_accumulate_every_call(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = seed_run(runner, steps=1, tokens=7, prompt_tokens=5, completion_tokens=2, cost_usd=0.000009)
    use_priced_model(runner, monkeypatch)

    async def model(messages, tools=None, *, task=None, **kwargs):
        if task is not None:
            return LLMResponse(content="核对完成", prompt_tokens=11, completion_tokens=3)
        if tools:
            return LLMResponse(
                tool_calls=[ToolCall("decision", "expert_action", team_decision())],
                prompt_tokens=17, completion_tokens=5,
            )
        return LLMResponse(content="汇总完成", prompt_tokens=29, completion_tokens=7)

    monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        for round_no in (1, 2):
            events = await chat(runner, run.id)
            assert [event["round"] for event in events if event["type"] == "round"] == [round_no]
            saved = await wait_for_run(runner, run.id)
            assert saved.status == "succeeded"
            assert saved.deadline_at > now()
            assert (saved.steps, saved.prompt_tokens, saved.completion_tokens, saved.tokens) == (
                1 + round_no * 3, 5 + round_no * 57, 2 + round_no * 15, 7 + round_no * 72,
            )
            assert saved.cost_usd == pytest.approx(0.000009 + round_no * 0.000087)
            assert [(task.steps, task.tokens) for task in saved.tasks] == [(1, 14)] * round_no

    asyncio.run(scenario())


def test_initial_planner_and_final_summary_charge_run_only(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    use_priced_model(runner, monkeypatch)

    async def model(messages, tools=None, *, task=None, **kwargs):
        if task is not None:
            return LLMResponse(content="任务完成", prompt_tokens=11, completion_tokens=3)
        if "规划器" in messages[0]["content"]:
            return LLMResponse(content=json.dumps({"tasks": [{
                "title": "核对", "instruction": "核对资料", "capability": "analysis",
            }]}), prompt_tokens=17, completion_tokens=5)
        return LLMResponse(content="汇总完成", prompt_tokens=29, completion_tokens=7)

    monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        run_id = await runner.start("核对资料")
        saved = await wait_for_run(runner, run_id)
        assert saved.status == "succeeded"
        assert (saved.steps, saved.tokens, saved.result) == (3, 72, "汇总完成")
        assert (saved.tasks[0].steps, saved.tasks[0].tokens) == (1, 14)

    asyncio.run(scenario())


@pytest.mark.parametrize("limit", ["steps", "tokens", "cost"])
@pytest.mark.parametrize("first_fails", [False, True])
def test_parallel_requests_wait_for_last_reservation(lifecycle_runner, monkeypatch, limit, first_fails):
    runner = lifecycle_runner
    use_priced_model(runner, monkeypatch)
    budget = {
        "steps": Budget(max_steps=1),
        "tokens": Budget(max_tokens=3000),
        "cost": Budget(max_usd=0.004),
    }[limit]
    run = seed_run(
        runner, status="failed", tasks=[("甲", "failed"), ("乙", "failed")], budget=budget,
    )

    async def scenario():
        first_entered = asyncio.Event()
        second_started = asyncio.Event()
        release = asyncio.Event()
        calls = []
        publish = runner.bus.publish

        async def track(run_id, event_type, *args, **kwargs):
            result = await publish(run_id, event_type, *args, **kwargs)
            if event_type == "task.started" and args[0]["title"] == "乙":
                second_started.set()
            return result

        async def model(messages, tools=None, *, task=None, **kwargs):
            calls.append(task.title if task else "摘要")
            if calls == ["甲"]:
                first_entered.set()
                await release.wait()
                if first_fails:
                    raise LLMError("请求失败", retryable=False)
            return LLMResponse(content="完成核对", prompt_tokens=2000, completion_tokens=1000)

        monkeypatch.setattr(runner.llm, "chat", model)
        monkeypatch.setattr(runner.bus, "publish", track)
        assert await runner.resume(run.id)
        try:
            await asyncio.wait_for(first_entered.wait(), 5)
            await asyncio.wait_for(second_started.wait(), 5)
            assert calls == ["甲"]
        finally:
            release.set()
            saved = await wait_for_run(runner, run.id)
        assert calls == (["甲", "乙"] if first_fails else ["甲"])
        assert (saved.steps, saved.tokens) == (1, 3000)
        assert saved.cost_usd == pytest.approx(0.004)
        assert [task.status for task in saved.tasks] == (
            ["failed", "done"] if first_fails else ["done", "failed"]
        )
        assert saved.deadline_at > now()

    asyncio.run(scenario())


def test_expired_round_rejects_lead_when_cumulative_budget_exhausted(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = seed_run(runner, budget=Budget(max_steps=1), steps=1, tokens=20)

    calls = []

    async def model(*args, **kwargs):
        calls.append(True)
        return LLMResponse(content="普通答复")

    monkeypatch.setattr(runner.llm, "chat", model)
    events = asyncio.run(chat(runner, run.id))
    assert any("步数预算" in event.get("error", "") for event in events)
    assert not calls
    assert runner.store.load_run_state(run.id).steps == 1


@pytest.mark.parametrize("style", ["openai_chat", "anthropic"])
def test_minimum_token_budget_allows_short_direct_request(lifecycle_runner, monkeypatch, style):
    runner = lifecycle_runner
    monkeypatch.setattr(runner.llm, "resolve", lambda provider_id=None: {
        "api_style": style, "base_url": "http://test.invalid", "model": "test", "stream": False,
    })

    async def post(url, payload, config):
        if style == "anthropic":
            assert 0 < payload["max_tokens"] < 1000
            return {"content": [{"type": "text", "text": "核对完成"}],
                    "usage": {"input_tokens": 20, "output_tokens": 5}}
        return {"choices": [{"message": {"content": "核对完成"}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 5}}

    monkeypatch.setattr(runner.llm, "_post", post)

    async def scenario():
        run_id = await runner.start("核对", Budget(max_tokens=1000), cluster={"single_model": True})
        saved = await wait_for_run(runner, run_id)
        assert saved.status == "succeeded"
        assert (saved.steps, saved.tokens) == (1, 25)

    asyncio.run(scenario())


def test_missing_provider_usage_counts_tool_schema_and_tool_output(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    monkeypatch.setattr(runner.llm, "resolve", lambda provider_id=None: {
        "api_style": "openai_chat", "base_url": "http://test.invalid", "model": "test", "stream": False,
    })

    async def post(url, payload, config):
        return {"choices": [{"message": {"tool_calls": [{
            "id": "read", "function": {"name": "read_file", "arguments": '{"path":"result.txt"}'},
        }]}}]}

    monkeypatch.setattr(runner.llm, "_post", post)

    async def scenario():
        messages = [{"role": "user", "content": "核对"}]
        tools = [{"type": "function", "function": {"name": "read_file"}}]
        without_schema = await runner.llm.chat(messages)
        response = await runner.llm.chat(messages, tools)
        assert response.prompt_tokens > without_schema.prompt_tokens > 0
        assert response.completion_tokens > 0

    asyncio.run(scenario())


def test_last_admitted_step_can_save_its_tool_batch(lifecycle_runner, tmp_workspace, monkeypatch):
    runner = lifecycle_runner
    run = seed_run(
        runner, status="failed", budget=Budget(max_steps=1), tasks=[("记录", "failed")],
    )

    async def model(*args, **kwargs):
        return LLMResponse(tool_calls=[
            ToolCall("write", "write_file", {"path": "result.txt", "content": "ok"}),
        ], prompt_tokens=20, completion_tokens=5)

    monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        assert await runner.resume(run.id)
        saved = await wait_for_run(runner, run.id)
        assert saved.status == "failed"
        assert "步数预算" in saved.tasks[0].error
        assert saved.tasks[0].checkpoint["next_step"] == 1
        assert (tmp_workspace / "result.txt").read_text() == "ok"

    asyncio.run(scenario())


@pytest.mark.parametrize("status", ["planning", "running"])
def test_recovery_finds_old_active_runs_and_stops_exhausted_work(lifecycle_runner, monkeypatch, status):
    runner = lifecycle_runner
    run = seed_run(
        runner, status=status, budget=Budget(max_steps=1), steps=1, tokens=20,
        tasks=[("甲", "running")] if status == "running" else [],
    )
    bad = seed_run(runner, run_id="run_invalid", status="planning")
    with runner.store._conn:
        runner.store._conn.execute("UPDATE runs SET budget=? WHERE id=?", ('{"max_steps":0}', bad.id))
    for index in range(200):
        seed_run(runner, run_id=f"run_terminal_{index}")
    use_priced_model(runner, monkeypatch)

    async def model(*args, **kwargs):
        pytest.fail("恢复后预算用尽时不得调用模型")

    monkeypatch.setattr(runner.llm, "chat", model)

    async def scenario():
        assert await runner.recover_interrupted_runs() == [run.id]
        saved = await wait_for_run(runner, run.id)
        assert saved.status == "failed"
        assert (saved.steps, saved.tokens) == (1, 20)
        assert "步数预算" in saved.error
        assert not any(event["type"] == "task.started" for event in runner.store.get_events(run.id))

    asyncio.run(scenario())


def test_zero_concurrency_setting_runs_serially(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    monkeypatch.setenv("MAX_CONCURRENCY", "0")
    runner.settings.max_concurrency = Settings().max_concurrency
    run = seed_run(runner, status="failed", tasks=[("甲", "failed"), ("乙", "failed")])

    async def scenario():
        active = peak = 0

        async def model(*args, **kwargs):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0)
            active -= 1
            return LLMResponse(content="核对完成", prompt_tokens=8, completion_tokens=2)

        monkeypatch.setattr(runner.llm, "chat", model)
        assert await runner.resume(run.id)
        saved = await wait_for_run(runner, run.id)
        assert saved.status == "succeeded"
        assert peak == 1

    asyncio.run(scenario())
