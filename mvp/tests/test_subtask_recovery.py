import asyncio

from mvp.app.llm import LLMError
from mvp.app.models import Budget, RunState, TaskState, now


def seed_partial_failure(runner):
    run = RunState(
        id="run_partial_failure",
        goal="恢复失败分支",
        status="failed",
        budget=Budget(),
        error="上游分支失败",
        deadline_at=now() + 60,
    )
    sibling = TaskState(
        id="task_sibling",
        run_id=run.id,
        order=0,
        title="成功分支",
        instruction="保留已有结果",
        capability="research",
        status="done",
        result="已有成功证据",
        artifacts=[{"name": "sibling.json", "sha256": "sibling"}],
        validation_status="passed",
    )
    failed = TaskState(
        id="task_failed",
        run_id=run.id,
        order=1,
        title="失败分支",
        instruction="恢复失败分支",
        capability="research",
        status="failed",
        error="供应商不可用",
        failure_category="model",
    )
    downstream = TaskState(
        id="task_downstream",
        run_id=run.id,
        order=2,
        title="下游汇总",
        instruction="只在失败分支恢复后执行",
        capability="review",
        depends_on=[failed.id],
        status="skipped",
        error="上游任务失败或验收未通过",
        failure_category="dependency",
    )
    run.tasks = [sibling, failed, downstream]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    return run, sibling, failed, downstream


def test_retry_preserves_successful_sibling_and_runs_eligible_downstream(
    lifecycle_runner, monkeypatch
):
    runner = lifecycle_runner
    run, sibling, failed, downstream = seed_partial_failure(runner)
    calls = []

    async def recover_loop(current_run, task, agent, provider_id=None):
        calls.append(task.id)
        task.result = f"{task.title} 已恢复"
        task.validation_status = "passed"

    monkeypatch.setattr(runner, "_agent_loop", recover_loop)

    async def scenario():
        assert await runner.resume(run.id, failed.id)
        await asyncio.wait_for(runner._run_tasks[run.id], 5)

    asyncio.run(scenario())
    saved = runner.store.load_run_state(run.id)

    assert saved is not None
    assert saved.status == "succeeded"
    assert calls == [failed.id, downstream.id]
    assert saved.tasks[0].result == sibling.result
    assert saved.tasks[0].artifacts == sibling.artifacts
    assert [task.status for task in saved.tasks] == ["done", "done", "done"]
    assert all(task.failure_category == "" for task in saved.tasks)
    assert any(event["type"] == "run.resumed" for event in runner.store.get_events(run.id))


def test_failed_local_recovery_keeps_downstream_blocked(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run, _, failed, downstream = seed_partial_failure(runner)
    calls = []

    async def failed_loop(current_run, task, agent, provider_id=None):
        calls.append(task.id)
        raise LLMError("供应商仍不可用", retryable=False)

    monkeypatch.setattr(runner, "_agent_loop", failed_loop)

    async def scenario():
        assert await runner.resume(run.id, failed.id)
        await asyncio.wait_for(runner._run_tasks[run.id], 5)

    asyncio.run(scenario())
    saved = runner.store.load_run_state(run.id)

    assert saved is not None
    assert saved.status == "failed"
    assert calls == [failed.id]
    assert saved.tasks[1].status == "failed"
    assert saved.tasks[1].failure_category == "model"
    assert saved.tasks[2].status == "skipped"
    assert saved.tasks[2].failure_category == "dependency"
    assert "上游任务失败" in saved.tasks[2].error


def test_model_failure_category_is_persisted_and_emitted(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = RunState(
        id="run_model_failure",
        goal="记录模型失败",
        status="running",
        budget=Budget(),
        deadline_at=now() + 60,
    )
    task = TaskState(
        id="task_model_failure",
        run_id=run.id,
        order=0,
        title="模型任务",
        instruction="模拟模型失败",
        capability="research",
    )
    run.tasks = [task]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)

    async def failed_loop(*args, **kwargs):
        raise LLMError("模型超时", retryable=False)

    monkeypatch.setattr(runner, "_agent_loop", failed_loop)

    async def scenario():
        agent = runner.registry.get("researcher")
        await runner._execute(run, task, agent)

    asyncio.run(scenario())
    saved = runner.store.load_run_state(run.id)
    events = runner.store.get_events(run.id)

    assert saved is not None
    assert saved.tasks[0].failure_category == "model"
    failed_event = next(event for event in events if event["type"] == "task.failed")
    assert failed_event["payload"]["category"] == "model"
