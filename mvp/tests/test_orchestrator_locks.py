import asyncio
import json
from collections import Counter

from mvp.app.models import Budget, RunState, TaskState, now


def team_decision():
    return {
        "action": "team",
        "reply": "交给专家团。",
        "tasks": [{
            "title": "核对结果",
            "instruction": "核对任务产出",
            "capability": "analysis",
            "depends_on": [],
        }],
        "guides": [],
    }


async def chat(runner, run_id, *, on_ack=None):
    events = []
    async with asyncio.timeout(5):
        async for chunk in runner.front_chat(run_id, "再核对一次"):
            event = json.loads(chunk.removeprefix("data: "))
            events.append(event)
            if on_ack and event["type"] == "done" and event["message"]["content"].startswith("交给专家团"):
                await on_ack()
    return events


def stored_task(runner, status="succeeded"):
    run = RunState(
        id="run_existing", goal="核对", status=status, budget=Budget(),
        deadline_at=now() + 60,
    )
    task = TaskState(
        id="task_existing", run_id=run.id, order=0, title="核对",
        instruction="核对产出", capability="analysis",
        status="done" if status == "succeeded" else "failed",
    )
    run.tasks.append(task)
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    return run


def test_chat_during_planning_returns_feedback_without_calling_lead(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        lead_calls = []

        async def plan(run):
            entered.set()
            await release.wait()
            return []

        async def lead(*args, **kwargs):
            lead_calls.append(True)
            return team_decision()

        monkeypatch.setattr(runner, "_plan", plan)
        monkeypatch.setattr(runner, "_lead_decision", lead)
        run_id = await runner.start("检查")
        parent = runner._run_tasks[run_id]
        try:
            await asyncio.wait_for(entered.wait(), 5)
            events = await chat(runner, run_id)
            assert any(event["type"] == "error" and "规划" in event["error"] for event in events)
            assert not lead_calls
            assert not runner.store.get_run(run_id)["tasks"]
        finally:
            release.set()
            await asyncio.wait_for(parent, 5)
        assert run_id not in runner._run_tasks

    asyncio.run(scenario())


def test_simultaneous_team_decisions_dispatch_one_round(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = stored_task(runner)

    async def scenario():
        both_deciding = asyncio.Event()
        both_acked = asyncio.Event()
        release = asyncio.Event()
        scheduled = asyncio.Event()
        lead_count = ack_count = active = peak = 0

        async def lead(*args, **kwargs):
            nonlocal lead_count
            lead_count += 1
            if lead_count == 2:
                both_deciding.set()
            await both_deciding.wait()
            return team_decision()

        async def ack():
            nonlocal ack_count
            ack_count += 1
            if ack_count == 2:
                both_acked.set()
            await both_acked.wait()

        async def schedule(current):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            scheduled.set()
            await release.wait()
            for task in current.tasks:
                task.status = "done"
                runner.store.update_task(task)
            active -= 1

        monkeypatch.setattr(runner, "_lead_decision", lead)
        monkeypatch.setattr(runner, "_schedule", schedule)
        chats = asyncio.gather(*(chat(runner, run.id, on_ack=ack) for _ in range(2)))
        try:
            await asyncio.wait_for(scheduled.wait(), 5)
            release.set()
            streams = await asyncio.wait_for(chats, 5)
        finally:
            release.set()
            await runner.shutdown()
        assert peak == 1
        assert [task["round"] for task in runner.store.get_run(run.id)["tasks"]] == [1, 2]
        assert sum(event["type"] == "round" for stream in streams for event in stream) == 1
        assert run.id not in runner._run_tasks

    asyncio.run(scenario())


def test_resume_owns_run_until_summary_finishes(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = stored_task(runner, status="failed")

    async def scenario():
        scheduled = asyncio.Event()
        chat_acked = asyncio.Event()
        release = asyncio.Event()
        calls = []

        async def schedule(current):
            calls.append(current.id)
            for task in current.tasks:
                task.status = "done"
                runner.store.update_task(task)
            scheduled.set()
            await release.wait()

        async def lead(*args, **kwargs):
            return team_decision()

        async def ack():
            chat_acked.set()

        monkeypatch.setattr(runner, "_schedule", schedule)
        monkeypatch.setattr(runner, "_lead_decision", lead)
        assert await runner.resume(run.id)
        parent = runner._run_tasks[run.id]
        try:
            await asyncio.wait_for(scheduled.wait(), 5)
            events = await chat(runner, run.id, on_ack=ack)
            assert chat_acked.is_set()
            assert not any(event["type"] == "round" for event in events)
            assert runner._run_tasks.get(run.id) is parent
        finally:
            release.set()
            await asyncio.wait_for(parent, 5)
        assert calls == [run.id]
        assert len(runner.store.get_run(run.id)["tasks"]) == 1

    asyncio.run(scenario())


def test_runs_schedule_in_parallel_and_old_callback_preserves_new_owner(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        round_entered = asyncio.Event()
        round_release = asyncio.Event()
        calls = Counter()

        async def schedule(run):
            calls[run.id] += 1
            if calls[run.id] == 1:
                if len(calls) == 2:
                    entered.set()
                await release.wait()
            else:
                round_entered.set()
                await round_release.wait()
            for task in run.tasks:
                task.status = "done"
                runner.store.update_task(task)

        async def lead(*args, **kwargs):
            return team_decision()

        monkeypatch.setattr(runner, "_schedule", schedule)
        monkeypatch.setattr(runner, "_lead_decision", lead)
        first = await runner.start("甲")
        second = await runner.start("乙")
        old_parent = runner._run_tasks[first]
        try:
            await asyncio.wait_for(entered.wait(), 5)
        finally:
            release.set()
            await asyncio.wait_for(asyncio.gather(*runner._bg), 5)
        assert calls == {first: 1, second: 1}

        stream = runner.front_chat(first, "安排下一轮")
        try:
            async with asyncio.timeout(5):
                async for chunk in stream:
                    if json.loads(chunk.removeprefix("data: "))["type"] == "done":
                        break
            new_parent = runner._run_tasks[first]
            assert new_parent is not old_parent
            runner._forget_run_task(first, old_parent)
            assert runner._run_tasks[first] is new_parent
            await stream.aclose()
            await asyncio.wait_for(round_entered.wait(), 5)
            round_release.set()
            await asyncio.wait_for(new_parent, 5)
            assert runner.store.get_run(first)["status"] == "succeeded"
            assert any(event["type"] == "round.completed" for event in runner.store.get_events(first))
        finally:
            await stream.aclose()
            round_release.set()
            await asyncio.wait_for(runner.shutdown(), 5)

    asyncio.run(scenario())
