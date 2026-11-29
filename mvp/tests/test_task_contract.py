import asyncio
import sqlite3
import time

import pytest

from mvp.app import tools as tool_registry
from mvp.app.models import Budget, PlannedTask, RunState, TaskState, ToolCall, now
from mvp.app.store import Store


def make_run(run_id: str) -> RunState:
    return RunState(
        id=run_id,
        goal="验证任务契约",
        status="running",
        budget=Budget(),
        deadline_at=now() + 60,
    )


def test_planner_and_round_keep_the_same_structured_contract(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    planned = [
        PlannedTask(
            title="盘点文件",
            instruction="列出目标目录中的文件",
            capability="research",
            depends_on=[],
            inputs=["目标工作区"],
            outputs=["inventory.json"],
            completion_criteria=["清单包含文件路径和大小"],
        ),
        PlannedTask(
            title="核对清单",
            instruction="核对盘点结果",
            capability="review",
            depends_on=[0],
            inputs=["inventory.json"],
            outputs=["check-report.md"],
            completion_criteria=["逐项说明核对结果"],
        ),
    ]
    monkeypatch.setattr(runner, "_heuristic_plan", lambda goal: planned)
    run = make_run("run_contract")

    async def scenario():
        first = await runner._plan(run)
        second = runner._round_tasks_from_plan(
            run,
            [item.model_dump() for item in planned],
            round_no=2,
        )
        return first, second

    first, second = asyncio.run(scenario())

    assert [(item.inputs, item.outputs, item.completion_criteria) for item in first] == [
        (["目标工作区"], ["inventory.json"], ["清单包含文件路径和大小"]),
        (["inventory.json"], ["check-report.md"], ["逐项说明核对结果"]),
    ]
    assert [
        (task.inputs, task.outputs, task.completion_criteria, task.depends_on)
        for task in second
    ] == [
        (["目标工作区"], ["inventory.json"], ["清单包含文件路径和大小"], []),
        (
            ["inventory.json"],
            ["check-report.md"],
            ["逐项说明核对结果"],
            [second[0].id],
        ),
    ]


def test_legacy_task_rows_get_structured_contract_defaults(tmp_path):
    path = tmp_path / "legacy.db"
    timestamp = time.time()
    budget = Budget().model_dump_json()
    usage = '{"steps": 0, "tokens": 0, "prompt_tokens": 0, "completion_tokens": 0, "cost_usd": 0, "deadline_at": 0}'
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE runs (
                id TEXT PRIMARY KEY, goal TEXT NOT NULL, status TEXT NOT NULL,
                result TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
                budget TEXT NOT NULL, usage TEXT NOT NULL, cluster TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL, updated_at REAL NOT NULL, deadline_at REAL NOT NULL
            );
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY, run_id TEXT NOT NULL, ord INTEGER NOT NULL,
                title TEXT NOT NULL, instruction TEXT NOT NULL, capability TEXT NOT NULL,
                round INTEGER NOT NULL DEFAULT 1, depends_on TEXT NOT NULL,
                status TEXT NOT NULL, assignee TEXT, model_id TEXT, model_name TEXT,
                result TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
                attempts INTEGER NOT NULL DEFAULT 0, steps INTEGER NOT NULL DEFAULT 0,
                tokens INTEGER NOT NULL DEFAULT 0, started_at REAL, finished_at REAL,
                checkpoint TEXT NOT NULL DEFAULT ''
            );
            """
        )
        connection.execute(
            "INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                "run_legacy_contract", "旧任务", "failed", "", "旧错误",
                budget, usage, "{}", timestamp, timestamp, timestamp + 60,
            ),
        )
        connection.execute(
            "INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "task_legacy_contract", "run_legacy_contract", 0, "旧任务",
                "继续旧任务", "research", 1, "[]", "failed", None, None, None,
                "", "旧错误", 1, 2, 3, None, timestamp, "",
            ),
        )
        connection.commit()

    store = Store(str(path))
    try:
        run = store.load_run_state("run_legacy_contract")
    finally:
        store.close()

    assert run is not None
    task = run.tasks[0]
    assert task.inputs == []
    assert task.outputs == []
    assert task.artifacts == []
    assert task.completion_criteria == []
    assert task.validation_status == "pending"
    assert task.validation_details == {}


@pytest.mark.parametrize(
    ("dependencies", "message"),
    [
        ([["missing"]], "缺失依赖"),
        ([["task_a"]], "自依赖"),
        ([["task_b"], ["task_a"]], "环形依赖"),
    ],
)
def test_invalid_dependencies_stop_scheduling(lifecycle_runner, dependencies, message):
    runner = lifecycle_runner
    run = make_run(f"run_dependency_{message}")
    if len(dependencies) == 1:
        task_a = TaskState(
            id="task_a",
            run_id=run.id,
            order=0,
            title="任务 A",
            instruction="执行 A",
            capability="research",
            depends_on=dependencies[0],
        )
        run.tasks = [task_a]
    else:
        task_a = TaskState(
            id="task_a",
            run_id=run.id,
            order=0,
            title="任务 A",
            instruction="执行 A",
            capability="research",
            depends_on=dependencies[0],
        )
        task_b = TaskState(
            id="task_b",
            run_id=run.id,
            order=1,
            title="任务 B",
            instruction="执行 B",
            capability="research",
            depends_on=dependencies[1],
        )
        run.tasks = [task_a, task_b]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)

    asyncio.run(runner._schedule(run))

    assert message in run.error
    assert all(task.status in ("failed", "skipped") for task in run.tasks)


def test_failed_upstream_is_reported_and_downstream_is_not_dispatched(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    run = make_run("run_failed_upstream")
    upstream = TaskState(
        id="task_upstream",
        run_id=run.id,
        order=0,
        title="上游",
        instruction="上游失败",
        capability="research",
        status="failed",
        error="工具失败",
    )
    downstream = TaskState(
        id="task_downstream",
        run_id=run.id,
        order=1,
        title="下游",
        instruction="不应执行",
        capability="review",
        depends_on=[upstream.id],
    )
    run.tasks = [upstream, downstream]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    dispatched = []

    async def execute(*args, **kwargs):
        dispatched.append(True)

    monkeypatch.setattr(runner, "_execute", execute)
    asyncio.run(runner._schedule(run))

    assert "上游任务失败" in run.error
    assert downstream.status == "skipped"
    assert dispatched == []


def test_upstream_summary_contains_result_artifacts_criteria_and_validation(lifecycle_runner):
    runner = lifecycle_runner
    run = make_run("run_summary")
    upstream = TaskState(
        id="task_upstream",
        run_id=run.id,
        order=0,
        title="调研",
        instruction="完成调研",
        capability="research",
        status="done",
        result="确认了三个事实",
        outputs=["sources.json"],
        completion_criteria=["每个事实都有来源"],
        artifacts=[{
            "name": "sources.json",
            "path": "sources.json",
            "sha256": "abc123",
        }],
        validation_status="passed",
        validation_details={"checks": ["引用完整"]},
    )
    downstream = TaskState(
        id="task_downstream",
        run_id=run.id,
        order=1,
        title="核查",
        instruction="核查调研",
        capability="review",
        depends_on=[upstream.id],
    )
    run.tasks = [upstream, downstream]

    summary = runner._upstream_summary(run, downstream)

    assert "确认了三个事实" in summary
    assert "sources.json" in summary
    assert "abc123" in summary
    assert "每个事实都有来源" in summary
    assert "passed" in summary
    assert "引用完整" in summary


@pytest.mark.parametrize(
    ("goal", "titles", "dependencies"),
    [
        (
            "并行调研后汇总并核查引用",
            ["资料调研 A", "资料调研 B", "调研汇总", "引用核查"],
            [[], [], [0, 1], [2]],
        ),
        (
            "并行盘点两个目录后合并并核对清单",
            ["目录盘点 A", "目录盘点 B", "清单合并", "清单核对"],
            [[], [], [0, 1], [2]],
        ),
    ],
)
def test_heuristic_templates_create_parallel_handoff_flow(
    lifecycle_runner, goal, titles, dependencies
):
    planned = lifecycle_runner._heuristic_plan(goal)

    assert [task.title for task in planned] == titles
    assert [task.depends_on for task in planned] == dependencies
    assert all(task.inputs is not None for task in planned)
    assert all(task.outputs is not None for task in planned)
    assert all(task.completion_criteria for task in planned)


@pytest.mark.parametrize(
    ("goal", "aggregate_title"),
    [
        ("并行调研后汇总并核查引用", "调研汇总"),
        ("并行盘点两个目录后合并并核对清单", "清单合并"),
    ],
)
def test_templates_run_parallel_branches_and_structured_handoff(
    lifecycle_runner, goal, aggregate_title, monkeypatch
):
    runner = lifecycle_runner
    run = make_run("run_template_" + aggregate_title)
    run.tasks = runner._task_states_from_plan(
        run, runner._heuristic_plan(goal), round_no=1
    )
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    summaries = {}
    active = 0
    peak = 0

    async def execute(current_run, task, agent):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        summaries[task.title] = runner._upstream_summary(current_run, task)
        await asyncio.sleep(0)
        task.result = f"{task.title} 已完成"
        task.artifacts = [{"name": f"{task.title}.json", "sha256": task.title}]
        task.validation_status = "passed"
        task.status = "done"
        task.finished_at = now()
        runner.store.update_task(task)
        active -= 1

    monkeypatch.setattr(runner, "_execute", execute)
    asyncio.run(runner._schedule(run))

    assert peak >= 2
    assert all(task.status == "done" for task in run.tasks)
    assert "资料调研 A 已完成" in summaries.get(aggregate_title, "") or (
        "目录盘点 A 已完成" in summaries.get(aggregate_title, "")
    )
    assert "产物引用" in summaries[aggregate_title]


def test_save_artifact_receipt_is_added_to_task_handoff(lifecycle_runner):
    runner = lifecycle_runner
    run = make_run("run_artifact_handoff")
    task = TaskState(
        id="task_artifact_handoff",
        run_id=run.id,
        order=0,
        title="保存产物",
        instruction="保存结果",
        capability="writing",
        status="running",
    )
    run.tasks = [task]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)
    ctx = tool_registry.build_context(
        runner.store,
        runner.settings,
        run.id,
        task.id,
        remote=None,
        location=runner._execution_location(run.cluster),
    )
    call = {
        "id": "save-1",
        "type": "function",
        "function": {
            "name": "save_artifact",
            "arguments": '{"name":"handoff.md","content":"已核对"}',
        },
    }
    messages = [
        {"role": "system", "content": "agent"},
        {"role": "user", "content": "保存结果"},
        {"role": "assistant", "content": "", "tool_calls": [call]},
    ]
    tool_call = ToolCall(
        "save-1", "save_artifact", {"name": "handoff.md", "content": "已核对"}
    )
    batch = runner._prepare_tool_batch(run, task, ctx, messages, [tool_call], 0)

    async def scenario():
        observations = []
        await runner._complete_tool_batch(
            run, task, ctx, messages, observations, [tool_call], batch
        )

    asyncio.run(scenario())
    saved = runner.store.load_run_state(run.id)

    assert saved is not None
    assert saved.tasks[0].artifacts[0]["artifact"] == "handoff.md"
    assert saved.tasks[0].artifacts[0]["sha256"]


@pytest.mark.parametrize("validation_status", ["failed", "pending"])
def test_missing_or_failed_delivery_blocks_downstream_success(
    lifecycle_runner, validation_status
):
    runner = lifecycle_runner
    run = make_run(f"run_delivery_{validation_status}")
    upstream = TaskState(
        id="task_delivery",
        run_id=run.id,
        order=0,
        title="交付",
        instruction="生成报告",
        capability="writing",
        status="done",
        result="报告已生成",
        outputs=["report.md"],
        validation_status=validation_status,
    )
    downstream = TaskState(
        id="task_verify",
        run_id=run.id,
        order=1,
        title="核对",
        instruction="核对报告",
        capability="review",
        depends_on=[upstream.id],
    )
    run.tasks = [upstream, downstream]
    runner.store.create_run(run)
    runner.store.create_tasks(run.tasks)

    asyncio.run(runner._schedule(run))

    assert upstream.status == "failed"
    assert upstream.validation_status == "failed"
    assert downstream.status == "skipped"
    assert run.status == "running"
    assert "验收失败" in run.error
