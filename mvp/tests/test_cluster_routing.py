import asyncio
from collections import Counter
import sqlite3

from mvp.app.agents import AgentRegistry
from mvp.app.clusters import build_cluster_snapshot, cluster_public
from mvp.app.llm import LLMError
from mvp.app import main
from mvp.app.models import Budget, RunState, TaskState, now
from mvp.app.routing import ModelRouter


def add_provider(store, provider_id, name, scores, *, enabled=True):
    return store.upsert_provider(
        provider_id,
        name,
        "http://provider.test",
        "",
        f"model-{provider_id}",
        scores=scores,
        enabled=enabled,
    )


def test_cluster_snapshot_keeps_members_tools_and_fallbacks(store):
    add_provider(store, "primary", "主模型", '{"code": 9, "general": 8}')
    add_provider(store, "fallback", "备选模型", '{"code": 7, "general": 7}')
    saved = store.save_cluster(
        {
            "name": "工程集群",
            "provider_ids": ["primary"],
            "fallback_provider_ids": ["fallback"],
            "planner_id": "primary",
            "agent_ids": ["engineer"],
            "tool_allowlist": ["read_file", "edit_file"],
        }
    )

    snapshot = build_cluster_snapshot(store, saved["id"])
    public = cluster_public(store, saved)

    assert snapshot["provider_ids"] == ["primary"]
    assert snapshot["fallback_provider_ids"] == ["fallback"]
    assert snapshot["agent_ids"] == ["engineer"]
    assert snapshot["tool_allowlist"] == ["read_file", "edit_file"]
    assert [model["id"] for model in snapshot["models"]] == ["primary", "fallback"]
    assert public["fallback_models"][0]["id"] == "fallback"


def test_registry_limits_members_and_tools_without_falling_back_to_generalist():
    registry = AgentRegistry()
    agent = registry.pick(
        "code",
        Counter(),
        allowed_ids={"engineer"},
        allowed_tools={"read_file"},
    )
    assert agent is not None
    assert agent.id == "engineer"
    assert agent.tools == ["read_file"]

    assert registry.pick("code", Counter(), allowed_ids={"missing"}) is None


def test_router_prefers_primary_then_returns_explicit_fallback(store):
    add_provider(store, "primary", "主模型", '{"code": 5}')
    add_provider(store, "fallback", "备选模型", '{"code": 10}')
    router = ModelRouter(store)

    candidates = router.candidates(
        "code",
        allowed_ids={"primary", "fallback"},
        fallback_ids={"fallback"},
    )
    assert [provider["id"] for provider in candidates] == ["primary", "fallback"]
    assert router.pick(
        "code",
        Counter(),
        allowed_ids={"primary", "fallback"},
        fallback_ids={"fallback"},
    )["id"] == "primary"


def test_disabled_primary_can_use_enabled_fallback(store):
    add_provider(store, "primary", "主模型", '{"code": 9}', enabled=False)
    add_provider(store, "fallback", "备选模型", '{"code": 8}')
    cluster = store.save_cluster({
        "name": "授权变化",
        "provider_ids": ["primary"],
        "fallback_provider_ids": ["fallback"],
        "planner_id": "primary",
    })

    snapshot = build_cluster_snapshot(store, cluster["id"])

    assert snapshot["provider_ids"] == []
    assert snapshot["fallback_provider_ids"] == ["fallback"]
    assert snapshot["planner_id"] == "fallback"


def test_old_cluster_table_gets_new_routing_defaults(tmp_path):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE clusters ("
            "id TEXT PRIMARY KEY, name TEXT NOT NULL, provider_ids TEXT NOT NULL,"
            "planner_id TEXT NOT NULL, is_default INTEGER NOT NULL,"
            "created_at REAL NOT NULL, updated_at REAL NOT NULL)"
        )
        connection.execute(
            "INSERT INTO clusters VALUES ('old', '旧集群', '[]', '', 0, 1, 1)"
        )
        connection.commit()

    from mvp.app.store import Store

    store = Store(str(path))
    try:
        cluster = store.get_cluster("old")
        assert cluster["fallback_provider_ids"] == []
        assert cluster["agent_ids"] == []
        assert cluster["tool_allowlist"] == []
    finally:
        store.close()


def test_model_failure_records_fallback_reason_and_continues(lifecycle_runner, monkeypatch):
    runner = lifecycle_runner
    add_provider(runner.store, "primary", "主模型", '{"code": 9}')
    add_provider(runner.store, "fallback", "备选模型", '{"code": 8}')
    run = RunState(
        id="run_route",
        goal="测试改派",
        status="running",
        budget=Budget(),
        deadline_at=now() + 60,
        cluster={
            "provider_ids": ["primary"],
            "fallback_provider_ids": ["fallback"],
        },
    )
    task = TaskState(
        id="task_route",
        run_id=run.id,
        order=0,
        title="改派任务",
        instruction="验证改派",
        capability="code",
        model_id="primary",
    )
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    calls = []

    async def agent_loop(current_run, current_task, agent, provider_id=None):
        calls.append(provider_id)
        if provider_id == "primary":
            raise LLMError("主模型不可用", retryable=True)
        current_task.result = "备选完成"

    monkeypatch.setattr(runner, "_agent_loop", agent_loop)

    async def scenario():
        agent = runner.registry.get("engineer")
        await runner._execute(run, task, agent)

    asyncio.run(scenario())
    events = runner.store.get_events(run.id)
    rerouted = [event for event in events if event["type"] == "model.rerouted"]
    assert calls == ["primary", "fallback"]
    assert task.status == "done"
    assert rerouted[0]["payload"] == {
        "from_model": "primary",
        "to_model": "fallback",
        "reason": "主模型不可用",
        "attempt": 2,
    }


def test_cluster_api_persists_routing_contract_and_rejects_unknown_members(auth_client):
    add_provider(main.store, "api-primary", "API 主模型", '{"code": 8}')
    add_provider(main.store, "api-fallback", "API 备选模型", '{"code": 7}')
    headers = {"X-Requested-With": "XMLHttpRequest"}

    response = auth_client.post(
        "/api/clusters",
        json={
            "name": "API 工程集群",
            "provider_ids": ["api-primary"],
            "fallback_provider_ids": ["api-fallback"],
            "planner_id": "api-primary",
            "agent_ids": ["engineer"],
            "tool_allowlist": ["read_file", "edit_file"],
        },
        headers=headers,
    )
    assert response.status_code == 200
    cluster = response.json()["cluster"]
    assert cluster["agent_ids"] == ["engineer"]
    assert cluster["tool_allowlist"] == ["read_file", "edit_file"]
    assert [model["id"] for model in cluster["fallback_models"]] == ["api-fallback"]

    invalid_agent = auth_client.post(
        "/api/clusters",
        json={
            "name": "坏成员",
            "provider_ids": ["api-primary"],
            "agent_ids": ["missing-agent"],
        },
        headers=headers,
    )
    assert invalid_agent.status_code == 400

    invalid_tool = auth_client.post(
        "/api/clusters",
        json={
            "name": "坏工具",
            "provider_ids": ["api-primary"],
            "tool_allowlist": ["unknown_tool"],
        },
        headers=headers,
    )
    assert invalid_tool.status_code == 400


def test_cluster_without_capable_member_sets_run_failure(lifecycle_runner):
    runner = lifecycle_runner
    run = RunState(
        id="run_no_agent",
        goal="测试成员能力不足",
        status="running",
        budget=Budget(),
        deadline_at=now() + 60,
        cluster={"agent_ids": ["reviewer"]},
    )
    task = TaskState(
        id="task_no_agent",
        run_id=run.id,
        order=0,
        title="代码任务",
        instruction="验证成员能力",
        capability="code",
    )
    runner.store.create_run(run)
    runner.store.create_tasks([task])
    run.tasks = [task]

    asyncio.run(runner._schedule(run))

    assert task.status == "failed"
    assert run.error == "没有可用 Agent 能处理能力: code"
