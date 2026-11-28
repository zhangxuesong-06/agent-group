import pytest

from mvp.app import main as app_main
from mvp.app.models import Budget, RunState, now


def make_run(run_id: str, status: str) -> RunState:
    return RunState(
        id=run_id,
        goal="继续整理结果",
        status=status,
        budget=Budget(max_steps=12, max_tokens=40_000, max_usd=0.3, deadline_sec=120),
        deadline_at=now() + 120,
    )


@pytest.mark.parametrize("status", ["planning", "running", "cancelling"])
def test_rerun_rejects_active_source_runs(auth_client, status):
    run = make_run(f"rerun_active_{status}", status)
    app_main.store.create_run(run)

    response = auth_client.post(
        f"/api/runs/{run.id}/rerun",
        headers={"x-requested-with": "XMLHttpRequest"},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == "运行尚未结束，不能重跑"


def test_rerun_restarts_terminal_run(auth_client, monkeypatch):
    run = make_run("rerun_failed", "failed")
    run.error = "上次失败"
    run.cluster = {"name": "测试集群", "provider_ids": ["mock"]}
    app_main.store.create_run(run)
    calls = []

    async def start(goal, budget, *, cluster=None, device=None):
        calls.append((goal, budget, cluster, device))
        return "rerun_created"

    monkeypatch.setattr(app_main.orchestrator, "start", start)

    response = auth_client.post(
        f"/api/runs/{run.id}/rerun",
        headers={"x-requested-with": "XMLHttpRequest"},
    )

    assert response.status_code == 201
    assert response.json() == {"run_id": "rerun_created", "status": "planning"}
    assert len(calls) == 1
    goal, budget, cluster, device = calls[0]
    assert goal == run.goal
    assert budget == run.budget
    assert cluster == run.cluster
    assert device is None
