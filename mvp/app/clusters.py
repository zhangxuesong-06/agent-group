from __future__ import annotations

from typing import Any

from .store import Store


def cluster_public(store: Store, cluster: dict[str, Any]) -> dict[str, Any]:
    """Attach live model information for the cluster settings UI."""
    by_id = {provider["id"]: provider for provider in store.list_providers()}
    models = []
    missing = []
    provider_ids = list(cluster.get("provider_ids") or [])
    provider_ids.extend(
        provider_id for provider_id in (cluster.get("fallback_provider_ids") or [])
        if provider_id not in provider_ids
    )
    for provider_id in provider_ids:
        provider = by_id.get(provider_id)
        if provider is None:
            missing.append(provider_id)
            continue
        enabled = bool(provider.get("is_active", provider.get("enabled", True)))
        models.append(
            {
                "id": provider["id"],
                "name": provider["name"],
                "model": provider["model"],
                "enabled": enabled,
            }
        )
    enabled = [model for model in models if model["enabled"]]
    fallback_models = [
        model for model in models
        if model["id"] in (cluster.get("fallback_provider_ids") or [])
    ]
    return {
        **cluster,
        "models": models,
        "fallback_models": fallback_models,
        "enabled_count": len(enabled),
        "missing_count": len(missing),
        "member_count": len(cluster.get("agent_ids") or []),
        "tool_count": len(cluster.get("tool_allowlist") or []),
        "single_model": len(enabled) <= 1,
    }


def build_cluster_snapshot(
    store: Store,
    cluster_id: str | None = None,
    cluster_mode: bool = True,
    mock: bool = False,
) -> dict[str, Any]:
    """Resolve a saved cluster (or all models) into an immutable run snapshot."""
    cluster = store.get_cluster(cluster_id) if cluster_id else None
    if cluster_id and cluster is None:
        raise ValueError("集群不存在")
    if cluster:
        name = cluster["name"]
        provider_ids = list(cluster.get("provider_ids") or [])
        fallback_provider_ids = list(cluster.get("fallback_provider_ids") or [])
        planner_id = cluster.get("planner_id") or ""
        agent_ids = list(cluster.get("agent_ids") or [])
        tool_allowlist = list(cluster.get("tool_allowlist") or [])
        snapshot_id = cluster["id"]
    else:
        name = "全部模型"
        provider_ids = [provider["id"] for provider in store.get_enabled_providers()]
        fallback_provider_ids = []
        active = store.get_active_provider()
        planner_id = active["id"] if active else ""
        agent_ids = []
        tool_allowlist = []
        snapshot_id = ""

    enabled = {
        provider["id"]: provider for provider in store.get_enabled_providers()
    }
    selected_primary = [enabled[pid] for pid in provider_ids if pid in enabled]
    selected_fallback = [
        enabled[pid] for pid in fallback_provider_ids
        if pid in enabled and pid not in provider_ids
    ]
    selected = selected_primary + selected_fallback
    if not selected:
        if mock:
            return {
                "id": snapshot_id,
                "name": name,
                "provider_ids": [],
                "fallback_provider_ids": [],
                "planner_id": "",
                "agent_ids": agent_ids,
                "tool_allowlist": tool_allowlist,
                "single_model": True,
                "models": [],
            }
        raise ValueError("集群内没有可用模型（可能已被删除或停用）")

    planner = next(
        (provider for provider in selected if provider["id"] == planner_id),
        selected[0],
    )
    single_model = (not cluster_mode) or len(selected) <= 1
    if single_model:
        selected = [planner]
    return {
        "id": snapshot_id,
        "name": name,
        "provider_ids": [provider["id"] for provider in selected_primary],
        "fallback_provider_ids": [provider["id"] for provider in selected_fallback],
        "planner_id": planner["id"],
        "agent_ids": agent_ids,
        "tool_allowlist": tool_allowlist,
        "single_model": single_model,
        "models": [
            {
                "id": provider["id"],
                "name": provider["name"],
                "model": provider["model"],
            }
            for provider in selected
        ],
    }
