from __future__ import annotations

import asyncio
import time
from typing import Any

from .bus import EventBus
from .devices import operation_digest
from .models import new_id


class ApprovalDecisionError(ValueError):
    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


class ApprovalManager:
    """Persist approval decisions; use in-process signals to wake tool calls."""

    def __init__(self, bus: EventBus, timeout: int = 300) -> None:
        self.bus = bus
        self.store = bus.store
        self.timeout = max(10, timeout)
        self._waiters: dict[str, asyncio.Event] = {}

    @staticmethod
    def verify_binding(record: dict[str, Any], tool: str, args: dict[str, Any], target: dict[str, Any]) -> None:
        if record["target"] != target or record["digest"] != operation_digest(tool, args):
            raise RuntimeError(f"操作 {record['operation_id']} 的审批目标或参数已变更，请人工核对")

    async def request(
        self,
        run_id: str,
        task_id: str,
        tool: str,
        args: dict[str, Any],
        *,
        operation_id: str,
        target: dict[str, Any],
    ) -> dict[str, Any] | None:
        stamp = time.time()
        record, created = self.store.ensure_approval({
            "id": new_id("appr"),
            "operation_id": operation_id,
            "run_id": run_id,
            "task_id": task_id,
            "tool": tool,
            "args": args,
            "target": target,
            "digest": operation_digest(tool, args),
            "created_at": stamp,
            "expires_at": stamp + self.timeout,
        })
        if (record["run_id"], record["task_id"], record["tool"]) != (run_id, task_id, tool):
            raise RuntimeError(f"操作 {operation_id} 的审批目标或参数已变更，请人工核对")
        self.verify_binding(record, tool, args, target)
        if record["status"] != "pending":
            return record if record["status"] == "approved" else None
        approval_id = record["id"]
        wake = asyncio.Event()
        self._waiters[approval_id] = wake
        try:
            if created:
                await self.bus.publish(run_id, "tool.approval_required", record, task_id)
            try:
                await asyncio.wait_for(wake.wait(), timeout=max(0, record["expires_at"] - time.time()))
            except asyncio.TimeoutError:
                pass
            saved, changed = self.store.decide_approval(approval_id)
            if changed:
                await self._publish_decision(saved)
            return saved if saved and saved["status"] == "approved" else None
        finally:
            self._waiters.pop(approval_id, None)

    async def _publish_decision(self, record: dict[str, Any]) -> None:
        if record["status"] == "expired":
            await self.bus.publish(
                record["run_id"], "tool.approval_timeout",
                {"id": record["id"], "message": "等待审批超时，已拒绝执行"}, record["task_id"],
            )
        else:
            await self.bus.publish(
                record["run_id"], "tool.approval_resolved",
                {"id": record["id"], "approved": record["status"] == "approved", "tool": record["tool"]},
                record["task_id"],
            )

    def list_pending(self, run_id: str | None = None) -> list[dict[str, Any]]:
        return self.store.list_pending_approvals(run_id)

    async def resolve(self, approval_id: str, approved: bool) -> dict[str, Any]:
        decision = "approved" if approved else "denied"
        record, changed = self.store.decide_approval(approval_id, decision)
        if record is None:
            raise ApprovalDecisionError(404, "找不到这项审批")
        if changed:
            wake = self._waiters.get(approval_id)
            if wake is not None:
                wake.set()
            await self._publish_decision(record)
        if record["status"] == "expired":
            raise ApprovalDecisionError(410, "审批已过期")
        if record["status"] == "revoked":
            raise ApprovalDecisionError(409, "审批已随运行取消")
        if record["status"] != decision:
            raise ApprovalDecisionError(409, "此命令已有不同的审批决定")
        return record

    def cancel_run(self, run_id: str) -> None:
        self.store.revoke_run_approvals(run_id)
