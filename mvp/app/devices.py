from __future__ import annotations

import asyncio
import hashlib
import json
import os
import secrets
import sys
from collections.abc import Callable
from typing import Any


def _wait_seconds() -> float:
    try:
        return max(0.0, float(os.getenv("DEVICE_WAIT_SEC", "60")))
    except ValueError:
        return 60.0


def _log(message: str) -> None:
    print(f"[device] {message}", file=sys.stderr, flush=True)


class DeviceDisconnected(RuntimeError):
    """The worker connection dropped (as opposed to the worker returning an error)."""


def new_worker_token() -> str:
    return "wbt_" + secrets.token_urlsafe(32)


def hash_worker_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


REMOTE_TOOL_OPS = {
    "list_files": "fs.list",
    "read_file": "fs.read",
    "write_file": "fs.write",
    "edit_file": "fs.edit",
    "run_command": "shell.run",
}
REMOTE_MUTATIONS = frozenset({"write_file", "edit_file", "run_command"})
OPERATION_RECEIPTS = "operation_receipts_v1"


def operation_digest(name: str, args: dict[str, Any]) -> str:
    request = json.dumps([name, args], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(request.encode("utf-8")).hexdigest()


class _WorkerConnection:
    def __init__(self, device_id: str, websocket: Any, capabilities: Any = None) -> None:
        self.device_id = device_id
        self.websocket = websocket
        self.receipts = isinstance(capabilities, list) and OPERATION_RECEIPTS in capabilities
        self.pending: dict[str, tuple[asyncio.Future[Any], dict[str, str] | None]] = {}

    async def call(
        self, op: str, args: dict[str, Any], timeout: float, *,
        operation: dict[str, str] | None = None, on_dispatch: Callable[[], None] | None = None,
    ) -> Any:
        if op == "operation.status" and not self.receipts:
            raise RuntimeError("此 Worker 不支持查询持久化操作回执")
        if not self.receipts:
            operation = None
        call_id = secrets.token_hex(8)
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        payload = {"type": "call", "id": call_id, "op": op, "args": args}
        if operation is not None:
            payload["operation"] = operation
        if on_dispatch is not None:
            on_dispatch()
        self.pending[call_id] = (future, operation)
        try:
            try:
                await self.websocket.send_json(payload)
            except Exception as exc:  # noqa: BLE001 - connection is gone
                raise DeviceDisconnected(
                    f"设备连接已断开：{type(exc).__name__}: {exc}"
                ) from exc
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            self.pending.pop(call_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            elif not future.done():
                future.cancel()

    def resolve(self, message: dict[str, Any]) -> None:
        call_id = str(message.get("id") or "")
        pending = self.pending.get(call_id)
        if pending is None:
            return
        future, operation = pending
        if future.done() or message.get("operation") != operation:
            return
        if message.get("ok"):
            future.set_result(message.get("result"))
        else:
            future.set_exception(
                RuntimeError(str(message.get("error") or "worker error"))
            )

    def cancel_all(self, reason: str = "设备连接已断开") -> None:
        for future, _ in list(self.pending.values()):
            if not future.done():
                future.set_exception(DeviceDisconnected(reason))
        self.pending.clear()


class DeviceHub:
    """In-process registry of connected device workers."""

    def __init__(self) -> None:
        self._connections: dict[str, _WorkerConnection] = {}
        self._online_events: dict[str, asyncio.Event] = {}

    def online(self, device_id: str | None) -> bool:
        return bool(device_id and device_id in self._connections)

    def online_ids(self) -> set[str]:
        return set(self._connections)

    def supports_receipts(self, device_id: str) -> bool:
        connection = self._connections.get(device_id)
        return bool(connection and connection.receipts)

    def _online_event(self, device_id: str) -> asyncio.Event:
        event = self._online_events.get(device_id)
        if event is None:
            event = asyncio.Event()
            self._online_events[device_id] = event
        if self.online(device_id):
            event.set()
        return event

    async def wait_online(self, device_id: str, timeout: float) -> bool:
        """Wait up to `timeout` seconds for a device to (re)connect."""
        if self.online(device_id):
            return True
        if timeout <= 0:
            return False
        event = self._online_event(device_id)
        if self.online(device_id):
            return True
        _log(f"等待设备 {device_id} 重连（最多 {timeout:.0f} 秒）")
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        return self.online(device_id)

    async def attach(self, device_id: str, websocket: Any, *, capabilities: Any = None) -> _WorkerConnection:
        old = self._connections.get(device_id)
        if old is not None and old.websocket is not websocket:
            try:
                await old.websocket.close(code=4000, reason="replaced by a new connection")
            except Exception:  # noqa: BLE001
                pass
            old.cancel_all("设备使用了新的连接")
        connection = _WorkerConnection(device_id, websocket, capabilities)
        self._connections[device_id] = connection
        self._online_event(device_id).set()
        return connection

    async def detach(
        self, device_id: str, websocket: Any | None = None, *, close: bool = False
    ) -> None:
        current = self._connections.get(device_id)
        if current is None:
            return
        if websocket is not None and current.websocket is not websocket:
            return
        # Remove the connection before awaiting close: detach must never yield
        # while the stale entry is still visible to another attach/call.
        current.cancel_all()
        self._connections.pop(device_id, None)
        event = self._online_events.get(device_id)
        if event is not None:
            event.clear()
        if close:
            try:
                await current.websocket.close(code=4401, reason="device deleted")
            except Exception:  # noqa: BLE001 - the peer may already be gone
                pass

    def resolve(self, device_id: str, message: dict[str, Any], websocket: Any = None) -> None:
        current = self._connections.get(device_id)
        if current is not None and (websocket is None or current.websocket is websocket):
            current.resolve(message)

    async def call(
        self,
        device_id: str,
        op: str,
        args: dict[str, Any],
        timeout: float = 120.0,
        wait: float | None = None,
        *, operation: dict[str, str] | None = None, on_dispatch: Callable[[], None] | None = None,
    ) -> Any:
        grace = _wait_seconds() if wait is None else max(0.0, wait)
        # Only read-only operations are safe to retry after a reconnect.
        attempts = 2 if op in ("fs.list", "fs.read") else 1
        last_error: Exception | None = None

        for attempt in range(attempts):
            connection = self._connections.get(device_id)
            if connection is None:
                if not await self.wait_online(device_id, grace):
                    raise RuntimeError(
                        f"目标设备已离线，等待 {grace:.0f} 秒仍未重连；请确认设备端 worker 还在运行"
                    )
                connection = self._connections.get(device_id)
                if connection is None:
                    raise RuntimeError("目标设备未连接")

            try:
                return await connection.call(op, args, timeout, operation=operation, on_dispatch=on_dispatch)
            except DeviceDisconnected as exc:
                last_error = exc
                if attempt + 1 >= attempts:
                    if op in ("fs.list", "fs.read"):
                        detail = "设备在执行过程中断开，读取未完成；设备重连后可重试"
                    else:
                        detail = (
                            "设备在执行过程中断开，操作可能已在设备上执行或只完成了一部分；"
                            "请先检查结果再决定是否重试"
                        )
                    raise DeviceDisconnected(detail) from exc
                if not await self.wait_online(device_id, grace):
                    raise RuntimeError(
                        f"设备断开后等待 {grace:.0f} 秒仍未重连"
                    ) from exc

        raise last_error or RuntimeError("目标设备未连接")


class RemoteWorkspace:
    """Adapts the local file/command tools to a connected device worker."""

    def __init__(self, hub: DeviceHub, device_id: str, workspace: str) -> None:
        self.hub = hub
        self.device_id = device_id
        self.workspace = workspace

    def _payload(self, args: dict[str, Any]) -> dict[str, Any]:
        return {**args, "workspace": self.workspace}

    def operation_key(
        self, tool: str, args: dict[str, Any], operation_id: str, run_id: str, task_id: str,
    ) -> dict[str, str]:
        return {
            "id": operation_id, "run_id": run_id, "task_id": task_id,
            "digest": operation_digest(REMOTE_TOOL_OPS[tool], self._payload(args)),
        }

    async def lookup_receipt(self, operation: dict[str, str]) -> Any:
        return await self.hub.call(self.device_id, "operation.status", {}, operation=operation, timeout=15.0)

    async def call(
        self, tool: str, args: dict[str, Any], *,
        operation: dict[str, str] | None = None, on_dispatch: Callable[[], None] | None = None,
    ) -> str:
        op = REMOTE_TOOL_OPS.get(tool)
        if op is None:
            raise ValueError(f"工具 {tool} 不支持远程执行")
        payload = self._payload(args)
        timeout = 120.0
        if tool == "run_command":
            try:
                timeout = min(660.0, max(120.0, float(args.get("timeout") or 120) + 30))
            except (TypeError, ValueError):
                timeout = 150.0
        if operation is None:
            result = await self.hub.call(self.device_id, op, payload, timeout=timeout)
        else:
            result = await self.hub.call(
                self.device_id, op, payload, timeout=timeout, operation=operation, on_dispatch=on_dispatch,
            )
        if isinstance(result, str):
            return result
        return json.dumps(result, ensure_ascii=False)
