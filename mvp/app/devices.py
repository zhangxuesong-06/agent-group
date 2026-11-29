from __future__ import annotations

import asyncio
import hashlib
import json
import ntpath
import os
import posixpath
import secrets
import sys
from collections.abc import Awaitable, Callable
from typing import Any
from weakref import WeakValueDictionary


def _wait_seconds() -> float:
    try:
        return max(0.0, float(os.getenv("DEVICE_WAIT_SEC", "60")))
    except ValueError:
        return 60.0


def _log(message: str) -> None:
    print(f"[device] {message}", file=sys.stderr, flush=True)


class DeviceDisconnected(RuntimeError):
    """The worker connection dropped (as opposed to the worker returning an error)."""


class DeviceBusy(RuntimeError):
    pass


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
OPERATION_CANCEL = "operation_cancel_v1"
CANCEL_ACK_TIMEOUT = 10.0
MUTATING_OPS = frozenset(REMOTE_TOOL_OPS[tool] for tool in REMOTE_MUTATIONS)
OperationState = Callable[[str, dict[str, Any]], Awaitable[None]]


def path_within(path: str, root: str) -> bool:
    """Check lexical containment for paths exchanged between controller and worker OSes."""
    path, root = path.strip(), root.strip()
    windows = bool(ntpath.splitdrive(root)[0])
    paths = ntpath if windows else posixpath
    if not paths.isabs(root) or not paths.isabs(path):
        return False
    child = paths.normcase(paths.normpath(path))
    base = paths.normcase(paths.normpath(root))
    try:
        return paths.commonpath((child, base)) == base
    except ValueError:
        return False


def operation_digest(name: str, args: dict[str, Any]) -> str:
    request = json.dumps([name, args], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(request.encode("utf-8")).hexdigest()


class _WorkerConnection:
    def __init__(self, device_id: str, websocket: Any, capabilities: Any = None) -> None:
        self.device_id = device_id
        self.websocket = websocket
        self.ready = False
        self.receipts = isinstance(capabilities, list) and OPERATION_RECEIPTS in capabilities
        self.cancellation = isinstance(capabilities, list) and OPERATION_CANCEL in capabilities
        self.pending: dict[str, tuple[asyncio.Future[Any], dict[str, str] | None]] = {}
        self._cancel_waiters: dict[str, tuple[asyncio.Future[str], dict[str, str] | None]] = {}
        self.active_mutation: tuple[str, dict[str, str] | None] | None = None

    async def call(
        self, op: str, args: dict[str, Any], timeout: float, *,
        operation: dict[str, str] | None = None, on_dispatch: Callable[[], None] | None = None,
        on_state: OperationState | None = None,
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
        if op in MUTATING_OPS:
            self.active_mutation = (call_id, operation)
        self.pending[call_id] = (future, operation)
        try:
            try:
                await self.websocket.send_json(payload)
            except Exception as exc:  # noqa: BLE001 - connection is gone
                raise DeviceDisconnected(
                    f"设备连接已断开：{type(exc).__name__}: {exc}"
                ) from exc
            if on_state is not None:
                await on_state("dispatched", {})
            return await asyncio.wait_for(future, timeout=timeout)
        except (asyncio.CancelledError, TimeoutError):
            if op in MUTATING_OPS:
                status, details = await self._stop_mutation(call_id, operation, on_state)
                if on_state is not None:
                    await on_state(status, details)
            raise
        except DeviceDisconnected:
            if on_state is not None:
                await on_state("unknown", {"reason": "设备断开，无法确认操作结果"})
            raise
        finally:
            self.pending.pop(call_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            elif not future.done():
                future.cancel()

    async def _stop_mutation(
        self, call_id: str, operation: dict[str, str] | None, on_state: OperationState | None,
    ) -> tuple[str, dict[str, Any]]:
        if not self.cancellation:
            return "unknown", {"reason": "Worker 不支持取消确认"}
        if on_state is not None:
            await on_state("cancelling", {})
        future = asyncio.get_running_loop().create_future()
        self._cancel_waiters[call_id] = (future, operation)
        payload: dict[str, Any] = {"type": "cancel", "id": call_id}
        if operation is not None:
            payload["operation"] = operation
        try:
            async with asyncio.timeout(CANCEL_ACK_TIMEOUT):
                await self.websocket.send_json(payload)
                if await future == "cancelled":
                    return "cancelled", {"phase": "worker"}
            return "unknown", {"reason": "Worker 未确认操作停止"}
        except TimeoutError:
            return "unknown", {"reason": "等待 Worker 取消确认超时"}
        except Exception:
            return "unknown", {"reason": "设备断开，无法确认操作停止"}
        finally:
            self._cancel_waiters.pop(call_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            elif not future.done():
                future.cancel()

    def resolve(self, message: dict[str, Any]) -> None:
        call_id = str(message.get("id") or "")
        if self.active_mutation == (call_id, message.get("operation")) and (
            type(message.get("ok")) is bool and not message.get("outcome_unknown")
        ):
            self.active_mutation = None
            if message.get("cancelled") is True:
                self.resolve_cancel({**message, "status": "cancelled"})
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
        for future, _ in list(self._cancel_waiters.values()):
            if not future.done():
                future.set_exception(DeviceDisconnected(reason))
        self._cancel_waiters.clear()

    def resolve_cancel(self, message: dict[str, Any]) -> None:
        call_id = str(message.get("id") or "")
        pending = self._cancel_waiters.get(call_id)
        if pending is None:
            return
        future, operation = pending
        if not future.done() and message.get("operation") == operation:
            if message.get("status") == "cancelled" and self.active_mutation == (call_id, operation):
                self.active_mutation = None
            future.set_result(message.get("status"))


class DeviceHub:
    """In-process registry of connected device workers."""

    def __init__(self) -> None:
        self._connections: dict[str, _WorkerConnection] = {}
        self._online_events: dict[str, asyncio.Event] = {}
        self._mutation_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._unconfirmed_mutations: dict[str, dict[str, str] | None] = {}

    def online(self, device_id: str | None) -> bool:
        connection = self._connections.get(device_id) if device_id else None
        return bool(connection and connection.ready)

    def online_ids(self) -> set[str]:
        return {device_id for device_id, connection in self._connections.items() if connection.ready}

    def is_current(self, device_id: str, websocket: Any) -> bool:
        connection = self._connections.get(device_id)
        return connection is not None and connection.websocket is websocket

    def supports_receipts(self, device_id: str) -> bool:
        connection = self._connections.get(device_id)
        return bool(connection and connection.receipts)

    def supports_cancellation(self, device_id: str) -> bool:
        connection = self._connections.get(device_id)
        return bool(connection and connection.cancellation)

    def resolve_cancel(self, device_id: str, message: dict[str, Any], websocket: Any = None) -> None:
        current = self._connections.get(device_id)
        if current is not None and (websocket is None or current.websocket is websocket):
            current.resolve_cancel(message)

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

    async def attach(
        self, device_id: str, websocket: Any, *, capabilities: Any = None, welcome: dict[str, Any] | None = None,
    ) -> _WorkerConnection:
        old = self._connections.get(device_id)
        if old is not None:
            if old.websocket is websocket:
                return old
            if not old.ready:
                raise DeviceBusy("设备连接仍在初始化，请重试")
            if old.active_mutation is not None:
                raise DeviceBusy("旧连接仍有写操作未确认，暂不能替换")
        connection = _WorkerConnection(device_id, websocket, capabilities)
        self._connections[device_id] = connection
        event = self._online_event(device_id)
        event.clear()
        if old is not None:
            old.cancel_all("设备使用了新的连接")
            try:
                await old.websocket.close(code=4000, reason="replaced by a new connection")
            except Exception:  # noqa: BLE001
                pass
        if not self.is_current(device_id, websocket):
            raise DeviceDisconnected("设备连接在初始化期间断开")
        if welcome is not None:
            await websocket.send_json(welcome)
        if not self.is_current(device_id, websocket):
            raise DeviceDisconnected("设备连接在初始化期间断开")
        connection.ready = True
        event.set()
        return connection

    async def detach(
        self, device_id: str, websocket: Any | None = None, *, close: bool = False
    ) -> None:
        if close:
            self._unconfirmed_mutations.pop(device_id, None)
        current = self._connections.get(device_id)
        if current is None:
            return
        if websocket is not None and current.websocket is not websocket:
            return
        if not close and current.active_mutation is not None:
            self._unconfirmed_mutations[device_id] = current.active_mutation[1]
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
        on_state: OperationState | None = None,
    ) -> Any:
        if op in MUTATING_OPS:
            return await self._call_mutation(
                device_id, op, args, timeout, wait, operation=operation,
                on_dispatch=on_dispatch, on_state=on_state,
            )
        grace = _wait_seconds() if wait is None else max(0.0, wait)
        # Only read-only operations are safe to retry after a reconnect.
        attempts = 2 if op in ("fs.list", "fs.read") else 1
        last_error: Exception | None = None

        for attempt in range(attempts):
            connection = await self._connection_for(device_id, grace)
            try:
                return await connection.call(
                    op, args, timeout, operation=operation, on_dispatch=on_dispatch, on_state=on_state,
                )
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

    async def _call_mutation(
        self,
        device_id: str,
        op: str,
        args: dict[str, Any],
        timeout: float,
        wait: float | None,
        *,
        operation: dict[str, str] | None,
        on_dispatch: Callable[[], None] | None,
        on_state: OperationState | None,
    ) -> Any:
        operation_id = str((operation or {}).get("id") or secrets.token_hex(8))
        lock = self._mutation_locks.get(device_id)
        if lock is None:
            lock = asyncio.Lock()
            self._mutation_locks[device_id] = lock
        dispatched = False

        async def mutation_state(status: str, payload: dict[str, Any]) -> None:
            if on_state is not None:
                await on_state(status, {**payload, "operation_id": operation_id})

        def dispatch() -> None:
            nonlocal dispatched
            if on_dispatch is not None:
                on_dispatch()
            dispatched = True

        try:
            if lock.locked():
                await mutation_state("queued", {})
            async with lock:
                connection = await self._connection_for(device_id, wait)
                await self._verify_previous_mutation(connection)
                return await connection.call(
                    op, args, timeout, operation=operation, on_state=mutation_state, on_dispatch=dispatch,
                )
        except asyncio.CancelledError:
            if not dispatched:
                await mutation_state("cancelled", {"phase": "queued"})
            raise

    async def _verify_previous_mutation(self, connection: _WorkerConnection) -> None:
        device_id = connection.device_id
        active = connection.active_mutation
        if active is None and device_id not in self._unconfirmed_mutations:
            return
        binding = active[1] if active is not None else self._unconfirmed_mutations.get(device_id)
        if binding and connection.receipts:
            reply = await connection.call(
                "operation.status", {}, CANCEL_ACK_TIMEOUT, operation=binding,
            )
            if self._connections.get(device_id) is not connection:
                raise DeviceDisconnected("设备在核对上次操作时断开")
            if isinstance(reply, dict) and reply.get("status") == "confirmed" and isinstance(reply.get("result"), dict):
                connection.active_mutation = None
                self._unconfirmed_mutations.pop(device_id, None)
                return
        raise DeviceBusy("设备上次写操作结果未知，已暂停派发，请核对设备后再试")

    async def _connection_for(self, device_id: str, wait: float | None) -> _WorkerConnection:
        grace = _wait_seconds() if wait is None else max(0.0, wait)
        if not self.online(device_id):
            if not await self.wait_online(device_id, grace):
                raise RuntimeError(
                    f"目标设备已离线，等待 {grace:.0f} 秒仍未重连；请确认设备端 worker 还在运行"
                )
        connection = self._connections.get(device_id)
        if connection is None or not connection.ready:
            raise RuntimeError("目标设备未连接")
        return connection


class RemoteWorkspace:
    """Adapts the local file/command tools to a connected device worker."""

    def __init__(
        self, hub: DeviceHub, device_id: str, workspace: str,
        *, check_location: Callable[[], None] | None = None,
    ) -> None:
        self.hub = hub
        self.device_id = device_id
        self.workspace = workspace
        self.check_location = check_location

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
        kwargs = {"on_dispatch": self.check_location} if self.check_location is not None else {}
        return await self.hub.call(
            self.device_id, "operation.status", {}, operation=operation, timeout=15.0, **kwargs,
        )

    async def call(
        self, tool: str, args: dict[str, Any], *,
        operation: dict[str, str] | None = None,
        on_dispatch: Callable[[], None] | None = None,
        on_state: OperationState | None = None,
    ) -> str:
        op = REMOTE_TOOL_OPS.get(tool)
        if op is None:
            raise ValueError(f"工具 {tool} 不支持远程执行")
        def dispatch() -> None:
            if self.check_location is not None:
                self.check_location()
            if on_dispatch is not None:
                on_dispatch()

        payload = self._payload(args)
        timeout = 120.0
        if tool == "run_command":
            try:
                timeout = min(660.0, max(120.0, float(args.get("timeout") or 120) + 30))
            except (TypeError, ValueError):
                timeout = 150.0
        if operation is None:
            kwargs = {"timeout": timeout}
            if self.check_location is not None or on_dispatch is not None:
                kwargs["on_dispatch"] = dispatch
            if on_state is not None:
                kwargs["on_state"] = on_state
            result = await self.hub.call(self.device_id, op, payload, **kwargs)
        else:
            kwargs = {"timeout": timeout, "operation": operation}
            if self.check_location is not None or on_dispatch is not None:
                kwargs["on_dispatch"] = dispatch
            if on_state is not None:
                kwargs["on_state"] = on_state
            result = await self.hub.call(self.device_id, op, payload, **kwargs)
        if isinstance(result, str):
            return result
        return json.dumps(result, ensure_ascii=False)
