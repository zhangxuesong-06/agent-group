from __future__ import annotations

import argparse
import asyncio
import ctypes
import hashlib
import json
import os
import platform
import signal
import socket
import sqlite3
import sys
import time
from pathlib import Path
from contextlib import closing
from ctypes import wintypes
from typing import Any

import websockets

MAX_FILE_BYTES = 200_000
MAX_WRITE_BYTES = 1_000_000
MAX_OUTPUT = 200_000
OPERATION_RECEIPTS = "operation_receipts_v1"
OPERATION_CANCEL = "operation_cancel_v1"

# This worker is also distributed standalone; keep its policy in sync with app.tools.
_SECRET_ENV_NAMES = {
    "ACCESS_TOKEN", "LLM_API_KEY", "TAVILY_API_KEY", "BRAVE_API_KEY",
    "SEARXNG_URL", "CLUSTER_WORKER_TOKEN", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
    "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "DATABASE_URL", "REDIS_URL",
    "MONGO_URL", "DSN",
}
_SECRET_ENV_SUFFIXES = ("_API_KEY", "_TOKEN", "_SECRET", "_PASSWORD", "_CREDENTIALS")


def _child_env(base=None) -> dict[str, str]:
    source = os.environ if base is None else base
    return {
        key: value for key, value in source.items()
        if key.upper() not in _SECRET_ENV_NAMES
        and not key.upper().endswith(_SECRET_ENV_SUFFIXES)
    }

DENY = (
    "rm -rf /",
    "mkfs",
    "format c:",
    "shutdown",
    "reboot",
    "poweroff",
    "diskpart",
    "reg delete",
    ":(){ :|:& };:",
)


def log(message: str) -> None:
    print(f"[worker] {message}", file=sys.stderr, flush=True)


class WorkspaceError(ValueError):
    pass


class CommandCancelled(WorkspaceError):
    pass


class CommandOutcomeUnknown(WorkspaceError):
    pass


class _WindowsJob:
    class Accounting(ctypes.Structure):
        _fields_ = [
            ("times", ctypes.c_int64 * 4),
            ("total_page_faults", wintypes.DWORD),
            ("total_processes", wintypes.DWORD),
            ("active_processes", wintypes.DWORD),
            ("terminated_processes", wintypes.DWORD),
        ]

    def __init__(self) -> None:
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        handle, integer, pointer = wintypes.HANDLE, wintypes.DWORD, ctypes.c_void_p
        for name, result, args in (
            ("CreateJobObjectW", handle, (pointer, wintypes.LPCWSTR)),
            ("OpenProcess", handle, (integer, wintypes.BOOL, integer)),
            ("AssignProcessToJobObject", wintypes.BOOL, (handle, handle)),
            ("TerminateJobObject", wintypes.BOOL, (handle, integer)),
            ("QueryInformationJobObject", wintypes.BOOL, (handle, integer, pointer, integer, pointer)),
            ("CloseHandle", wintypes.BOOL, (handle,)),
        ):
            function = getattr(kernel, name)
            function.restype, function.argtypes = result, args
        self.kernel = kernel
        self.handle = kernel.CreateJobObjectW(None, None)
        if not self.handle:
            raise ctypes.WinError(ctypes.get_last_error())

    def assign(self, pid: int) -> None:
        process = self.kernel.OpenProcess(0x0101, False, pid)
        if not process:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            if not self.kernel.AssignProcessToJobObject(self.handle, process):
                raise ctypes.WinError(ctypes.get_last_error())
        finally:
            self.kernel.CloseHandle(process)

    async def terminate(self) -> None:
        if not self.kernel.TerminateJobObject(self.handle, 1):
            raise ctypes.WinError(ctypes.get_last_error())
        accounting = self.Accounting()
        deadline = time.monotonic() + 5
        while True:
            if not self.kernel.QueryInformationJobObject(
                self.handle, 1, ctypes.byref(accounting), ctypes.sizeof(accounting), None,
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            if accounting.active_processes == 0:
                return
            if time.monotonic() >= deadline:
                raise TimeoutError("等待 Windows Job 进程退出超时")
            await asyncio.sleep(0.02)

    def close(self) -> None:
        self.kernel.CloseHandle(self.handle)


async def _terminate_process_tree(process: asyncio.subprocess.Process, job: _WindowsJob | None) -> None:
    if job is not None:
        await job.terminate()
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    await asyncio.wait_for(process.wait(), timeout=5)
    if job is None:
        await asyncio.wait_for(_wait_for_process_group(process.pid), timeout=5)


async def _wait_for_process_group(group: int) -> None:
    if sys.platform != "linux":
        return
    while True:
        try:
            os.killpg(group, 0)
        except ProcessLookupError:
            return
        proc = Path("/proc")
        if (proc / "self" / "stat").is_file():
            for path in proc.glob("[0-9]*/stat"):
                try:
                    state, _, process_group, *_ = path.read_text(errors="replace").rsplit(")", 1)[-1].split()
                except (FileNotFoundError, ProcessLookupError, ValueError):
                    continue
                if process_group == str(group) and state not in ("Z", "X"):
                    break
            else:
                return
        await asyncio.sleep(0.02)


class Worker:
    def __init__(
        self, roots: list[Path], *, allow_shell: bool = True, journal_path: Path | None = None,
    ) -> None:
        self.roots = [root.expanduser().resolve() for root in roots]
        self.allow_shell = allow_shell
        self.journal_path = journal_path.expanduser().resolve() if journal_path is not None else None
        self.active_calls: dict[str, asyncio.subprocess.Process] = {}
        self._call_jobs: dict[str, asyncio.Task[Any]] = {}
        self._stopping_jobs: set[asyncio.Task[Any]] = set()
        self._mutation_lock = asyncio.Lock()
        if self.journal_path is not None:
            self.journal_path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.journal_path)) as db, db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS receipts (device TEXT, id TEXT, binding TEXT NOT NULL,"
                    " result TEXT, PRIMARY KEY (device, id))"
                )

    @property
    def capabilities(self) -> list[str]:
        capabilities = [OPERATION_CANCEL]
        if self.journal_path is not None:
            capabilities.insert(0, OPERATION_RECEIPTS)
        return capabilities

    def resolve(self, workspace: str, relative: str) -> tuple[Path, Path]:
        try:
            root = Path(workspace).expanduser().resolve()
        except OSError as exc:
            raise WorkspaceError(f"无效工作区: {exc}") from exc
        # A workspace may be a subdirectory of an authorized root.
        if not any(root == item or root.is_relative_to(item) for item in self.roots):
            raise WorkspaceError("工作区未授权")
        candidate = Path(relative)
        target = (
            candidate.expanduser().resolve()
            if candidate.is_absolute()
            else (root / candidate).resolve()
        )
        if target != root and root not in target.parents:
            raise WorkspaceError("路径超出工作区")
        if self.journal_path is not None and target.parent == self.journal_path.parent and (
            target.name == self.journal_path.name or target.name.startswith(self.journal_path.name + "-")
        ):
            raise WorkspaceError("操作回执数据库不属于工作区文件")
        return root, target

    def relative(self, root: Path, target: Path) -> str:
        try:
            return str(target.relative_to(root)).replace("\\", "/")
        except ValueError:
            return str(target)

    async def handle(self, op: str, args: dict[str, Any], *, call_id: str = "") -> Any:
        workspace = str(args.get("workspace") or "")
        if op == "fs.list":
            return self.list_files(workspace, args)
        if op == "fs.read":
            return self.read_file(workspace, args)
        if op == "fs.write":
            return self.write_file(workspace, args)
        if op == "fs.edit":
            return self.edit_file(workspace, args)
        if op == "shell.run":
            return await self.run_command(workspace, args, call_id=call_id)
        raise WorkspaceError(f"未知操作: {op}")

    async def handle_call(self, device_id: str, message: dict[str, Any]) -> dict[str, Any]:
        reply = {"type": "result", "id": message.get("id")}
        operation = message.get("operation")
        if operation is not None:
            reply["operation"] = operation
        op = str(message.get("op") or "")
        try:
            args = dict(message.get("args") or {})
            call_id = str(message.get("id") or "")
            if op in ("fs.write", "fs.edit", "shell.run"):
                if call_id in self._call_jobs:
                    raise WorkspaceError("重复的调用 ID")
                job = asyncio.create_task(self._mutate(device_id, op, args, operation, call_id))
                self._call_jobs[call_id] = job
                try:
                    result = await asyncio.shield(job)
                except asyncio.CancelledError:
                    self._cancel_job(job)
                    await asyncio.wait({job})
                    if job.cancelled():
                        raise CommandCancelled("操作尚未执行，已取消") from None
                    result = job.result()
                finally:
                    self._call_jobs.pop(call_id, None)
                    self._stopping_jobs.discard(job)
            else:
                result = await self._execute_call(device_id, op, args, operation, call_id)
            return {**reply, "ok": True, "result": result}
        except CommandCancelled as exc:
            return {**reply, "ok": False, "cancelled": True, "error": str(exc)}
        except CommandOutcomeUnknown as exc:
            return {**reply, "ok": False, "outcome_unknown": True, "error": str(exc)}
        except Exception as exc:  # noqa: BLE001 - report the tool boundary failure to the controller
            return {**reply, "ok": False, "error": f"{type(exc).__name__}: {exc}"}

    async def _execute_call(self, device_id: str, op: str, args: dict[str, Any], operation: Any, call_id: str) -> Any:
        if operation is not None:
            return await self._recorded_call(device_id, op, args, operation, call_id=call_id)
        if op == "operation.status":
            raise WorkspaceError("缺少操作标识")
        return await self.handle(op, args, call_id=call_id)

    async def _mutate(self, device_id: str, op: str, args: dict[str, Any], operation: Any, call_id: str) -> Any:
        async with self._mutation_lock:
            return await self._execute_call(device_id, op, args, operation, call_id)

    async def _recorded_call(
        self, device_id: str, op: str, args: dict[str, Any], operation: Any, *, call_id: str = "",
    ) -> Any:
        if self.journal_path is None:
            raise WorkspaceError("此 Worker 未启用操作回执")
        if not isinstance(operation, dict) or set(operation) != {"id", "run_id", "task_id", "digest"} or not all(
            isinstance(value, str) and 0 < len(value) <= 100 for value in operation.values()
        ):
            raise WorkspaceError("无效的操作标识")
        lookup = op == "operation.status"
        if not lookup:
            if op not in ("fs.write", "fs.edit", "shell.run"):
                raise WorkspaceError("此操作不支持持久化回执")
            request = json.dumps([op, args], sort_keys=True, ensure_ascii=False)
            if hashlib.sha256(request.encode("utf-8")).hexdigest() != operation["digest"]:
                raise WorkspaceError("操作参数与标识不匹配")

        key = (device_id, operation["id"])
        binding = json.dumps(operation, sort_keys=True)
        with closing(sqlite3.connect(self.journal_path)) as db, db:
            inserted = False
            if not lookup:
                inserted = bool(db.execute(
                    "INSERT OR IGNORE INTO receipts(device, id, binding) VALUES (?, ?, ?)", (*key, binding),
                ).rowcount)
            entry = db.execute("SELECT binding, result FROM receipts WHERE device=? AND id=?", key).fetchone()
        if not inserted:
            if entry is None or entry[0] != binding or entry[1] is None:
                if lookup:
                    return {"status": "unknown"}
                raise WorkspaceError("操作结果未知或标识冲突")
            result = json.loads(entry[1])
        else:
            result = await self.handle(op, args, call_id=call_id)
            with closing(sqlite3.connect(self.journal_path)) as db, db:
                db.execute("UPDATE receipts SET result=? WHERE device=? AND id=?", (json.dumps(result), *key))
        return {"status": "confirmed", "result": result} if lookup else result

    def list_files(self, workspace: str, args: dict[str, Any]) -> dict[str, Any]:
        root, target = self.resolve(workspace, str(args.get("path") or "."))
        if not target.is_dir():
            raise WorkspaceError("不是目录")
        try:
            depth = int(args.get("depth", 2))
        except (TypeError, ValueError):
            depth = 2
        depth = max(1, min(depth, 4))
        dirs_only = bool(args.get("dirs_only"))
        entries: list[dict[str, Any]] = []
        truncated = False
        # Bounded breadth-first walk. `rglob` would traverse (and sort) the whole
        # tree before the 400-entry cap applies, which is slow on big workspaces.
        frontier: list[tuple[Path, int]] = [(target, 1)]
        while frontier and not truncated:
            current, level = frontier.pop(0)
            try:
                children = sorted(current.iterdir(), key=lambda item: item.name.lower())
            except OSError:
                continue
            for path in children:
                try:
                    if not path.resolve().is_relative_to(root):
                        continue
                except (OSError, RuntimeError):
                    continue
                if path.is_dir():
                    entries.append(
                        {
                            "path": self.relative(root, path) + "/",
                            "type": "dir",
                        }
                    )
                    if level < depth:
                        frontier.append((path, level + 1))
                elif path.is_file() and not dirs_only:
                    entries.append(
                        {
                            "path": self.relative(root, path),
                            "type": "file",
                            "size": path.stat().st_size,
                        }
                    )
                if len(entries) >= 400:
                    truncated = True
                    break
        return {
            "path": self.relative(root, target),
            "workspace": str(root),
            "entries": entries,
            "truncated": truncated,
        }

    def read_file(self, workspace: str, args: dict[str, Any]) -> dict[str, Any]:
        root, target = self.resolve(workspace, str(args.get("path") or ""))
        if not target.is_file():
            raise WorkspaceError("不是文件")
        try:
            max_bytes = int(args.get("max_bytes", 20_000))
        except (TypeError, ValueError):
            max_bytes = 20_000
        max_bytes = max(1000, min(max_bytes, MAX_FILE_BYTES))
        data = target.read_bytes()
        truncated = len(data) > max_bytes
        return {
            "path": self.relative(root, target),
            "workspace": str(root),
            "bytes": len(data),
            "truncated": truncated,
            "content": data[:max_bytes].decode("utf-8", errors="replace"),
        }

    def write_file(self, workspace: str, args: dict[str, Any]) -> dict[str, Any]:
        content = args.get("content")
        if content is None:
            raise WorkspaceError("content 不能为空")
        content = str(content)
        encoded = content.encode("utf-8")
        if len(encoded) > MAX_WRITE_BYTES:
            raise WorkspaceError("内容过大")
        root, target = self.resolve(workspace, str(args.get("path") or ""))
        if target == root:
            raise WorkspaceError("path 必须是文件")
        target.parent.mkdir(parents=True, exist_ok=True)
        append = bool(args.get("append", False))
        with target.open("a" if append else "w", encoding="utf-8", newline="") as handle:
            handle.write(content)
        return {
            "path": self.relative(root, target),
            "workspace": str(root),
            "bytes": len(encoded),
            "mode": "append" if append else "write",
            "sha256": hashlib.sha256(encoded).hexdigest(),
            **({"hash_scope": "appended_bytes"} if append else {}),
        }

    def edit_file(self, workspace: str, args: dict[str, Any]) -> dict[str, Any]:
        old = str(args.get("old_string") or "")
        new = str(args.get("new_string") or "")
        if not old:
            raise WorkspaceError("old_string 不能为空")
        if len(new.encode("utf-8")) > MAX_WRITE_BYTES:
            raise WorkspaceError("new_string 过大")
        root, target = self.resolve(workspace, str(args.get("path") or ""))
        if not target.is_file():
            raise WorkspaceError("不是文件")
        raw = target.read_bytes().decode("utf-8")
        newline = "\r\n" if "\r\n" in raw else "\n"
        text = raw.replace("\r\n", "\n").replace("\r", "\n")
        old = old.replace("\r\n", "\n")
        new = new.replace("\r\n", "\n")
        count = text.count(old)
        if count == 0:
            raise WorkspaceError("找不到 old_string")
        replace_all = bool(args.get("replace_all", False))
        if count > 1 and not replace_all:
            raise WorkspaceError(f"old_string 出现 {count} 次，请提供更多上下文")
        updated = text.replace(old, new) if replace_all else text.replace(old, new, 1)
        if newline == "\r\n":
            updated = updated.replace("\n", "\r\n")
        updated_bytes = updated.encode("utf-8")
        target.write_bytes(updated_bytes)
        return {
            "path": self.relative(root, target),
            "workspace": str(root),
            "replacements": count if replace_all else 1,
            "bytes": len(updated_bytes),
            "sha256": hashlib.sha256(updated_bytes).hexdigest(),
        }

    def _file_fingerprint(self, workspace: str, relative: str) -> str | None:
        try:
            _, path = self.resolve(workspace, relative)
            if not path.exists():
                return None
            if not path.is_file():
                return "unverified"
            with path.open("rb") as handle:
                data = handle.read(MAX_WRITE_BYTES + 1)
            if len(data) <= MAX_WRITE_BYTES:
                return hashlib.sha256(data).hexdigest()
        except (OSError, RuntimeError, ValueError, WorkspaceError):
            pass
        return "unverified"

    async def run_command(
        self, workspace: str, args: dict[str, Any], *, call_id: str = "",
    ) -> dict[str, Any]:
        if not self.allow_shell:
            raise WorkspaceError("设备端已禁用命令执行")
        command = str(args.get("command") or "").strip()
        if not command:
            raise WorkspaceError("command 不能为空")
        lowered = command.lower()
        if any(pattern in lowered for pattern in DENY):
            raise WorkspaceError("命令被设备端安全策略拦截")
        root, cwd = self.resolve(workspace, str(args.get("cwd") or "."))
        if not cwd.is_dir():
            raise WorkspaceError("cwd 不是目录")
        paths = args.get("verify_paths", [])
        if not isinstance(paths, list) or len(paths) > 8 or any(not isinstance(path, str) for path in paths):
            raise WorkspaceError("verify_paths 必须是最多 8 个工作区文件路径")
        before = {
            self.relative(root, self.resolve(workspace, path)[1]): self._file_fingerprint(workspace, path)
            for path in paths
        }
        try:
            timeout = int(args.get("timeout", 60))
        except (TypeError, ValueError):
            timeout = 60
        timeout = max(1, min(timeout, 600))
        job = _WindowsJob() if os.name == "nt" else None
        process = None
        options = dict(cwd=str(cwd), env=_child_env(), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        if job is None:
            create = asyncio.create_subprocess_shell(command, start_new_session=True, **options)
        else:
            launcher = "import subprocess,sys; sys.exit(subprocess.call(sys.argv[1],shell=True) if sys.stdin.buffer.read(1) else 1)"
            create = asyncio.create_subprocess_exec(
                sys.executable, "-I", "-c", launcher, command, stdin=asyncio.subprocess.PIPE, **options,
            )
        starting = asyncio.create_task(create)
        try:
            process = await asyncio.shield(starting)
            if job is not None:
                try:
                    job.assign(process.pid)
                except OSError:
                    await process.communicate(b"")
                    raise
            if call_id:
                self.active_calls[call_id] = process
            output, _ = await asyncio.wait_for(process.communicate(b"\n" if job is not None else None), timeout=timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
            async def stop() -> None:
                try:
                    if process is None:
                        spawned = await starting
                        if job is not None:
                            await spawned.communicate(b"")
                        else:
                            await _terminate_process_tree(spawned, None)
                    else:
                        await _terminate_process_tree(process, job)
                except (OSError, TimeoutError) as cleanup_error:
                    raise CommandOutcomeUnknown("无法确认命令进程已退出") from cleanup_error

            stopping = asyncio.create_task(stop())
            try:
                await asyncio.shield(stopping)
            except asyncio.CancelledError:
                await stopping
                raise CommandCancelled("命令已取消，已确认进程退出") from None
            if isinstance(exc, asyncio.CancelledError):
                raise CommandCancelled("命令已取消，已确认进程退出") from None
            raise WorkspaceError(f"命令超时（{timeout} 秒）") from None
        finally:
            self.active_calls.pop(call_id, None)
            if job is not None:
                job.close()
        text = output.decode("utf-8", errors="replace")
        after = {path: self._file_fingerprint(workspace, path) for path in before}
        evidence = [
            {"path": path, "before": digest, "after": after[path]}
            for path, digest in before.items()
            if digest != after[path] and "unverified" not in (digest, after[path])
        ]
        return {
            "command": command,
            "cwd": self.relative(root, cwd),
            "workspace": str(root),
            "exit_code": process.returncode,
            "output_sha256": hashlib.sha256(output).hexdigest(),
            "file_evidence": evidence,
            "output": text[:MAX_OUTPUT],
            "truncated": len(text) > MAX_OUTPUT,
        }

    async def cancel_call(self, call_id: str) -> dict[str, Any]:
        task = self._call_jobs.get(call_id)
        if task is None:
            return {"id": call_id, "status": "unknown"}
        self._cancel_job(task)
        await asyncio.wait({task})
        if task.cancelled() or isinstance(task.exception(), CommandCancelled):
            return {"id": call_id, "status": "cancelled"}
        return {"id": call_id, "status": "unknown"}

    def _cancel_job(self, task: asyncio.Task[Any]) -> None:
        if not task.done() and task not in self._stopping_jobs:
            self._stopping_jobs.add(task)
            task.cancel()


async def heartbeat(websocket: Any) -> None:
    while True:
        await asyncio.sleep(20)
        await websocket.send(json.dumps({"type": "heartbeat", "ts": time.time()}))


async def run_session(uri: str, token: str, worker: Worker, name: str) -> None:
    major = int(websockets.__version__.split(".", 1)[0])
    header_key = "additional_headers" if major >= 14 else "extra_headers"
    kwargs = {
        header_key: {"Authorization": f"Bearer {token}"},
        "ping_interval": 20,
        "ping_timeout": 20,
        "max_size": 16 * 1024 * 1024,
    }
    async with websockets.connect(uri, **kwargs) as websocket:
        await websocket.send(
            json.dumps(
                {
                    "type": "hello",
                    "name": name,
                    "platform": f"{platform.system()} {platform.release()}",
                    "workspaces": [str(root) for root in worker.roots],
                    "capabilities": worker.capabilities,
                },
                ensure_ascii=False,
            )
        )
        welcome = json.loads(await websocket.recv())
        if welcome.get("type") != "welcome":
            raise RuntimeError(f"server rejected worker: {welcome}")
        log(f"connected as {welcome.get('name')} ({welcome.get('device_id')})")
        hb = asyncio.create_task(heartbeat(websocket))
        calls: dict[str, tuple[asyncio.Task[None], Any]] = {}

        async def execute(message: dict[str, Any]) -> None:
            call_id = str(message.get("id") or "")
            try:
                reply = await worker.handle_call(str(welcome["device_id"]), message)
                await websocket.send(json.dumps(reply, ensure_ascii=False))
            except websockets.exceptions.ConnectionClosed:
                pass
            finally:
                calls.pop(call_id, None)

        try:
            async for raw in websocket:
                try:
                    message = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if not isinstance(message, dict):
                    continue
                call_id = message.get("id")
                if not isinstance(call_id, str) or not call_id or len(call_id) > 100:
                    continue
                operation = message.get("operation")
                if message.get("type") == "call" and call_id not in calls:
                    calls[call_id] = (asyncio.create_task(execute(message)), operation)
                elif message.get("type") == "cancel":
                    await asyncio.sleep(0)
                    if call_id in calls and calls[call_id][1] == operation:
                        acknowledgement = await worker.cancel_call(call_id)
                    else:
                        acknowledgement = {"id": call_id, "status": "unknown"}
                    await websocket.send(json.dumps({
                        "type": "cancel_ack",
                        **acknowledgement,
                        **({"operation": operation} if isinstance(operation, dict) else {}),
                    }, ensure_ascii=False))
        finally:
            hb.cancel()
            pending = [call for call, _ in calls.values()]
            for call in pending:
                call.cancel()
            await asyncio.gather(hb, *pending, return_exceptions=True)


async def main_async(args: argparse.Namespace) -> None:
    roots = [Path(item) for item in args.workspace]
    if not roots:
        roots = [Path.cwd()]
    worker = Worker(roots, allow_shell=not args.no_shell, journal_path=args.receipt_db)
    name = args.name or socket.gethostname()
    base = args.server.rstrip("/")
    if base.startswith("https://"):
        base = "wss://" + base[len("https://") :]
    elif base.startswith("http://"):
        base = "ws://" + base[len("http://") :]
    uri = f"{base}/api/worker/ws"
    delay = 1.0
    while True:
        try:
            await run_session(uri, args.token, worker, name)
            delay = 1.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - reconnect forever
            log(f"disconnected: {type(exc).__name__}: {exc}; retrying in {delay:.0f}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Connect a workspace on this machine to the AI Cluster server."
    )
    parser.add_argument("--server", required=True, help="http(s)://host[:port]")
    parser.add_argument(
        "--token",
        default=os.getenv("CLUSTER_WORKER_TOKEN", ""),
        help="device token (or CLUSTER_WORKER_TOKEN)",
    )
    parser.add_argument("--name", default="", help="display name")
    parser.add_argument(
        "--workspace",
        action="append",
        default=[],
        help="authorized workspace root (repeatable; default: current directory)",
    )
    parser.add_argument("--no-shell", action="store_true", help="disable commands")
    parser.add_argument(
        "--receipt-db", type=Path, default=Path.home() / ".ai-cluster" / "worker-receipts.db",
        help="local SQLite file for operation receipts",
    )
    args = parser.parse_args()
    if not args.token:
        parser.error("--token or CLUSTER_WORKER_TOKEN is required")
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
