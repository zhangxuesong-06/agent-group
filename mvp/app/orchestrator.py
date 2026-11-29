from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import re
from collections import Counter
from collections.abc import Coroutine
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from typing import Any, AsyncIterator, Awaitable, Callable
from weakref import WeakValueDictionary

from . import tools as tool_registry
from .agents import AgentRegistry
from .approvals import ApprovalDecisionError, ApprovalManager
from .bus import EventBus
from .config import Settings
from .devices import REMOTE_MUTATIONS, DeviceHub, RemoteWorkspace, path_within
from .llm import LLMClient, LLMError, estimate_request_tokens, estimate_tokens
from .mcp import MCPManager
from .models import (
    AgentSpec,
    Budget,
    LLMResponse,
    PlanOutput,
    PlannedTask,
    RunState,
    TaskState,
    ToolCall,
    new_id,
    now,
)
from .routing import ModelRouter
from .store import Store


class BudgetExceeded(RuntimeError):
    pass


class TaskLocationError(RuntimeError):
    pass


logger = logging.getLogger(__name__)


class _DeltaPump:
    """Coalesce token deltas into a handful of live SSE events per second.

    Deltas are transient: they are fanned out to connected clients but never
    written to SQLite. The finished message is persisted by the caller.
    """

    def __init__(
        self,
        bus: EventBus,
        run_id: str,
        task_id: str | None,
        agent: str,
        step: int,
        scope: str,
    ) -> None:
        self.bus = bus
        self.run_id = run_id
        self.task_id = task_id
        self.agent = agent
        self.step = step
        self.scope = scope
        self._buffers: dict[str, list[str]] = {"content": [], "reasoning": []}
        self._last = time.monotonic()

    async def __call__(self, text: str, kind: str = "content") -> None:
        if not text:
            return
        bucket = kind if kind in self._buffers else "content"
        self._buffers[bucket].append(text)
        size = sum(len(chunk) for chunks in self._buffers.values() for chunk in chunks)
        if size >= 140 or time.monotonic() - self._last >= 0.1:
            await self.flush()

    async def flush(self) -> None:
        self._last = time.monotonic()
        for kind, chunks in self._buffers.items():
            if not chunks:
                continue
            text = "".join(chunks)
            chunks.clear()
            await self.bus.publish(
                self.run_id,
                "model.delta",
                {
                    "agent": self.agent,
                    "step": self.step,
                    "scope": self.scope,
                    "kind": kind,
                    "text": text,
                },
                self.task_id,
                transient=True,
            )


class Orchestrator:
    """Plans a DAG, dispatches tasks by capability, and advances the state machine.

    It never executes task content itself; that is the Worker's job. Keeping the
    two separate is what allows workers to move out of process later.
    """

    def __init__(
        self,
        store: Store,
        bus: EventBus,
        llm: LLMClient,
        registry: AgentRegistry,
        settings: Settings,
        router: ModelRouter | None = None,
        approvals: ApprovalManager | None = None,
        mcp: MCPManager | None = None,
        devices: DeviceHub | None = None,
    ) -> None:
        self.store = store
        self.bus = bus
        self.llm = llm
        self.registry = registry
        self.settings = settings
        self.router = router or ModelRouter(store)
        self.approvals = approvals
        self.mcp = mcp
        self.devices = devices or DeviceHub()
        self._runs: dict[str, RunState] = {}
        self._bg: set[asyncio.Task[Any]] = set()
        self._running_tasks: dict[str, set[asyncio.Task[Any]]] = {}
        self._run_tasks: dict[str, asyncio.Task[Any]] = {}
        self._starting_runs: set[str] = set()
        # Guidance injected by the user-facing model, applied before the next
        # agent step. Each entry is consumed once per target task.
        self._guidance: dict[str, list[dict[str, Any]]] = {}
        self._run_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._model_reservations: dict[str, dict[asyncio.Future[None], tuple[int, float]]] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def start(
        self,
        goal: str,
        budget: Budget | None = None,
        cluster: dict[str, Any] | None = None,
        device: dict[str, Any] | None = None,
        locations: list[dict[str, Any]] | None = None,
    ) -> str:
        budget = budget or Budget(
            max_steps=self.settings.max_total_steps,
            max_tokens=self.settings.max_tokens,
            max_usd=self.settings.max_usd,
            deadline_sec=self.settings.deadline_sec,
        )
        cluster_data = dict(cluster or {})
        if locations:
            cluster_data["locations"] = [dict(location) for location in locations]
            cluster_data["location"] = dict(locations[0])
            if len(locations) > 1:
                cluster_data["cross_device_inventory"] = True
                cluster_data["single_model"] = False
        if device:
            cluster_data["device"] = {
                "id": device.get("id", ""),
                "name": device.get("name", ""),
                "workspace": device.get("workspace", ""),
            }
            if locations is None:
                cluster_data["location"] = self._execution_location(cluster_data)
                cluster_data["locations"] = [dict(cluster_data["location"])]
        if not cluster_data.get("location"):
            cluster_data["location"] = (
                dict(cluster_data["locations"][0])
                if cluster_data.get("locations")
                else self._execution_location(cluster_data)
            )
        cluster_data.setdefault("locations", [dict(cluster_data["location"])])
        run = RunState(
            id=new_id("run"),
            goal=goal.strip(),
            status="planning",
            budget=budget,
            deadline_at=now() + budget.deadline_sec,
            cluster=cluster_data,
        )
        async with self._run_lock(run.id):
            self.store.create_run(run)
            self.store.add_message(run.id, "user", run.goal, kind="goal")
            self._start_run_task(run, self._drive(run))
            await self.bus.publish(run.id, "run.created", {"goal": run.goal, "budget": budget.model_dump()})
        return run.id

    # ------------------------------------------------------------------
    # User-facing conversation model
    # ------------------------------------------------------------------

    GUIDE_RE = re.compile(
        r"^\s*GUIDE(?:\[([^\]]*)\])?\s*[:：]\s*(.+?)\s*$", re.MULTILINE
    )

    def add_guidance(
        self, run_id: str, text: str, task_id: str | None = None
    ) -> None:
        text = text.strip()
        if not text:
            return
        self._guidance.setdefault(run_id, []).append(
            {"task_id": task_id or None, "text": text, "consumed": set()}
        )

    def _take_guidance(self, run_id: str, task_id: str) -> list[str]:
        notes: list[str] = []
        for item in self._guidance.get(run_id, []):
            if item["task_id"] not in (None, task_id):
                continue
            if task_id in item["consumed"]:
                continue
            item["consumed"].add(task_id)
            notes.append(item["text"])
        return notes

    def _front_provider_id(self, run_data: dict[str, Any]) -> str | None:
        cluster = run_data.get("cluster") or {}
        provider_id = cluster.get("planner_id") or None
        if provider_id:
            return provider_id
        active = self.store.get_active_provider()
        return active["id"] if active else None

    @staticmethod
    def _sse(payload: dict[str, Any]) -> str:
        return "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"

    @staticmethod
    def _chat_block_reason(run_data: dict[str, Any] | None) -> str:
        if run_data is None:
            return "运行不存在"
        return {
            "planning": "运行正在规划，请稍后再发送",
            "cancelling": "运行正在停止，请稍后再发送",
        }.get(run_data["status"], "")

    async def front_chat(
        self, run_id: str, content: str
    ) -> AsyncIterator[str]:
        """Run one conversation turn through the expert-team lead.

        The lead decides between a direct reply, dispatching a new round of
        expert tasks, or guiding the tasks that are already running. Team work
        is executed in the background so it survives a dropped HTTP stream.
        """
        async with self._run_lock(run_id):
            run_data = self.store.get_run(run_id)
            blocked = self._chat_block_reason(run_data)
            if not blocked:
                user_message = self.store.add_message(
                    run_id, "user", content.strip(), kind="chat"
                )
        if blocked:
            yield self._sse({"type": "error", "error": blocked})
            return

        yield self._sse({"type": "user", "message": user_message})
        yield self._sse({"type": "status", "text": "主理人正在判断这一轮怎么做…"})

        # The lead call streams its visible reply while it decides. This is
        # what makes simple answers feel live instead of waiting for the whole
        # tool-call decision first.
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        streamed: list[str] = []

        async def lead_delta(text: str, kind: str = "content") -> None:
            if text and kind == "content":
                await queue.put(("delta", text))

        async def lead_worker() -> None:
            try:
                result = await self._lead_decision(
                    run_data, content, on_delta=lead_delta
                )
                await queue.put(("done", result))
            except Exception as exc:  # noqa: BLE001 - report to the stream
                await queue.put(("error", exc))

        lead_task = asyncio.create_task(lead_worker())
        ack_id = new_id("msg")
        ack_started = False
        decision: dict[str, Any] | None = None
        try:
            while True:
                kind, value = await queue.get()
                if kind == "delta":
                    streamed.append(value)
                    if not ack_started:
                        yield self._sse(
                            {"type": "start", "message_id": ack_id}
                        )
                        ack_started = True
                    yield self._sse(
                        {
                            "type": "delta",
                            "message_id": ack_id,
                            "text": value,
                            "kind": "content",
                        }
                    )
                elif kind == "done":
                    decision = value
                    break
                elif kind == "error":
                    yield self._sse(
                        {"type": "error", "error": f"{type(value).__name__}: {value}"}
                    )
                    return
        finally:
            if not lead_task.done():
                lead_task.cancel()
                await asyncio.gather(lead_task, return_exceptions=True)

        if decision is None:
            return
        reply = "".join(streamed).strip() or decision["reply"] or "我在。"
        action = decision["action"]
        planned = decision["tasks"]
        guides = decision["guides"]
        extra = ""
        applied = []
        new_tasks: list[TaskState] = []
        summary_id = new_id("msg")
        summary_queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        async with self._run_lock(run_id):
            fresh = self.store.get_run(run_id)
            blocked = self._chat_block_reason(fresh)
            if not blocked:
                active = fresh["status"] == "running" or self.is_active(run_id)
                active_tasks = active and any(
                    task["status"] in ("pending", "ready", "running")
                    for task in fresh["tasks"]
                )
                if action == "team" and active_tasks:
                    note = "；".join(
                        f"{item['title']}：{item['instruction']}" for item in planned
                    )
                    if note:
                        self.add_guidance(run_id, note)
                        extra = "\n\n已把新的调整要求转达给正在执行的成员。"
                        applied = [{
                            "task_id": "", "title": "全部执行中的任务", "text": note,
                        }]
                elif action == "guide" and active_tasks:
                    applied = self._apply_guides(run_id, fresh, guides)
                elif action in ("guide", "team"):
                    if active:
                        extra = "\n\n当前运行仍在收尾，请结束后再派发下一轮。"
                    elif fresh["updated_at"] != run_data["updated_at"]:
                        extra = "\n\n运行状态已更新，请确认结果后再派发下一轮。"
                    else:
                        if action == "guide":
                            planned = [
                                {
                                    "title": "按引导继续",
                                    "instruction": guide["text"],
                                    "capability": "analysis",
                                    "depends_on": [],
                                }
                                for guide in guides if guide.get("text")
                            ]
                        if planned:
                            cluster = fresh.get("cluster") or {}
                            location = cluster.get("location") or cluster.get("round_location")
                            if (
                                location and not location.get("device_id")
                                and location.get("workspace") != str(self.settings.workspace_dir)
                            ):
                                extra = "\n\n服务器工作区已变更，请在所选工作区创建新任务。"
                            else:
                                new_tasks = self._start_round(
                                    run_id, planned, summary_id, summary_queue
                                )
                reply = reply.rstrip() + extra
                ack = self.store.add_message(
                    run_id, "assistant", reply, kind="chat", message_id=ack_id
                )
        if blocked:
            yield self._sse({"type": "error", "error": blocked})
            return

        if applied:
            await self.bus.publish(run_id, "front.guided", {"guides": applied})
        if not ack_started:
            yield self._sse({"type": "start", "message_id": ack_id})
            for index in range(0, len(reply), 24):
                yield self._sse(
                    {
                        "type": "delta",
                        "message_id": ack_id,
                        "text": reply[index : index + 24],
                        "kind": "content",
                    }
                )
        elif extra:
            yield self._sse({
                "type": "delta", "message_id": ack_id, "text": extra, "kind": "content",
            })
        yield self._sse({"type": "done", "message": ack, "guides": guides})

        if not new_tasks:
            return

        yield self._sse({
            "type": "round", "status": "started", "round": new_tasks[0].round,
            "tasks": [{"id": task.id, "title": task.title} for task in new_tasks],
        })
        yield self._sse({"type": "start", "message_id": summary_id})
        while True:
            kind, value = await summary_queue.get()
            if kind == "delta":
                yield self._sse({
                    "type": "delta", "message_id": summary_id,
                    "text": value, "kind": "content",
                })
            elif kind == "done":
                yield self._sse({"type": "done", "message": value, "guides": []})
                return
            elif kind == "error":
                yield self._sse({"type": "error", "error": value})
                return

    def _start_round(
        self,
        run_id: str,
        planned: list[dict[str, Any]],
        summary_id: str,
        queue: asyncio.Queue[tuple[str, Any]],
    ) -> list[TaskState]:
        run = self.store.load_run_state(run_id)
        if not run.cluster.get("location") and not run.cluster.get("round_location"):
            run.cluster["round_location"] = self._execution_location(run.cluster)
        round_no = max((task.round for task in run.tasks), default=0) + 1
        new_tasks = self._round_tasks_from_plan(run, planned, round_no)
        run.tasks.extend(new_tasks)
        run.status = "running"
        run.error = ""
        run.cancelled = False
        run.deadline_at = now() + run.budget.deadline_sec
        self.store.create_tasks(new_tasks)
        self.store.update_run(run)
        parent = self._start_run_task(
            run, self._run_round(run, new_tasks, round_no, summary_id, queue)
        )

        def notify_if_stopped(done: asyncio.Task[Any]) -> None:
            if done.cancelled():
                queue.put_nowait(("error", run.error or "运行已中断"))

        parent.add_done_callback(notify_if_stopped)
        return new_tasks

    async def _lead_decision(
        self,
        run_data: dict[str, Any],
        content: str,
        on_delta: Callable[[str, str], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        provider_id = self._front_provider_id(run_data)
        capabilities: dict[str, str] = {}
        for agent in self.registry.all():
            for capability in agent.capabilities:
                capabilities.setdefault(capability, agent.name)
        expert_lines = [
            f"- {capability}: {name}"
            for capability, name in sorted(capabilities.items())
        ]
        tasks = run_data.get("tasks") or []
        recent_tasks = tasks[-12:]
        task_lines = [
            f"- id={task['id']} | {task['title']} | 状态={task['status']} | "
            f"第 {task.get('round') or 1} 轮"
            for task in recent_tasks
        ]
        history = [
            message
            for message in self.store.list_messages(run_data["id"])
            if message["kind"] == "chat"
        ][-8:]
        history_lines = [
            ("用户" if message["role"] == "user" else "你")
            + "："
            + message["content"][:300]
            for message in history
        ]
        prompt = "\n".join(
            [
                "你是这个专家团的主理人，直接和用户对话，并决定这一轮怎么执行。",
                f"会话目标：{run_data.get('goal', '')}",
                f"当前状态：{run_data.get('status', '')}",
                "可用专家：",
                *(expert_lines or ["- general: 通用专家"]),
                "已有任务：",
                *(task_lines or ["- 暂无"]),
                "已有交付摘要：",
                (run_data.get("result") or "暂无")[:1500],
                "本次运行可用执行位置：",
                *[
                    f"- {location.get('device_name') or location.get('device_id') or '服务器本机'} · "
                    f"{location.get('workspace')}"
                    for location in (run_data.get("cluster") or {}).get("locations", [])
                    if isinstance(location, dict) and location.get("workspace")
                ],
                "最近的对话：",
                *(history_lines or ["- 暂无"]),
                f"用户最新消息：{content.strip()}",
                "",
                "决策方式：",
                "1. 如果这一轮需要取数、调研、分析、写代码、写文档、检查或验证，"
                "请调用工具 expert_action，action=team，并给出 1-5 个任务。",
                "2. 如果有任务正在执行，用户要调整方向，请调用 expert_action，"
                "action=guide，并用 guides 指定要通知的任务；省略 task_id 表示全部。",
                "3. 如果只是普通问答、确认或基于已有结果就能回答，直接回复文本，"
                "不要调用工具。",
                "4. 调用工具时，reply 字段写要展示给用户的中文说明；任务能力必须从可用专家里选。",
                "5. 不要编造尚未发生的结果。只要这一轮需要产出新东西，就必须调用工具。",
            ]
        )
        fallback = "收到，我先看一下当前进展。"
        try:
            response = await self._budgeted_chat(
                run_data["id"],
                [{"role": "user", "content": prompt}],
                self._expert_tool_schema(),
                provider_id=provider_id,
                on_delta=on_delta,
            )
        except BudgetExceeded:
            raise
        except Exception as exc:  # noqa: BLE001 - lead failure is user-visible
            return {
                "action": "reply",
                "reply": f"主理人暂时无法响应：{type(exc).__name__}: {exc}",
                "tasks": [],
                "guides": [],
            }

        call = next(
            (item for item in response.tool_calls if item.name == "expert_action"),
            None,
        )
        if call is not None:
            data = call.arguments if isinstance(call.arguments, dict) else {}
            raw_reply = str(data.get("reply") or response.content or fallback).strip()
            action = str(data.get("action") or "team").lower()
            planned_raw = data.get("tasks") or []
            guides_raw = data.get("guides") or []
        else:
            raw = response.content.strip()
            try:
                data = self._parse_lead_json(raw)
            except Exception:  # noqa: BLE001 - fall back to a plain reply
                guides = [
                    {
                        "task_id": (match.group(1) or "").strip(),
                        "text": match.group(2).strip(),
                    }
                    for match in self.GUIDE_RE.finditer(raw)
                    if match.group(2).strip()
                ]
                return {
                    "action": "guide" if guides else "reply",
                    "reply": self.GUIDE_RE.sub("", raw).strip() or fallback,
                    "tasks": [],
                    "guides": guides,
                }
            raw_reply = str(data.get("reply") or raw or fallback).strip()
            action = str(data.get("action") or "reply").lower()
            planned_raw = data.get("tasks") or []
            guides_raw = data.get("guides") or []

        if action not in ("reply", "team", "guide"):
            action = "reply"
        planned: list[dict[str, Any]] = []
        for item in (planned_raw or [])[:5]:
            normalized = self._normalize_plan_item(item, capabilities)
            instruction = normalized["instruction"]
            if not instruction:
                continue
            planned.append(normalized)
        guides: list[dict[str, str]] = []
        for item in guides_raw or []:
            if not isinstance(item, dict) or not item.get("text"):
                continue
            guides.append(
                {
                    "task_id": str(item.get("task_id") or "").strip(),
                    "text": str(item["text"]).strip(),
                }
            )
        if action == "team" and not planned:
            action = "reply"
        if action == "guide" and not guides:
            action = "reply"
        return {
            "action": action,
            "reply": raw_reply or fallback,
            "tasks": planned,
            "guides": guides,
        }

    @staticmethod
    def _expert_tool_schema() -> list[dict[str, Any]]:
        return [
            {
                "type": "function",
                "function": {
                    "name": "expert_action",
                    "description": (
                        "派发一轮专家任务，或给正在执行的专家插话。"
                        "纯问答不要调用这个工具。"
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "action": {
                                "type": "string",
                                "enum": ["team", "guide"],
                            },
                            "reply": {
                                "type": "string",
                                "description": "展示给用户的中文说明",
                            },
                            "tasks": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "title": {"type": "string"},
                                        "instruction": {"type": "string"},
                                        "capability": {"type": "string"},
                                        "depends_on": {
                                            "type": "array",
                                            "items": {"type": "integer"},
                                        },
                                        "inputs": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                        },
                                        "outputs": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                        },
                                        "completion_criteria": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                        },
                                        "location": {
                                            "type": "object",
                                            "description": "只读任务要使用的已授权执行位置；省略则沿用运行默认位置",
                                            "properties": {
                                                "device_id": {"type": "string"},
                                                "device_name": {"type": "string"},
                                                "workspace": {"type": "string"},
                                            },
                                        },
                                    },
                                    "required": ["title", "instruction"],
                                },
                            },
                            "guides": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "task_id": {"type": "string"},
                                        "text": {"type": "string"},
                                    },
                                    "required": ["text"],
                                },
                            },
                        },
                        "required": ["action", "reply"],
                    },
                },
            }
        ]

    @staticmethod
    def _parse_lead_json(text: str) -> dict[str, Any]:
        raw = text.strip()
        if raw.startswith("```"):
            raw = raw.strip("`")
            if "\n" in raw:
                raw = raw.split("\n", 1)[1]
        start, end = raw.find("{"), raw.rfind("}")
        if start < 0 or end <= start:
            raise ValueError("不是 JSON")
        data = json.loads(raw[start : end + 1])
        if not isinstance(data, dict):
            raise ValueError("不是 JSON 对象")
        return data

    def _round_tasks_from_plan(
        self, run: RunState, planned: list[dict[str, Any]], round_no: int
    ) -> list[TaskState]:
        return self._task_states_from_plan(run, planned, round_no)

    @staticmethod
    def _normalize_plan_item(
        item: Any, capabilities: set[str] | None = None
    ) -> dict[str, Any]:
        if isinstance(item, PlannedTask):
            data = item.model_dump()
        elif isinstance(item, TaskState):
            data = {
                "title": item.title,
                "instruction": item.instruction,
                "capability": item.capability,
                "depends_on": list(item.depends_on),
                "inputs": list(item.inputs),
                "outputs": list(item.outputs),
                "completion_criteria": list(item.completion_criteria),
                "location": dict(item.location),
            }
        elif isinstance(item, dict):
            data = item
        else:
            return {
                "title": "",
                "instruction": "",
                "capability": "general",
                "depends_on": [],
                "inputs": [],
                "outputs": [],
                "completion_criteria": [],
                "location": {},
            }

        def strings(name: str, limit: int) -> list[str]:
            raw = data.get(name) or []
            if not isinstance(raw, list):
                return []
            return [str(value).strip()[:400] for value in raw if str(value).strip()][
                :limit
            ]

        raw_dependencies = data.get("depends_on") or []
        if not isinstance(raw_dependencies, list):
            raw_dependencies = []
        dependencies = [
            int(value)
            for value in raw_dependencies
            if isinstance(value, (int, float))
            and not isinstance(value, bool)
            and int(value) == value
        ][:12]
        capability = str(data.get("capability") or "general").strip()[:40]
        if capabilities is not None and capability not in capabilities:
            capability = "general"
        instruction = str(data.get("instruction") or "").strip()[:4000]
        title = str(data.get("title") or "").strip()[:120] or instruction[:40]
        location = Orchestrator._normalize_location(data.get("location"))
        return {
            "title": title,
            "instruction": instruction,
            "capability": capability,
            "depends_on": dependencies,
            "inputs": strings("inputs", 20),
            "outputs": strings("outputs", 20),
            "completion_criteria": strings("completion_criteria", 12),
            "location": location,
        }

    @staticmethod
    def _normalize_location(value: Any) -> dict[str, str]:
        if not isinstance(value, dict):
            return {}
        workspace = str(value.get("workspace") or "").strip()[:1000]
        if not workspace:
            return {}
        device_id = str(value.get("device_id") or "").strip()[:80] or None
        device_name = str(value.get("device_name") or "").strip()[:80]
        return {
            "device_id": device_id,
            "device_name": device_name or device_id or "服务器本机",
            "workspace": workspace,
        }

    def _task_states_from_plan(
        self, run: RunState, planned: list[Any], round_no: int
    ) -> list[TaskState]:
        base_order = max((task.order for task in run.tasks), default=-1) + 1
        id_by_index: dict[int, str] = {}
        tasks: list[TaskState] = []
        for index, item in enumerate(planned):
            normalized = self._normalize_plan_item(item)
            task_id = new_id("task")
            id_by_index[index] = task_id
            dependencies = [
                id_by_index[i]
                if i in id_by_index
                else f"plan-index:{i}"
                for i in normalized["depends_on"]
            ]
            tasks.append(
                TaskState(
                    id=task_id,
                    run_id=run.id,
                    order=base_order + index,
                    round=round_no,
                    title=normalized["title"],
                    instruction=normalized["instruction"],
                    capability=normalized["capability"],
                    depends_on=dependencies,
                    inputs=normalized["inputs"],
                    outputs=normalized["outputs"],
                    completion_criteria=normalized["completion_criteria"],
                    location=(
                        normalized["location"]
                        or dict(run.cluster.get("location") or run.cluster.get("round_location") or {})
                    ),
                )
            )
        return tasks

    def _apply_guides(
        self,
        run_id: str,
        run_data: dict[str, Any],
        guides: list[dict[str, str]],
    ) -> list[dict[str, str]]:
        tasks = run_data.get("tasks") or []
        by_id = {task["id"]: task for task in tasks}
        active_ids = {
            task["id"]
            for task in tasks
            if task["status"] in ("pending", "ready", "running")
        }
        applied: list[dict[str, str]] = []
        for guide in guides:
            target = guide.get("task_id") or ""
            if target and target not in by_id:
                if target.isdigit() and 0 < int(target) <= len(tasks):
                    target = tasks[int(target) - 1]["id"]
                else:
                    target = ""
            if target and target not in active_ids:
                target = ""
            text = guide["text"].strip()
            if not text:
                continue
            self.add_guidance(run_id, text, target or None)
            applied.append(
                {
                    "task_id": target,
                    "title": by_id[target]["title"] if target else "全部执行中的任务",
                    "text": text,
                }
            )
        return applied

    async def _run_round(
        self,
        run: RunState,
        tasks: list[TaskState],
        round_no: int,
        summary_id: str,
        queue: asyncio.Queue[tuple[str, Any]],
    ) -> None:
        message = None
        async with self._run_lifecycle(run):
            await self.bus.publish(
                run.id, "round.started", {
                    "round": round_no,
                    "location": run.cluster.get("location") or run.cluster.get("round_location"),
                    "tasks": [
                        {"id": task.id, "title": task.title,
                         "capability": task.capability, "agent": task.assignee}
                        for task in tasks
                    ],
                },
            )
            await self.bus.publish(run.id, "run.status", {"status": "running"})
            await self._schedule(run)
            self._check_stopping(run)
            if not run.error:
                failed = next((task for task in tasks if task.status == "failed"), None)
                if failed is not None:
                    run.error = f"{failed.title}: {failed.error}"
            summary = await self._summarize_round(run, tasks, queue)
            self._check_stopping(run)
            run.status = "failed" if run.error else "succeeded"
            self.store.update_run(run)
            message = self.store.add_message(
                run.id, "assistant", summary, kind="chat", message_id=summary_id,
            )
            await self.bus.publish(run.id, "chat.message", {"message": message})
            await self.bus.publish(
                run.id, "round.completed", {"round": round_no, "status": run.status},
            )
        await queue.put(("done", message) if message else ("error", run.error))

    async def _summarize_round(
        self,
        run: RunState,
        tasks: list[TaskState],
        queue: asyncio.Queue[tuple[str, Any]],
    ) -> str:
        finished = [task for task in tasks if task.status == "done" and task.result]
        failed = [task for task in tasks if task.status == "failed"]
        if not finished:
            details = "\n".join(
                f"- {task.title}: {task.error or task.status}" for task in tasks
            )
            return "本轮没有产出可用结果。\n\n" + details
        material = "\n\n".join(
            f"## {task.title}\n执行者：{task.assignee or '专家'}\n{task.result[:2400]}"
            for task in finished
        )
        prompt = (
            "你是专家团主理人。本轮专家已经完成工作，请给用户一个最终答复。\n"
            "要求：直接给结论，说明关键发现和下一步；不要重复执行过程；"
            "不要编造未出现的事实；用中文。\n\n"
            f"用户目标：{run.goal}\n\n"
            f"本轮专家产出：\n{material}"
        )
        if failed:
            prompt += "\n\n未成功的任务：\n" + "\n".join(
                f"- {task.title}: {task.error or task.status}" for task in failed
            )

        async def emit(text: str, kind: str = "content") -> None:
            if text and kind == "content":
                await queue.put(("delta", text))

        try:
            response = await self._budgeted_chat(
                run,
                [{"role": "user", "content": prompt}],
                provider_id=run.cluster.get("planner_id") or None,
                on_delta=emit,
            )
            return response.content.strip() or material
        except Exception:  # noqa: BLE001 - fall back to the raw expert output
            for index in range(0, len(material), 80):
                await queue.put(("delta", material[index : index + 80]))
            return material

    def _ensure_result_message(self, run: RunState) -> None:
        if not run.result:
            return
        if any(
            message["kind"] == "result"
            for message in self.store.list_messages(run.id)
        ):
            return
        self.store.add_message(run.id, "assistant", run.result, kind="result")

    async def cancel(self, run_id: str) -> bool:
        """Request controller cancellation and wait for the run owner to exit."""
        async with self._run_lock(run_id):
            run = self._runs.get(run_id) or self.store.load_run_state(run_id)
            if run is None or run.status not in ("planning", "running", "cancelling"):
                return False
            parent = self._run_tasks.get(run_id)
            if parent is None or parent.done():
                await self._finish_cancelled(run, "运行已停止（无活动调度任务）")
                return True
            if not run.cancelled:
                run.cancelled = True
                run.status = "cancelling"
                run.error = "用户取消"
                self.store.update_run(run)
                if self.approvals is not None:
                    self.approvals.cancel_run(run_id)
                self._interrupt_parent(run_id, parent)
                await self.bus.publish(
                    run_id, "run.cancelling", {"message": "正在停止控制端调度与模型请求"},
                )
        await asyncio.wait({parent})
        if not parent.cancelled():
            parent.result()
        return run.status == "cancelled"

    def _run_lock(self, run_id: str) -> asyncio.Lock:
        lock = self._run_locks.get(run_id)
        if lock is None:
            lock = asyncio.Lock()
            self._run_locks[run_id] = lock
        return lock

    def _start_run_task(
        self, run: RunState, work: Coroutine[Any, Any, None]
    ) -> asyncio.Task[Any]:
        self._runs[run.id] = run
        self._starting_runs.add(run.id)
        parent = asyncio.create_task(work)
        self._run_tasks[run.id] = parent
        self._bg.add(parent)
        parent.add_done_callback(lambda done: self._forget_run_task(run.id, done))
        parent.add_done_callback(self._bg.discard)
        return parent

    def _interrupt_parent(self, run_id: str, parent: asyncio.Task[Any]) -> None:
        if run_id not in self._starting_runs and not parent.done() and not parent.cancelling():
            parent.cancel()

    def _forget_run_task(self, run_id: str, job: asyncio.Task[Any]) -> None:
        if self._run_tasks.get(run_id) is job:
            self._run_tasks.pop(run_id, None)

    async def _finish_cancelled(self, run: RunState, reason: str) -> None:
        if self.approvals is not None:
            self.approvals.cancel_run(run.id)
        run.cancelled = True
        run.status = "cancelled"
        run.error = reason
        for task in run.tasks:
            if task.status in ("pending", "ready", "running"):
                task.status = "skipped"
                task.error = "运行已停止"
                task.failure_category = "cancelled"
                task.finished_at = now()
                self.store.update_task(task)
        self.store.update_run(run)
        await self.bus.publish(
            run.id, "run.cancelled", {"reason": reason, "controller_stopped": True},
        )

    def _forget_job(self, run_id: str, job: asyncio.Task[Any]) -> None:
        jobs = self._running_tasks.get(run_id)
        if jobs is None:
            return
        jobs.discard(job)
        if not jobs:
            self._running_tasks.pop(run_id, None)

    async def recover_interrupted_runs(self) -> list[str]:
        """Resume runs that were active when the previous process stopped.

        Completed tasks stay done. In-flight tasks are put back to pending and
        continue from their step checkpoint, so a restart does not throw away
        the whole run.
        """
        recovered: list[str] = []
        for run_id in self.store.interrupted_run_ids():
            async with self._run_lock(run_id):
                if self.is_active(run_id):
                    continue
                try:
                    run = self.store.load_run_state(run_id)
                except (TypeError, ValueError, KeyError, OverflowError):
                    logger.warning("Skipping invalid run state during recovery: %s", run_id)
                    continue
                if run is None or run.status not in ("planning", "running", "cancelling"):
                    continue
                if run.status == "cancelling":
                    await self._finish_cancelled(run, "服务重启时已取消")
                    continue
                run.error = ""
                run.deadline_at = now() + run.budget.deadline_sec
                reset = self._reset_interrupted_tasks(run)
                run.status = "running" if run.tasks else "planning"
                self.store.update_run(run)
                self._start_run_task(
                    run, self._continue_run(run) if run.tasks else self._drive(run)
                )
                await self.bus.publish(
                    run.id, "run.recovered", {
                        "tasks": len(run.tasks), "reset": reset,
                        "message": "服务重启，已从检查点恢复",
                    },
                )
                recovered.append(run.id)
        return recovered

    def _reset_interrupted_tasks(self, run: RunState) -> int:
        reset = 0
        for task in run.tasks:
            if task.status in ("ready", "running"):
                task.status = "pending"
                task.error = ""
                task.started_at = None
                task.finished_at = None
                self.store.update_task(task)
                reset += 1
        return reset

    async def shutdown(self) -> None:
        """Stop in-flight work without turning resumable runs into cancelled."""
        parents = list(self._run_tasks.items())
        for run_id, parent in parents:
            run = self._runs.get(run_id)
            if run is not None and run.status in ("planning", "running"):
                run.shutting_down = True
                self._interrupt_parent(run_id, parent)
        if parents:
            await asyncio.wait({parent for _, parent in parents})

    def is_active(self, run_id: str) -> bool:
        parent = self._run_tasks.get(run_id)
        return parent is not None and not parent.done()

    async def resume(self, run_id: str, task_id: str | None = None) -> bool:
        async with self._run_lock(run_id):
            return await self._resume_locked(run_id, task_id)

    async def _resume_locked(self, run_id: str, task_id: str | None) -> bool:
        if self.is_active(run_id):
            return False
        run = self.store.load_run_state(run_id)
        if run is None or run.status not in ("failed", "cancelled"):
            return False

        if task_id:
            target = next((t for t in run.tasks if t.id == task_id), None)
            if target is None or target.status not in ("pending", "failed", "skipped"):
                return False
            done_ids = {t.id for t in run.tasks if t.status == "done"}
            if any(dep not in done_ids for dep in target.depends_on):
                return False
            reset_ids = {target.id}
            for task in sorted(run.tasks, key=lambda item: item.order):
                if any(dep in reset_ids for dep in task.depends_on):
                    reset_ids.add(task.id)
        else:
            reset_ids = {
                task.id for task in run.tasks if task.status != "done"
            }

        reset_tasks = [t for t in run.tasks if t.id in reset_ids]
        if not reset_tasks:
            return False
        for task in reset_tasks:
            task.status = "pending"
            task.result = ""
            task.error = ""
            task.failure_category = ""
            task.validation_status = "pending"
            task.validation_details = {}
            task.model_id = None
            task.model_name = None
            task.started_at = None
            task.finished_at = None
            self.store.update_task(task)

        run.status = "running"
        run.error = ""
        run.result = ""
        run.cancelled = False
        run.deadline_at = now() + run.budget.deadline_sec
        self.store.update_run(run)
        self._start_run_task(run, self._continue_run(run))
        await self.bus.publish(
            run.id,
            "run.resumed",
            {
                "tasks": len(reset_tasks),
                "task_id": task_id,
                "reset_task_ids": [task.id for task in reset_tasks],
            },
        )
        return True

    @staticmethod
    def _check_stopping(run: RunState) -> None:
        if run.cancelled or run.shutting_down:
            raise asyncio.CancelledError

    async def _drain_run_tasks(self, run_id: str) -> None:
        children = set(self._running_tasks.get(run_id, ()))
        for job in children:
            if not job.done() and not job.cancelling():
                job.cancel()
        if children:
            await asyncio.wait(children)

    async def _publish_run_status(self, run: RunState) -> None:
        await self.bus.publish(
            run.id, "run.status", {"status": run.status, "usage": self._usage(run)},
        )

    @asynccontextmanager
    async def _run_lifecycle(self, run: RunState) -> AsyncIterator[None]:
        self._starting_runs.discard(run.id)
        try:
            try:
                self._check_stopping(run)
                yield
                self._check_stopping(run)
            except Exception as exc:  # noqa: BLE001 - top-level guard
                await self._drain_run_tasks(run.id)
                self._check_stopping(run)
                run.status = "failed"
                run.error = f"{type(exc).__name__}: {exc}"
                self.store.update_run(run)
                await self.bus.publish(run.id, "run.failed", {"error": run.error})
        except asyncio.CancelledError:
            await self._drain_run_tasks(run.id)
            async with self._run_lock(run.id):
                if run.shutting_down and not run.cancelled:
                    self._reset_interrupted_tasks(run)
                    self.store.update_run(run)
                else:
                    await self._finish_cancelled(run, run.error or "运行被中断")
                await self._publish_run_status(run)
            raise
        else:
            self.store.update_run(run)
            self._ensure_result_message(run)
            await self._publish_run_status(run)
        finally:
            self._runs.pop(run.id, None)
            self._running_tasks.pop(run.id, None)
            self._guidance.pop(run.id, None)

    async def _continue_run(self, run: RunState) -> None:
        async with self._run_lifecycle(run):
            await self.bus.publish(run.id, "run.status", {"status": "running"})
            if run.cluster.get("single_model") and len(run.tasks) == 1:
                task = run.tasks[0]
                if task.status in ("pending", "ready"):
                    await self._execute_direct(run, task)
            else:
                await self._schedule(run)
            await self._finish(run)

    # ------------------------------------------------------------------
    # Run lifecycle
    # ------------------------------------------------------------------

    async def _drive(self, run: RunState) -> None:
        async with self._run_lifecycle(run):
            self._check_budget(run)
            await self.bus.publish(run.id, "run.status", {"status": "planning"})
            if run.cluster.get("single_model"):
                # Single-model mode: no planner/DAG, one direct task.
                run.tasks = [
                    TaskState(
                        id=new_id("task"),
                        run_id=run.id,
                        order=0,
                        title="直接执行",
                        instruction=run.goal,
                        capability="general",
                        location=dict(run.cluster.get("location") or {}),
                    )
                ]
            else:
                run.tasks = await self._plan(run)
            self._check_stopping(run)
            self.store.create_tasks(run.tasks)
            await self.bus.publish(
                run.id,
                "run.planned",
                {
                    "tasks": [
                        {
                            "id": t.id,
                            "title": t.title,
                            "capability": t.capability,
                            "depends_on": t.depends_on,
                            "location": t.location,
                        }
                        for t in run.tasks
                    ],
                    "single_model": bool(run.cluster.get("single_model")),
                },
            )
            self._check_stopping(run)
            run.status = "running"
            self.store.update_run(run)
            await self.bus.publish(run.id, "run.status", {"status": "running"})

            if run.cluster.get("single_model"):
                await self._execute_direct(run, run.tasks[0])
            else:
                await self._schedule(run)
            await self._finish(run)

    async def _finish(self, run: RunState) -> None:
        self._check_stopping(run)
        if run.error:
            run.status = "failed"
            first_failed = next(
                (t for t in run.tasks if t.status == "failed" and t.error), None
            )
            if first_failed:
                run.error = f"{first_failed.title}: {first_failed.error}"
            done_tasks = [t for t in run.tasks if t.status == "done" and t.result]
            if done_tasks:
                partial = "\n\n".join(
                    f"## {t.title}\n{t.result[:2500]}" for t in done_tasks
                )
                run.result = (
                    f"# 运行未完全完成\n\n原因：{run.error}\n\n"
                    f"以下为已完成任务的结果：\n\n{partial}"
                )
            self.store.update_run(run)
            await self.bus.publish(run.id, "run.failed", {"error": run.error})
        elif (
            run.cluster.get("single_model")
            and len(run.tasks) == 1
            and run.tasks[0].status == "done"
        ):
            # Direct single-model answer: don't spend another call on a summary.
            run.result = run.tasks[0].result
            run.status = "succeeded"
            self.store.update_run(run)
            await self.bus.publish(
                run.id,
                "run.completed",
                {"result": run.result, "usage": self._usage(run)},
            )
        elif all(t.status == "done" for t in run.tasks):
            result = await self._finalize(run)
            self._check_stopping(run)
            run.result = result
            run.status = "succeeded"
            self.store.update_run(run)
            await self.bus.publish(
                run.id,
                "run.completed",
                {"result": run.result, "usage": self._usage(run)},
            )
        else:
            run.status = "failed"
            failed = [t for t in run.tasks if t.status != "done"]
            first_error = next((t for t in failed if t.error), None)
            if first_error:
                run.error = f"{first_error.title}: {first_error.error}"
            else:
                run.error = f"存在未完成的任务: {', '.join(t.title for t in failed)}"
            self.store.update_run(run)
            await self.bus.publish(run.id, "run.failed", {"error": run.error})

    # ------------------------------------------------------------------
    # Planning
    # ------------------------------------------------------------------

    async def _plan(self, run: RunState) -> list[TaskState]:
        if run.cluster.get("cross_device_inventory"):
            planned = self._inventory_plan(run)
        elif self.llm.is_mock:
            planned = self._heuristic_plan(run.goal)
        else:
            planned = await self._llm_plan(
                run,
                run.cluster.get("planner_id") or None,
            )
            if not planned:
                planned = self._heuristic_plan(run.goal)

        tasks = self._task_states_from_plan(run, planned, round_no=1)
        for index, task in enumerate(tasks):
            task.order = index
            task.instruction = task.instruction or run.goal
            task.title = task.title or f"任务 {index + 1}"
        if not tasks:
            raise ValueError("规划器未产出任何任务")
        return tasks

    @staticmethod
    def _inventory_name(run: RunState) -> str:
        return f"inventory-{run.id}.md"

    def _inventory_plan(self, run: RunState) -> list[PlannedTask]:
        planned = [
            PlannedTask(
                title=f"目录盘点 {index + 1} · {location['device_name']}",
                instruction="用 list_files 盘点选定目录。只交接相对路径、类型、大小和截断情况，标明清单覆盖范围。",
                capability="research",
                location=location,
            )
            for index, location in enumerate(run.cluster["locations"][1:])
        ]
        filename = self._inventory_name(run)
        planned.append(PlannedTask(
            title="清单汇总",
            instruction=f"按来源整理上游清单，保留覆盖范围和截断说明。用 write_file 将汇总一次写入 {filename}。",
            capability="writing",
            depends_on=list(range(len(planned))),
            inputs=[source.title for source in planned],
            outputs=[filename],
        ))
        return planned

    async def _llm_plan(
        self,
        run: RunState,
        provider_id: str | None,
    ) -> list[Any]:
        allowed_agents = self._agent_ids(run)
        capabilities = sorted({
            capability
            for agent in self.registry.all()
            if allowed_agents is None or agent.id in allowed_agents
            for capability in agent.capabilities
        })
        prompt = (
            "你是多 Agent 集群的规划器。把用户目标拆成 2-6 个有依赖关系的任务。\n"
            f"每个任务的 capability 必须从 {capabilities} 中选择。\n"
            "depends_on 是任务在数组中的下标。必须避免自依赖、缺失依赖和环形依赖。\n"
            "inputs 写明任务需要的上游清单或授权工作区，outputs 写明交付物，"
            "completion_criteria 写明可核对的完成条件。\n"
            "每个任务应能被单个 Agent 在 6 步内完成。\n"
            '只输出 JSON，不要解释：{"tasks":[{"title":"...","instruction":"...",'
            '"capability":"research","depends_on":[],"inputs":[],"outputs":[],'
            '"completion_criteria":[]}]}\n\n'
            f"用户目标：{run.goal}"
        )
        pump = _DeltaPump(self.bus, run.id, None, "规划器", 0, "thinking")
        try:
            resp = await self._budgeted_chat(
                run, [{"role": "user", "content": prompt}], provider_id=provider_id, on_delta=pump,
            )
            await pump.flush()
            parsed = self._parse_plan(resp.content)
            return parsed
        except (LLMError, ValueError, json.JSONDecodeError):
            return []

    @staticmethod
    def _parse_plan(text: str) -> list[Any]:
        raw = text.strip()
        if raw.startswith("```"):
            raw = raw.strip("`")
            raw = raw.split("\n", 1)[1] if "\n" in raw else raw
        start, end = raw.find("{"), raw.rfind("}")
        if start < 0 or end <= start:
            raise ValueError("规划结果不是 JSON")
        data = json.loads(raw[start : end + 1])
        output = PlanOutput.model_validate(data)
        return output.tasks

    @staticmethod
    def _heuristic_plan(goal: str) -> list[Any]:
        if "调研" in goal and any(key in goal for key in ("引用", "来源", "文献")):
            return [
                PlannedTask(
                    title="资料调研 A",
                    instruction=f"独立收集与「{goal}」相关的第一组事实和来源。",
                    capability="research",
                    inputs=["用户目标"],
                    outputs=["调研事实 A"],
                    completion_criteria=["每条事实都附来源或明确标记待确认"],
                ),
                PlannedTask(
                    title="资料调研 B",
                    instruction=f"从另一组来源独立核对「{goal}」相关事实。",
                    capability="research",
                    inputs=["用户目标"],
                    outputs=["调研事实 B"],
                    completion_criteria=["记录来源、时间和可能冲突"],
                ),
                PlannedTask(
                    title="调研汇总",
                    instruction="合并两组调研结果，整理事实、来源和冲突。",
                    capability="analysis",
                    depends_on=[0, 1],
                    inputs=["调研事实 A", "调研事实 B"],
                    outputs=["调研汇总"],
                    completion_criteria=["保留来源并标出冲突"],
                ),
                PlannedTask(
                    title="引用核查",
                    instruction="逐项核查汇总中的引用是否支持对应事实。",
                    capability="review",
                    depends_on=[2],
                    inputs=["调研汇总"],
                    outputs=["引用核查结论"],
                    completion_criteria=["逐项给出通过、冲突或待确认"],
                ),
            ]
        if "盘点" in goal and any(key in goal for key in ("目录", "清单", "文件")):
            return [
                PlannedTask(
                    title="目录盘点 A",
                    instruction="盘点第一个目标目录，记录文件路径、类型和大小。",
                    capability="research",
                    inputs=["第一个目标目录"],
                    outputs=["目录清单 A"],
                    completion_criteria=["清单覆盖目录内可读文件"],
                ),
                PlannedTask(
                    title="目录盘点 B",
                    instruction="盘点第二个目标目录，记录文件路径、类型和大小。",
                    capability="research",
                    inputs=["第二个目标目录"],
                    outputs=["目录清单 B"],
                    completion_criteria=["清单覆盖目录内可读文件"],
                ),
                PlannedTask(
                    title="清单合并",
                    instruction="合并两份目录清单并标出重复项和差异。",
                    capability="analysis",
                    depends_on=[0, 1],
                    inputs=["目录清单 A", "目录清单 B"],
                    outputs=["合并清单"],
                    completion_criteria=["每个输入项都能追溯到来源清单"],
                ),
                PlannedTask(
                    title="清单核对",
                    instruction="抽查合并清单并核对关键条目。",
                    capability="review",
                    depends_on=[2],
                    inputs=["合并清单"],
                    outputs=["清单核对结论"],
                    completion_criteria=["记录抽查范围和异常项"],
                ),
            ]

        wants_code = any(
            key in goal for key in ("代码", "开发", "实现", "插件", "程序", "脚本", "工程", "API")
        )
        tasks = [
            PlannedTask(
                title="背景调研",
                instruction=f"调研与目标相关的背景、约束和关键事实：{goal}",
                capability="research",
                depends_on=[],
            ),
            PlannedTask(
                title="要点分析",
                instruction="基于调研结果，分析关键问题、主要风险与可行路径。",
                capability="analysis",
                depends_on=[0],
            ),
        ]
        if wants_code:
            tasks.append(
                PlannedTask(
                    title="实现方案",
                    instruction="给出可落地的技术方案、模块划分与关键实现要点。",
                    capability="code",
                    depends_on=[1],
                )
            )
            writer_deps = [1, 2]
        else:
            writer_deps = [1]
        tasks.append(
            PlannedTask(
                title="方案撰写",
                instruction="把调研、分析与实现方案整理成一份结构清晰的交付文档。",
                capability="writing",
                depends_on=writer_deps,
            )
        )
        tasks.append(
            PlannedTask(
                title="质量审校",
                instruction="检查交付物的完整性、事实一致性与可执行性，并给出结论。",
                capability="review",
                depends_on=[len(tasks) - 1],
            )
        )
        return tasks

    # ------------------------------------------------------------------
    # Scheduling
    # ------------------------------------------------------------------

    @staticmethod
    def _allowed_ids(run: RunState) -> set[str] | None:
        provider_ids = list(run.cluster.get("provider_ids") or [])
        provider_ids.extend(
            provider_id
            for provider_id in (run.cluster.get("fallback_provider_ids") or [])
            if provider_id not in provider_ids
        )
        return set(provider_ids) if provider_ids else None

    @staticmethod
    def _fallback_ids(run: RunState) -> set[str]:
        return set(run.cluster.get("fallback_provider_ids") or [])

    @staticmethod
    def _agent_ids(run: RunState) -> set[str] | None:
        agent_ids = run.cluster.get("agent_ids") or []
        return set(agent_ids) if agent_ids else None

    @staticmethod
    def _tool_allowlist(run: RunState) -> set[str] | None:
        tool_allowlist = run.cluster.get("tool_allowlist") or []
        return set(tool_allowlist) if tool_allowlist else None

    @staticmethod
    def _dependency_error(run: RunState) -> str | None:
        task_by_id = {task.id: task for task in run.tasks}
        for task in run.tasks:
            if task.id in task.depends_on:
                return f"任务「{task.title}」存在自依赖"
            missing = [dependency for dependency in task.depends_on if dependency not in task_by_id]
            if missing:
                return f"任务「{task.title}」存在缺失依赖: {', '.join(missing)}"

        visiting: set[str] = set()
        visited: set[str] = set()
        path: list[str] = []

        def visit(task_id: str) -> str | None:
            if task_id in visiting:
                start = path.index(task_id)
                cycle = path[start:] + [task_id]
                return "环形依赖: " + " -> ".join(cycle)
            if task_id in visited:
                return None
            visiting.add(task_id)
            path.append(task_id)
            for dependency in task_by_id[task_id].depends_on:
                error = visit(dependency)
                if error:
                    return error
            path.pop()
            visiting.remove(task_id)
            visited.add(task_id)
            return None

        for task in run.tasks:
            error = visit(task.id)
            if error:
                return error
        return None

    @staticmethod
    def _artifact_name(output: str) -> str | None:
        value = output.strip()
        if value.startswith("artifact:"):
            return value[9:].strip() or None
        if "." in value.rsplit("/", 1)[-1]:
            return value
        return None

    def _validate_completed_deliveries(self, run: RunState) -> str | None:
        for task in run.tasks:
            if task.status != "done":
                continue
            if task.validation_status == "failed":
                task.status = "failed"
                task.failure_category = "validation"
                task.error = task.error or "验收失败"
                self.store.update_task(task)
                return f"{task.title}: {task.error}"

            required = [
                name
                for name in (self._artifact_name(output) for output in task.outputs)
                if name
            ]
            if not required:
                continue
            available = {
                str(item.get("artifact") or item.get("name") or item.get("path"))
                for item in task.artifacts
                if isinstance(item, dict)
            }
            missing = [name for name in required if name not in available]
            if missing:
                task.validation_status = "failed"
                task.validation_details = {"missing_artifacts": missing}
                task.status = "failed"
                task.failure_category = "validation"
                task.error = "验收失败：缺少产物引用 " + ", ".join(missing)
                self.store.update_task(task)
                return f"{task.title}: {task.error}"
            if task.validation_status == "pending":
                task.validation_status = "passed"
                task.validation_details = {
                    "artifacts": required,
                    "criteria": list(task.completion_criteria),
                }
                self.store.update_task(task)
        return None

    @staticmethod
    def _failure_category(error: Exception) -> str:
        if isinstance(error, BudgetExceeded):
            return "budget"
        if isinstance(error, LLMError):
            return "model"
        if isinstance(error, ApprovalDecisionError):
            return "approval"
        if isinstance(error, TaskLocationError):
            return "location"
        if isinstance(error, asyncio.CancelledError):
            return "cancelled"
        if isinstance(error, (RuntimeError, ValueError)):
            return "tool"
        return "unknown"

    def _execution_location(self, cluster: dict[str, Any]) -> dict[str, Any]:
        device = cluster.get("device") or {}
        device_id = device.get("id")
        return {
            "device_id": device_id,
            "device_name": (device.get("name") or device_id) if device_id else "服务器本机",
            "workspace": device.get("workspace") if device_id else str(self.settings.workspace_dir),
        }

    def _task_location(self, run: RunState, task: TaskState) -> dict[str, Any]:
        return dict(task.location or self._run_location(run))

    def _run_location(self, run: RunState) -> dict[str, Any]:
        return dict(
            run.cluster.get("location")
            or run.cluster.get("round_location")
            or self._execution_location(run.cluster)
        )

    def _authorized_locations(self, run: RunState) -> list[dict[str, Any]]:
        raw = (run.cluster or {}).get("locations") or []
        locations = [
            self._normalize_location(item)
            for item in raw
            if isinstance(item, dict)
        ]
        locations = [location for location in locations if location]
        return locations or [self._run_location(run)]

    def _validate_task_location(self, run: RunState, task: TaskState) -> str | None:
        if not task.location and not (run.cluster or {}).get("locations"):
            return None
        location = self._task_location(run, task)
        workspace = str(location.get("workspace") or "").strip()
        device_id = str(location.get("device_id") or "").strip()
        if not workspace:
            return "任务没有有效执行工作区"

        authorized = self._authorized_locations(run)
        matching_run_locations = [
            item for item in authorized
            if str(item.get("device_id") or "") == device_id
            and path_within(workspace, item["workspace"])
            and (
                not run.cluster.get("cross_device_inventory")
                or path_within(item["workspace"], workspace)
            )
        ]
        if not matching_run_locations:
            return "任务执行位置不在本次运行的授权位置列表中"

        if not device_id:
            if workspace != str(self.settings.workspace_dir):
                return "服务器工作区已变更，请在所选工作区创建新任务"
            return None

        record = self.store.get_device(device_id)
        if record is None or not record["enabled"]:
            return "目标设备不存在"
        if not self.devices.online(device_id):
            return "目标设备当前离线"
        roots = record.get("workspaces") or []
        if not any(path_within(workspace, root) for root in roots):
            return "任务工作区不在设备当前授权范围内"
        return None

    def _require_task_location(self, run: RunState, task: TaskState) -> None:
        error = self._validate_task_location(run, task)
        if error:
            raise TaskLocationError(error)

    def _remote_for(self, run: RunState) -> RemoteWorkspace | None:
        return self._remote_for_location(self._run_location(run))

    def _remote_for_location(
        self, location: dict[str, Any], *, check_location: Callable[[], None] | None = None,
    ) -> RemoteWorkspace | None:
        device_id = location.get("device_id")
        if not device_id:
            return None
        return RemoteWorkspace(
            self.devices, str(device_id), str(location.get("workspace") or ""),
            check_location=check_location,
        )

    async def _schedule(self, run: RunState) -> None:
        running: dict[asyncio.Task[Any], TaskState] = {}
        allowed_ids = self._allowed_ids(run)
        fallback_ids = self._fallback_ids(run)
        agent_ids = self._agent_ids(run)
        tool_allowlist = self._tool_allowlist(run)
        dependency_error = self._dependency_error(run)
        blocked_titles: list[str] = []
        if dependency_error:
            run.error = dependency_error
            await self.bus.publish(
                run.id, "run.validation_failed", {"error": dependency_error}
            )

        while True:
            self._check_stopping(run)
            if run.error:
                break
            delivery_error = self._validate_completed_deliveries(run)
            if delivery_error:
                run.error = delivery_error
                await self.bus.publish(
                    run.id, "run.validation_failed", {"error": delivery_error}
                )
                break
            if time.time() > run.deadline_at:
                run.error = "超过运行截止时间"
                await self.bus.publish(run.id, "budget.exceeded", {"message": run.error})
                break

            done_ids = {t.id for t in run.tasks if t.status == "done"}
            failed_ids = {
                t.id for t in run.tasks if t.status in ("failed", "skipped")
            }
            blocked = [
                task
                for task in run.tasks
                if task.status == "pending"
                and any(dependency in failed_ids for dependency in task.depends_on)
            ]
            for task in blocked:
                task.status = "skipped"
                task.error = "上游任务失败或验收未通过"
                task.failure_category = "dependency"
                self.store.update_task(task)
                blocked_titles.append(task.title)
                await self.bus.publish(
                    run.id,
                    "task.blocked",
                    {
                        "error": task.error,
                        "category": task.failure_category,
                        "depends_on": task.depends_on,
                    },
                    task.id,
                )
            ready = [
                t
                for t in run.tasks
                if t.status == "pending" and all(dep in done_ids for dep in t.depends_on)
            ]
            if ready and not running:
                try:
                    self._check_budget(run)
                except BudgetExceeded as exc:
                    run.error = str(exc)
                    await self.bus.publish(run.id, "budget.exceeded", {"message": run.error})
                    break
            load = Counter(t.assignee for t in running.values() if t.assignee)
            model_load = Counter(
                t.model_id for t in running.values() if t.model_id
            )

            for task in ready:
                self._check_stopping(run)
                if len(running) >= self.settings.max_concurrency:
                    break
                location_error = self._validate_task_location(run, task)
                if location_error:
                    task.status = "failed"
                    task.error = location_error
                    task.failure_category = "location"
                    task.finished_at = now()
                    self.store.update_task(task)
                    await self.bus.publish(
                        run.id,
                        "task.failed",
                        {
                            "error": task.error,
                            "category": task.failure_category,
                            "location": self._task_location(run, task),
                        },
                        task.id,
                    )
                    continue
                agent = self.registry.pick(
                    task.capability,
                    load,
                    allowed_ids=agent_ids,
                    allowed_tools=tool_allowlist,
                )
                if agent is None:
                    task.status = "failed"
                    task.error = f"没有可用 Agent 能处理能力: {task.capability}"
                    task.failure_category = "routing"
                    task.finished_at = now()
                    run.error = task.error
                    self.store.update_task(task)
                    await self.bus.publish(
                        run.id,
                        "task.failed",
                        {"error": task.error, "category": task.failure_category},
                        task.id,
                    )
                    break
                previous_model_id = task.model_id
                model = self.router.pick(
                    task.capability,
                    model_load,
                    allowed_ids,
                    fallback_ids,
                )
                if model is not None:
                    task.model_id = model["id"]
                    task.model_name = f"{model['name']} · {model['model']}"
                    model_load[model["id"]] += 1
                else:
                    task.model_id = None
                    task.model_name = "默认"
                task.assignee = agent.id
                task.status = "ready"
                load[agent.id] += 1
                if previous_model_id and model and previous_model_id != model["id"]:
                    await self.bus.publish(
                        run.id,
                        "model.rerouted",
                        {
                            "from_model": previous_model_id,
                            "to_model": model["id"],
                            "reason": "原模型已不可用，按当前集群配置改派",
                            "attempt": task.attempts + 1,
                        },
                        task.id,
                    )
                await self.bus.publish(
                    run.id,
                    "task.ready",
                    {
                        "title": task.title,
                        "capability": task.capability,
                        "agent": agent.id,
                        "model": task.model_name,
                        "location": self._task_location(run, task),
                    },
                    task.id,
                )
                self._check_stopping(run)
                job = asyncio.create_task(self._execute(run, task, agent))
                running[job] = task
                self._running_tasks.setdefault(run.id, set()).add(job)
                job.add_done_callback(lambda done, rid=run.id: self._forget_job(rid, done))

            self._check_stopping(run)
            if run.error:
                break

            if not running:
                pending = [t for t in run.tasks if t.status == "pending"]
                if pending:
                    failed = next(
                        (t for t in run.tasks if t.status == "failed" and t.error), None
                    )
                    if failed is not None:
                        run.error = f"{failed.title}: {failed.error}"
                    else:
                        run.error = "调度死锁：存在待执行任务但没有可运行任务"
                    for t in pending:
                        t.status = "skipped"
                        t.error = "依赖失败或调度死锁"
                        t.failure_category = "dependency"
                        self.store.update_task(t)
                if blocked_titles and not run.error:
                    run.error = (
                        "上游任务失败，无法继续: "
                        + "、".join(blocked_titles)
                    )
                break

            done, _ = await asyncio.wait(
                set(running), timeout=0.5, return_when=asyncio.FIRST_COMPLETED
            )
            for job in done:
                running.pop(job, None)

        # Stop remaining work after a budget or scheduling failure.
        if running:
            for job in running:
                if not job.done():
                    job.cancel()
            await asyncio.wait(running)
            for task in running.values():
                if task.status not in ("done", "failed"):
                    task.status = "skipped"
                    task.error = run.error or "运行已取消"
                    task.failure_category = (
                        "budget" if "预算" in task.error else "cancelled"
                    )
                    task.finished_at = now()
                    self.store.update_task(task)

        # Mark tasks that can never run because an upstream failed.
        for task in run.tasks:
            if task.status == "pending":
                task.status = "skipped"
                task.error = run.error or "上游任务失败或运行已终止"
                task.failure_category = (
                    "budget" if "预算" in task.error else "dependency"
                )
                self.store.update_task(task)
        if blocked_titles and not run.error:
            run.error = "上游任务失败，无法继续: " + "、".join(blocked_titles)

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    async def _execute_direct(self, run: RunState, task: TaskState) -> None:
        """Single-model mode: one plain model call, no agent role or tools."""
        self._check_stopping(run)
        provider_id = run.cluster.get("planner_id") or None
        provider = self.store.get_provider(provider_id) if provider_id else None
        task.model_id = provider_id
        task.model_name = (
            f"{provider['name']} · {provider['model']}" if provider else "默认"
        )
        task.assignee = None
        task.status = "running"
        task.error = ""
        task.failure_category = ""
        task.started_at = now()
        task.attempts += 1
        self.store.update_task(task)
        pump = _DeltaPump(self.bus, run.id, task.id, "单模型", 1, "result")
        try:
            self._check_budget(run)
            await self.bus.publish(
                run.id, "task.started",
                {"title": task.title, "agent": "单模型", "model": task.model_name},
                task.id,
            )
            response = await self._budgeted_chat(
                run,
                [
                    {
                        "role": "system",
                        "content": (
                            "你是 AI 助手。直接、清晰地回答用户问题。"
                            "不要描述内部流程，也不要假装调用工具。"
                        ),
                    },
                    {"role": "user", "content": run.goal},
                ],
                None,
                task=task,
                agent=None,
                step=0,
                provider_id=provider_id,
                on_delta=pump,
            )
            await pump.flush()
            self._check_stopping(run)
            task.result = response.content.strip() or "（模型未返回内容）"
            task.status = "done"
            task.failure_category = ""
            task.finished_at = now()
            self.store.update_task(task)
            await self.bus.publish(
                run.id,
                "task.completed",
                {
                    "title": task.title,
                    "agent": "单模型",
                    "model": task.model_name,
                    "result": task.result[:2000],
                    "steps": task.steps,
                    "tokens": task.tokens,
                    "validation_status": task.validation_status,
                },
                task.id,
            )
        except Exception as exc:  # noqa: BLE001 - single call boundary
            task.status = "failed"
            task.error = str(exc) if isinstance(exc, BudgetExceeded) else f"{type(exc).__name__}: {exc}"
            task.failure_category = self._failure_category(exc)
            task.finished_at = now()
            run.error = task.error
            self.store.update_task(task)
            await self.bus.publish(
                run.id,
                "task.failed",
                {"error": task.error, "category": task.failure_category},
                task.id,
            )

    async def _execute(self, run: RunState, task: TaskState, agent: AgentSpec) -> None:
        self._check_stopping(run)
        # Prefer the model chosen by the router, then fall back to the next
        # best model if the first one times out or is temporarily unavailable.
        allowed_ids = self._allowed_ids(run)
        candidates = self.router.candidates(
            task.capability,
            allowed_ids,
            self._fallback_ids(run),
        )
        if allowed_ids is not None and not candidates:
            task.status = "failed"
            task.error = "集群内没有可用模型"
            task.failure_category = "routing"
            task.finished_at = now()
            run.error = task.error
            await self.bus.publish(
                run.id,
                "task.failed",
                {"error": task.error, "category": task.failure_category},
                task.id,
            )
            self.store.update_task(task)
            return
        if task.model_id:
            candidates = [p for p in candidates if p["id"] == task.model_id] + [
                p for p in candidates if p["id"] != task.model_id
            ]
        attempts = candidates[:2] or [None]
        if len(attempts) == 1:
            attempts = attempts * 2  # one retry when only one model is enabled

        task.status = "running"
        task.error = ""
        task.failure_category = ""
        task.started_at = now()
        self.store.update_task(task)
        try:
            await self.bus.publish(
                run.id, "task.started",
                {"title": task.title, "agent": agent.name, "model": task.model_name or "默认"},
                task.id,
            )
            last_error: Exception | None = None
            previous_model_id = task.model_id
            for index, model in enumerate(attempts):
                task.attempts += 1
                if model is not None:
                    task.model_id = model["id"]
                    task.model_name = f"{model['name']} · {model['model']}"
                else:
                    task.model_name = task.model_name or "默认"
                self.store.update_task(task)
                if index > 0:
                    await self.bus.publish(
                        run.id,
                        "task.retried",
                        {
                            "error": str(last_error)[:500] if last_error else "",
                            "model": task.model_name,
                            "attempt": task.attempts,
                            "category": self._failure_category(last_error) if last_error else "model",
                        },
                        task.id,
                    )
                    if model is not None and previous_model_id != model["id"]:
                        await self.bus.publish(
                            run.id,
                            "model.rerouted",
                            {
                                "from_model": previous_model_id,
                                "to_model": model["id"],
                                "reason": str(last_error or "上一模型失败")[:500],
                                "attempt": task.attempts,
                            },
                            task.id,
                        )
                if model is not None:
                    previous_model_id = model["id"]
                try:
                    self._check_stopping(run)
                    await self._agent_loop(
                        run,
                        task,
                        agent,
                        provider_id=model["id"] if model is not None else None,
                    )
                    self._check_stopping(run)
                    task.status = "done"
                    task.failure_category = ""
                    task.finished_at = now()
                    self.store.update_task(task)
                    await self.bus.publish(
                        run.id,
                        "task.completed",
                        {
                            "title": task.title,
                            "agent": agent.name,
                            "model": task.model_name,
                            "result": task.result[:2000],
                            "steps": task.steps,
                            "tokens": task.tokens,
                            "validation_status": task.validation_status,
                        },
                        task.id,
                    )
                    return
                except LLMError as exc:
                    last_error = exc
                    if not exc.retryable or index == len(attempts) - 1:
                        raise
            if last_error is not None:
                raise last_error
        except BudgetExceeded as exc:
            task.status = "failed"
            task.error = str(exc)
            task.failure_category = "budget"
            task.finished_at = now()
            await self.bus.publish(
                run.id,
                "task.failed",
                {"error": str(exc), "category": task.failure_category},
                task.id,
            )
        except Exception as exc:  # noqa: BLE001 - task boundary
            task.status = "failed"
            task.error = f"{type(exc).__name__}: {exc}"
            task.failure_category = self._failure_category(exc)
            task.finished_at = now()
            await self.bus.publish(
                run.id,
                "task.failed",
                {"error": task.error, "category": task.failure_category},
                task.id,
            )
        finally:
            self.store.update_task(task)

    async def _agent_loop(
        self,
        run: RunState,
        task: TaskState,
        agent: AgentSpec,
        provider_id: str | None = None,
    ) -> None:
        inventory = run.cluster.get("cross_device_inventory")
        location = self._task_location(run, task)
        allowed = agent.tools
        if inventory:
            self._require_task_location(run, task)
            writes_output = (
                task.round == 1 and task.outputs == [self._inventory_name(run)]
                and location == self._run_location(run)
            )
            allowed = [
                tool for tool in allowed if tool == ("write_file" if writes_output else "list_files")
            ]
            agent = replace(agent, tools=allowed)
        upstream = self._upstream_summary(run, task)
        saved = task.checkpoint or {}
        boundary = self._checkpoint_prefix(saved.get("messages"), saved.get("next_step"))
        pending_batch = saved.get("pending_batch")
        if boundary is not None:
            end, observations, nudged = boundary
            messages = saved["messages"][:end]
            start_step = saved["next_step"]
        else:
            if pending_batch is None:
                self._clear_checkpoint(task)
            messages = [
                {
                    "role": "system",
                    "content": agent.system_prompt
                    + f"\n你是集群成员「{agent.name}」，当前运行目标：{run.goal}",
                },
                {
                    "role": "user",
                    "content": (
                        f"任务：{task.title}\n"
                        f"指令：{task.instruction}\n\n"
                        f"上游结果摘要：\n{upstream or '（无，本任务是入口任务）'}\n\n"
                        "请现在执行任务：需要事实时立即调用工具，不要只描述计划或说“我会……”。"
                        "最终结论要基于工具结果，不要编造来源。"
                    ),
                },
            ]
            observations = []
            nudged = False
            start_step = 0
        ctx = tool_registry.build_context(
            self.store,
            self.settings,
            run.id,
            task.id,
            mcp=self.mcp,
            remote=self._remote_for_location(
                location, check_location=(lambda: self._require_task_location(run, task)) if inventory else None,
            ),
            location=location,
        )
        tool_schemas = tool_registry.schemas(allowed)
        if "mcp" in allowed and self.mcp is not None:
            tool_schemas += self.mcp.schemas()
        max_steps = min(agent.max_steps, self.settings.max_steps_per_task)
        compacted_notified = False

        if pending_batch is not None:
            messages, calls = self._restore_pending_batch(saved, start_step)
            if inventory:
                self._check_inventory_calls(run, calls, allowed)
            await self._complete_tool_batch(run, task, ctx, messages, observations, calls, pending_batch)
            start_step += 1
            self._save_checkpoint(task, messages, observations, nudged, start_step)

        for step in range(start_step, max_steps):
            self._check_stopping(run)

            notes = self._take_guidance(run.id, task.id)
            if notes:
                messages.append(
                    {
                        "role": "user",
                        "content": "来自对话模型的插话/引导（请在本步优先考虑）：\n"
                        + "\n".join(f"- {note}" for note in notes),
                    }
                )
                await self.bus.publish(
                    run.id,
                    "agent.guided",
                    {"title": task.title, "notes": notes},
                    task.id,
                )

            context_messages, context_tokens = self._context_messages(messages)
            if context_messages is not messages and not compacted_notified:
                compacted_notified = True
                await self.bus.publish(
                    run.id,
                    "context.compacted",
                    {
                        "task": task.title,
                        "tokens_before": estimate_tokens(messages),
                        "tokens_after": context_tokens,
                        "messages": len(context_messages),
                    },
                    task.id,
                )

            pump = _DeltaPump(
                self.bus, run.id, task.id, agent.name, step + 1, "thinking"
            )
            response = await self._budgeted_chat(
                run,
                context_messages,
                tool_schemas or None,
                task=task,
                agent=agent,
                step=step,
                observations=observations,
                provider_id=provider_id,
                on_delta=pump,
            )
            await pump.flush()
            self._check_stopping(run)
            await self.bus.publish(
                run.id,
                "agent.step",
                {
                    "agent": agent.name,
                    "step": step + 1,
                    "content": response.content[:1200],
                    "tools": [c.name for c in response.tool_calls],
                    "tokens": response.total_tokens,
                },
                task.id,
            )

            if response.tool_calls:
                if inventory:
                    self._check_inventory_calls(run, response.tool_calls, allowed)
                messages.append(
                    {
                        "role": "assistant",
                        "content": response.content or "",
                        "tool_calls": [
                            {
                                "id": call.id,
                                "type": "function",
                                "function": {
                                    "name": call.name,
                                    "arguments": json.dumps(call.arguments, ensure_ascii=False),
                                },
                            }
                            for call in response.tool_calls
                        ],
                    }
                )
                pending_batch = self._prepare_tool_batch(run, task, ctx, messages, response.tool_calls, step)
                await self._complete_tool_batch(
                    run, task, ctx, messages, observations, response.tool_calls, pending_batch,
                )
                self._save_checkpoint(
                    task, messages, observations, nudged, step + 1
                )
                continue

            content = response.content.strip()
            # Some models answer with "I will first check..." instead of doing
            # the work. Nudge once before treating that as the final result.
            if (
                not nudged
                and step == 0
                and not observations
                and (not content or self._looks_like_plan(content))
            ):
                nudged = True
                messages.append({"role": "assistant", "content": content})
                messages.append(
                    {
                        "role": "user",
                        "content": (
                            "不要只描述计划或说“我会……”。请立即调用工具获取事实；"
                            "如果已经可以直接回答，请给出包含具体发现的结论。"
                        ),
                    }
                )
                self._save_checkpoint(
                    task, messages, observations, nudged, step + 1
                )
                continue

            if inventory and not task.artifacts:
                raise ValueError("跨设备任务没有取得目录清单或写入回执")
            task.result = content or "（模型未返回内容）"
            self._clear_checkpoint(task)
            return

        # Reserve one extra turn for a conclusion without tools. This avoids
        # wasting the whole task when the model keeps calling tools until the
        # step limit.
        self._check_stopping(run)
        messages.append(
            {
                "role": "user",
                "content": (
                    "已达到工具调用上限。不要再调用工具，请基于上面的工具结果"
                    "直接给出最终答复；信息不足时明确说明不确定性。"
                ),
            }
        )
        context_messages, _ = self._context_messages(messages)
        response = await self._budgeted_chat(
            run,
            context_messages,
            None,
            task=task,
            agent=agent,
            step=max_steps,
            observations=observations,
            provider_id=provider_id,
        )
        self._check_stopping(run)
        await self.bus.publish(
            run.id,
            "agent.step",
            {
                "agent": agent.name,
                "step": max_steps + 1,
                "content": response.content[:1200],
                "tools": [],
                "tokens": response.total_tokens,
            },
            task.id,
        )
        content = response.content.strip()
        if not content:
            lines = [
                f"- {name}({json.dumps(args, ensure_ascii=False)[:120]}): {result[:400]}"
                for name, args, result in observations
            ]
            content = (
                "已达到单任务步数上限。以下是已收集的工具结果：\n"
                + ("\n".join(lines) if lines else "没有可用的工具结果。")
            )
        if inventory and not task.artifacts:
            raise ValueError("跨设备任务没有取得目录清单或写入回执")
        task.result = content
        self._clear_checkpoint(task)

    def _check_inventory_calls(
        self, run: RunState, calls: list[ToolCall], allowed: list[str],
    ) -> None:
        for call in calls:
            if call.name not in allowed:
                raise ValueError(f"跨设备盘点不允许调用 {call.name}")
            if call.name == "write_file" and (
                call.arguments.get("path") != self._inventory_name(run) or call.arguments.get("append")
            ):
                raise ValueError("汇总只能覆盖本次运行的清单文件")

    def _prepare_tool_batch(
        self, run: RunState, task: TaskState, ctx: dict[str, Any],
        messages: list[dict[str, Any]], calls: list[ToolCall], step: int,
    ) -> dict[str, Any] | None:
        remote = ctx.get("remote")
        if not any(self._needs_operation_record(call, remote) for call in calls):
            return None
        entries = []
        for call in calls:
            entry = {"id": new_id("op"), "status": "pending"}
            if call.name == "run_command" and self.approvals is not None and self.settings.command_approval:
                entry["requires_approval"] = True
            if call.name in REMOTE_MUTATIONS or call.name == "save_artifact" or call.name.startswith("mcp__"):
                entry["guarded"] = True
            if remote is not None and call.name in REMOTE_MUTATIONS:
                entry["device_id"] = remote.device_id
                entry["binding"] = remote.operation_key(call.name, call.arguments, entry["id"], run.id, task.id)
            entries.append(entry)
        batch = {"calls": entries}
        task.checkpoint = {"messages": deepcopy(messages), "next_step": step, "pending_batch": batch}
        self.store.update_task(task)
        return batch

    @staticmethod
    def _needs_operation_record(call: ToolCall, remote: RemoteWorkspace | None) -> bool:
        return (
            call.name in ("run_command", "save_artifact") or call.name.startswith("mcp__")
            or (remote is not None and call.name in REMOTE_MUTATIONS)
        )

    def _restore_pending_batch(self, saved: dict[str, Any], step: int) -> tuple[list[dict[str, Any]], list[ToolCall]]:
        try:
            messages = list(saved["messages"])
            entries = saved["pending_batch"]["calls"]
            raw_calls = messages[-1]["tool_calls"]
            if not raw_calls or len(entries) != len(raw_calls) or saved["next_step"] != step:
                raise ValueError("批次不完整")
            placeholders = [
                {"role": "tool", "tool_call_id": raw["id"], "content": ""} for raw in raw_calls
            ]
            boundary = self._checkpoint_prefix(messages + placeholders, step + 1)
            if boundary is None or boundary[0] != len(messages) + len(entries):
                raise ValueError("批次消息无效")
            for entry in entries:
                if not entry["id"] or entry["status"] not in (
                    "pending", "dispatched", "confirmed", "unknown", "cancelled",
                ):
                    raise ValueError("操作状态无效")
            calls = [ToolCall(raw["id"], name, args) for raw, (name, args, _) in zip(raw_calls, boundary[1][-len(entries):])]
        except (KeyError, IndexError, ValueError, TypeError) as exc:
            raise RuntimeError("待核对的工具批次损坏，请人工核对后再开始新运行") from exc
        return messages, calls

    async def _complete_tool_batch(
        self, run: RunState, task: TaskState, ctx: dict[str, Any],
        messages: list[dict[str, Any]], observations: list[tuple[str, dict[str, Any], str]],
        calls: list[ToolCall], batch: dict[str, Any] | None,
    ) -> None:
        if batch is not None:
            for entry in batch["calls"]:
                if entry["status"] == "cancelled":
                    raise RuntimeError(f"操作 {entry['id']} 已取消，请核对已完成的操作后再开始新运行")
        for index, call in enumerate(calls):
            self._check_stopping(run)
            self._check_deadline(run)
            entry = batch["calls"][index] if batch is not None else None
            operation_id = entry["id"] if entry is not None else new_id("op")
            event = {"tool": call.name, "args": call.arguments, "operation_id": operation_id}
            receipt: dict[str, Any] = {}
            if entry is None or entry["status"] == "pending":
                await self.bus.publish(run.id, "tool.called", event, task.id)
            if run.cluster.get("cross_device_inventory"):
                self._require_task_location(run, task)
            if entry is not None and entry["status"] == "confirmed":
                result, receipt = entry["result"], entry["receipt"]
            elif entry is not None and entry.get("guarded"):
                result = await self._recorded_tool_result(run, task, ctx, call, entry, receipt)
            else:
                try:
                    result = await self._invoke_tool(run, task, ctx, call, operation_id, receipt)
                except Exception as exc:  # noqa: BLE001 - tool errors are data
                    if run.cluster.get("cross_device_inventory"):
                        raise
                    result = json.dumps({"error": f"{type(exc).__name__}: {exc}"}, ensure_ascii=False)
            if entry is not None and entry["status"] != "confirmed":
                entry.update(status="confirmed", result=result, receipt=receipt)
            self._record_task_artifact(task, receipt)
            self.store.update_task(task)
            observations.append((call.name, call.arguments, result))
            messages.append({"role": "tool", "tool_call_id": call.id, "content": result})
            await self.bus.publish(
                run.id, "tool.result", {
                    "tool": call.name, "operation_id": operation_id, "result": result[:1500],
                    **({"receipt": receipt} if receipt else {}),
                }, task.id,
            )

    @staticmethod
    def _record_task_artifact(task: TaskState, receipt: dict[str, Any]) -> None:
        if not receipt or not any(
            receipt.get(name) for name in ("artifact", "name", "path")
        ):
            return
        artifact = {
            key: value
            for key, value in receipt.items()
            if key
            in {
                "artifact",
                "name",
                "path",
                "workspace",
                "device_id",
                "device_name",
                "sha256",
                "hash_scope",
                "output_sha256",
                "changes_verified",
            }
        }
        identity = (
            artifact.get("artifact") or artifact.get("name") or artifact.get("path"),
            artifact.get("sha256") or artifact.get("output_sha256"),
        )
        for existing in task.artifacts:
            if not isinstance(existing, dict):
                continue
            existing_identity = (
                existing.get("artifact") or existing.get("name") or existing.get("path"),
                existing.get("sha256") or existing.get("output_sha256"),
            )
            if existing_identity == identity:
                return
        task.artifacts.append(artifact)

    async def _recorded_tool_result(
        self, run: RunState, task: TaskState, ctx: dict[str, Any], call: ToolCall,
        entry: dict[str, Any], receipt: dict[str, Any],
    ) -> str:
        remote = ctx.get("remote")
        operation = entry.get("binding")
        if operation is not None and (
            remote is None or entry.get("device_id") != remote.device_id
            or operation != remote.operation_key(call.name, call.arguments, entry["id"], run.id, task.id)
        ):
            raise RuntimeError(f"操作 {entry['id']} 的目标或参数已变更，请人工核对")

        async def operation_state(status: str, payload: dict[str, Any]) -> None:
            if status == "cancelled" and (payload.get("phase") == "worker" or run.cancelled):
                entry["status"] = "cancelled"
                self.store.update_task(task)
            elif status == "unknown":
                entry["status"] = "unknown"
                self.store.update_task(task)
            await self.bus.publish(
                run.id,
                "device.operation",
                {"tool": call.name, **payload, "status": status},
                task.id,
            )

        def dispatch(approval_id: str | None) -> None:
            self._check_stopping(run)
            self._check_deadline(run)
            entry["status"] = "dispatched"
            entry["recoverable"] = bool(operation and remote.hub.supports_receipts(remote.device_id))
            if not self.store.update_task(task, dispatch_approval=approval_id):
                entry["status"] = "pending"
                raise ApprovalDecisionError(409, "审批已过期、撤销或使用")

        detail = ""
        try:
            if entry["status"] == "pending":
                if (
                    call.name == "run_command" and self.approvals is not None
                    and self.settings.command_approval and not entry.get("requires_approval")
                ):
                    entry["requires_approval"] = True
                    self.store.update_task(task)
                return await self._invoke_tool(
                    run, task, ctx, call, entry["id"], receipt, operation=operation, on_dispatch=dispatch,
                    on_state=operation_state, requires_approval=bool(entry.get("requires_approval")),
                )
            if entry.get("recoverable") and remote is not None and operation is not None:
                reply = await remote.lookup_receipt(operation)
                if (
                    isinstance(reply, dict) and reply.get("status") == "confirmed"
                    and isinstance(reply.get("result"), dict)
                ):
                    self._check_stopping(run)
                    result = json.dumps(reply["result"], ensure_ascii=False)
                    return tool_registry.format_result(call.name, result, ctx, receipt)
            else:
                detail = "当前工具或 Worker 无法查询持久化回执"
        except asyncio.CancelledError:
            if entry["status"] not in ("pending", "cancelled"):
                entry["status"] = "unknown"
                self.store.update_task(task)
            raise
        except Exception as exc:  # noqa: BLE001 - ambiguous transport or tool error
            if entry["status"] == "cancelled":
                raise RuntimeError(f"操作 {entry['id']} 已取消，设备已确认停止超时操作") from exc
            if entry["status"] == "pending":
                if call.name == "run_command" and remote is None and isinstance(exc, ValueError):
                    return json.dumps({"error": f"{type(exc).__name__}: {exc}"}, ensure_ascii=False)
                raise
            detail = str(exc)
        entry["status"] = "unknown"
        self.store.update_task(task)
        error = f"操作 {entry['id']} 结果未知，请人工核对执行环境。"
        if detail:
            error += f" {detail}"
        await self.bus.publish(
            run.id, "tool.unknown", {"tool": call.name, "operation_id": entry["id"], "error": error}, task.id,
        )
        raise RuntimeError(error)

    async def _invoke_tool(
        self, run: RunState, task: TaskState, ctx: dict[str, Any], call: ToolCall,
        operation_id: str, receipt: dict[str, Any], *,
        operation: dict[str, str] | None = None,
        on_dispatch: Callable[[str | None], None] | None = None,
        on_state: Callable[[str, dict[str, Any]], Any] | None = None,
        requires_approval: bool = False,
    ) -> str:
        approval = None
        if requires_approval:
            if self.approvals is None or on_dispatch is None:
                raise RuntimeError("无法核对命令审批记录")
            approval = await self.approvals.request(
                run.id, task.id, call.name, call.arguments, operation_id=operation_id,
                target=tool_registry.command_target(ctx, call.arguments),
            )
        self._check_stopping(run)

        def dispatch() -> None:
            if approval is not None:
                ApprovalManager.verify_binding(approval, call.name, call.arguments, tool_registry.command_target(ctx, call.arguments))
            on_dispatch(approval["id"] if approval is not None else None)

        try:
            if requires_approval and approval is None:
                raise ApprovalDecisionError(409, "用户未批准该命令")
            if on_dispatch is not None:
                if operation is not None or call.name == "run_command":
                    return await tool_registry.call(
                        call.name, call.arguments, ctx, receipt=receipt, operation=operation,
                        on_dispatch=dispatch, on_state=on_state,
                    )
                dispatch()
            return await tool_registry.call(call.name, call.arguments, ctx, receipt=receipt)
        except ApprovalDecisionError as exc:
            await self.bus.publish(
                run.id, "tool.rejected",
                {"tool": call.name, "args": call.arguments, "operation_id": operation_id, "reason": str(exc)}, task.id,
            )
            return json.dumps({"error": f"{exc}，已跳过执行。请调整方案或向用户说明。"}, ensure_ascii=False)

    @staticmethod
    def _looks_like_plan(text: str) -> bool:
        if not text or len(text) > 300:
            return False
        markers = (
            "我会先",
            "我将先",
            "我会",
            "我将",
            "先确认",
            "先核实",
            "接下来我会",
            "I will",
            "I'll",
            "Let me",
        )
        return any(marker in text for marker in markers)

    # ------------------------------------------------------------------
    # Budget / usage / summary
    # ------------------------------------------------------------------

    @staticmethod
    def _check_deadline(run: RunState) -> None:
        if time.time() >= run.deadline_at:
            raise BudgetExceeded("超过运行截止时间")

    def _check_budget(self, run: RunState, *, check_deadline: bool = True) -> None:
        budget = run.budget
        if run.steps >= budget.max_steps:
            raise BudgetExceeded(f"超过步数预算（{budget.max_steps}，已用 {run.steps}）")
        if run.tokens >= budget.max_tokens:
            raise BudgetExceeded(
                f"超过 Token 预算（{budget.max_tokens:,}，已用 {run.tokens:,}）"
            )
        if run.cost_usd >= budget.max_usd:
            raise BudgetExceeded(f"超过金额预算（${budget.max_usd:.2f}）")
        if check_deadline:
            self._check_deadline(run)

    def _model_cost(self, prompt_tokens: int, completion_tokens: int, *, is_mock: bool) -> float:
        if is_mock:
            return 0.0
        return (
            prompt_tokens * self.settings.price_in_per_m
            + completion_tokens * self.settings.price_out_per_m
        ) / 1_000_000

    async def _budgeted_chat(
        self,
        run: RunState | str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        *,
        task: TaskState | None = None,
        provider_id: str | None = None,
        **kwargs: Any,
    ) -> LLMResponse:
        run_id = run if isinstance(run, str) else run.id

        def current_run() -> RunState:
            if isinstance(run, RunState):
                return run
            current = self._runs.get(run_id) or self.store.load_run_state(run_id)
            if current is None:
                raise ValueError("运行不存在")
            return current

        provider = self.llm.resolve(provider_id)
        is_mock = provider is None
        api_style = (provider or {}).get("api_style", "")
        prompt, desired_completion = estimate_request_tokens(messages, tools, api_style)
        prompt_cost = self._model_cost(prompt, 0, is_mock=is_mock)
        output_rate = self._model_cost(0, 1, is_mock=is_mock)
        settled = asyncio.get_running_loop().create_future()
        while True:
            current = current_run()
            active = current.status in ("planning", "running", "cancelling")
            if isinstance(run, RunState):
                self._check_stopping(current)
            elif active and (current.cancelled or current.shutting_down or current.status == "cancelling"):
                raise BudgetExceeded("运行正在停止，请稍后再发送")
            self._check_budget(current, check_deadline=active)
            budget = current.budget
            completion = min(desired_completion, budget.max_tokens - current.tokens - prompt)
            if completion < 1:
                raise BudgetExceeded(f"剩余 Token 预算不足以发起请求（估算输入 {prompt:,}）")
            cost_left = budget.max_usd - current.cost_usd - prompt_cost
            if cost_left < output_rate:
                raise BudgetExceeded(f"剩余金额预算不足以发起请求（估算输入 ${prompt_cost:.6f}）")
            if output_rate and cost_left < completion * output_rate:
                completion = math.floor(cost_left / output_rate)
            tokens = prompt + completion
            cost = self._model_cost(prompt, completion, is_mock=is_mock)
            reservations = self._model_reservations.get(run_id, {})
            reserved_tokens = sum(item[0] for item in reservations.values())
            reserved_cost = sum(item[1] for item in reservations.values())
            cost_available = budget.max_usd - current.cost_usd - reserved_cost
            if (
                current.steps + len(reservations) < budget.max_steps
                and current.tokens + tokens + reserved_tokens <= budget.max_tokens
                and (cost <= cost_available or math.isclose(cost, cost_available, rel_tol=1e-12))
            ):
                self._model_reservations.setdefault(run_id, {})[settled] = (tokens, cost)
                break
            if not reservations:
                raise BudgetExceeded("剩余金额预算不足以发起请求")
            done, _ = await asyncio.wait(
                reservations.keys(), return_when=asyncio.FIRST_COMPLETED,
                timeout=max(0, current.deadline_at - now()) if active else None,
            )
            if not done:
                raise BudgetExceeded("超过运行截止时间")

        try:
            if task is not None:
                kwargs.update(task=task, run=current)
            if api_style == "anthropic":
                kwargs["output_limit"] = completion
            response = await self.llm.chat(messages, tools, provider_id=provider_id, **kwargs)
            self._account(current_run(), task, response, is_mock=is_mock)
            return response
        finally:
            reservations = self._model_reservations[run_id]
            reservations.pop(settled)
            if not reservations:
                self._model_reservations.pop(run_id)
            settled.set_result(None)

    def _account(
        self, run: RunState, task: TaskState | None, response: LLMResponse, *, is_mock: bool,
    ) -> None:
        prompt_tokens, completion_tokens = response.prompt_tokens, response.completion_tokens
        total = prompt_tokens + completion_tokens
        run.steps += 1
        run.prompt_tokens += prompt_tokens
        run.completion_tokens += completion_tokens
        run.tokens += total
        if task is not None:
            task.steps += 1
            task.tokens += total
        run.cost_usd += self._model_cost(prompt_tokens, completion_tokens, is_mock=is_mock)
        self.store.record_model_usage(run, task)

    @staticmethod
    def _usage(run: RunState) -> dict[str, Any]:
        return {
            "steps": run.steps,
            "tokens": run.tokens,
            "cost_usd": round(run.cost_usd, 6),
            "tasks": len(run.tasks),
        }

    @staticmethod
    def _upstream_summary(run: RunState, task: TaskState) -> str:
        """Pass summaries, not full transcripts. This is the token-budget firewall."""
        parts = []
        for dep_id in task.depends_on:
            dep = next((t for t in run.tasks if t.id == dep_id), None)
            if dep is None:
                continue
            if dep.status == "done":
                section = [f"### {dep.title}", dep.result[:1200] or "（无文字结果）"]
                location = dep.location or run.cluster.get("location") or run.cluster.get("round_location")
                if location and location.get("workspace"):
                    section.append(
                        "执行位置："
                        + str(location.get("device_name") or location.get("device_id") or "服务器本机")
                        + " · "
                        + str(location["workspace"])
                    )
                if dep.artifacts:
                    references = []
                    for artifact in dep.artifacts[:12]:
                        if not isinstance(artifact, dict):
                            continue
                        label = (
                            artifact.get("artifact")
                            or artifact.get("name")
                            or artifact.get("path")
                            or "未命名产物"
                        )
                        detail = artifact.get("sha256") or artifact.get("workspace")
                        references.append(
                            f"- {label}" + (f"（{detail}）" if detail else "")
                        )
                    if references:
                        section.append("产物引用：\n" + "\n".join(references))
                if dep.inputs:
                    section.append("输入： " + "、".join(dep.inputs))
                if dep.outputs:
                    section.append("交付物： " + "、".join(dep.outputs))
                if dep.completion_criteria:
                    section.append(
                        "完成条件： " + "；".join(dep.completion_criteria)
                    )
                section.append(
                    "验收状态： "
                    + dep.validation_status
                    + (
                        " "
                        + json.dumps(dep.validation_details, ensure_ascii=False)
                        if dep.validation_details
                        else ""
                    )
                )
                parts.append("\n".join(section))
            elif dep.status in ("failed", "skipped"):
                parts.append(
                    f"### {dep.title}\n上游状态：{dep.status}。"
                    f"失败类别：{dep.failure_category or 'unknown'}。"
                    f"原因：{dep.error or '未提供'}"
                )
        return "\n\n".join(parts)

    @staticmethod
    def _checkpoint_prefix(
        messages: Any, next_step: Any,
    ) -> tuple[int, list[tuple[str, dict[str, Any], str]], bool] | None:
        """Replay only committed turns; older writers could append an uncommitted tail."""
        if not isinstance(messages, list) or type(next_step) is not int or next_step < 1:
            return None
        pending: dict[str, tuple[str, dict[str, Any]]] = {}
        observations = []
        nudged = False
        turns = 0
        awaiting_nudge = False
        for index, message in enumerate(messages):
            if not isinstance(message, dict):
                return None
            role = message.get("role")
            if pending:
                call_id = message.get("tool_call_id")
                if role != "tool" or not isinstance(call_id, str) or call_id not in pending:
                    return None
                result = message.get("content")
                if not isinstance(result, str):
                    return None
                name, args = pending.pop(call_id)
                observations.append((name, args, result))
                if pending:
                    continue
            elif awaiting_nudge:
                if role != "user":
                    return None
                nudged = True
                awaiting_nudge = False
            elif role == "assistant":
                turns += 1
                calls = message.get("tool_calls", [])
                if not isinstance(calls, list) or (not calls and turns != 1):
                    return None
                for call in calls:
                    try:
                        call_id = call["id"]
                        name = call["function"]["name"]
                        args = json.loads(call["function"]["arguments"])
                    except (KeyError, ValueError, TypeError):
                        return None
                    if not isinstance(call_id, str) or not call_id or call_id in pending:
                        return None
                    if not isinstance(name, str) or not name or not isinstance(args, dict):
                        return None
                    pending[call_id] = name, args
                awaiting_nudge = not calls
                continue
            elif role in ("system", "user"):
                continue
            else:
                return None
            if turns == next_step:
                return index + 1, observations, nudged
        return None

    def _save_checkpoint(
        self,
        task: TaskState,
        messages: list[dict[str, Any]],
        observations: list[tuple[str, dict[str, Any], str]],
        nudged: bool,
        next_step: int,
    ) -> None:
        boundary = self._checkpoint_prefix(messages, next_step)
        if boundary is None or boundary[0] != len(messages):
            return
        task.checkpoint = deepcopy({
            "messages": messages,
            "observations": [
                [name, args, result] for name, args, result in observations
            ],
            "nudged": nudged,
            "next_step": next_step,
        })
        self.store.update_task(task)

    def _clear_checkpoint(self, task: TaskState) -> None:
        if task.checkpoint is None:
            return
        task.checkpoint = None
        self.store.update_task(task)

    def _context_messages(
        self, messages: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], int]:
        """Return a compact prompt view without touching the raw transcript.

        Older tool/assistant turns are replaced by a short textual digest. The
        originals remain in the step checkpoint, so replay and audit still see
        the full L0 record.
        """
        tokens = estimate_tokens(messages)
        if (
            tokens <= self.settings.context_compact_tokens
            or len(messages) <= 12
        ):
            return messages, tokens

        keep = 10
        start = max(2, len(messages) - keep)
        # Never start the retained tail with an orphan tool result.
        while start > 2 and messages[start].get("role") == "tool":
            start -= 1
        head = messages[:2]
        middle = messages[2:start]
        tail = messages[start:]
        if not middle:
            return messages, tokens

        lines: list[str] = []
        for item in middle:
            role = item.get("role", "unknown")
            content = str(item.get("content") or "").replace("\n", " ")
            if role == "tool":
                lines.append(f"- 工具结果：{content[:300]}")
            elif role == "assistant":
                names = [
                    str((call.get("function") or {}).get("name") or "")
                    for call in item.get("tool_calls") or []
                ]
                suffix = f" [调用 {', '.join(n for n in names if n)}]" if names else ""
                lines.append(f"- 助手：{content[:300]}{suffix}")
            elif role == "user":
                lines.append(f"- 用户：{content[:300]}")
        digest = "【较早步骤的上下文压缩（完整原文仍在运行记录中）】\n" + "\n".join(
            lines
        )
        if len(digest) > 6000:
            digest = digest[:6000] + "\n…（更早内容已省略）"
        compacted = [
            head[0],
            head[1],
            {"role": "user", "content": digest},
            *tail,
        ]
        return compacted, estimate_tokens(compacted)

    async def _finalize(self, run: RunState) -> str:
        max_round = max((task.round for task in run.tasks), default=1)
        finished = [
            t
            for t in run.tasks
            if t.round == max_round and t.status == "done" and t.result
        ]
        if self.llm.is_mock or not finished:
            body = "\n\n".join(f"## {t.title}\n{t.result}" for t in finished)
            return f"# 集群执行完成\n\n目标：{run.goal}\n\n{body}\n\n---\n{self._usage_line(run)}"

        material = "\n\n".join(f"## {t.title}\n{t.result[:2000]}" for t in finished)
        prompt = (
            "你是集群的汇总 Agent。基于各任务结果，给用户一份最终交付。\n"
            "要求：直接给结论，结构清晰，不重复过程，不引入未出现的事实。\n\n"
            f"目标：{run.goal}\n\n{material}"
        )
        pump = _DeltaPump(
            self.bus, run.id, None, "汇总 Agent", 0, "result"
        )
        try:
            resp = await self._budgeted_chat(
                run,
                [{"role": "user", "content": prompt}],
                provider_id=run.cluster.get("planner_id") or None,
                on_delta=pump,
            )
            await pump.flush()
            return resp.content.strip() or material
        except (LLMError, BudgetExceeded):
            return material

    @staticmethod
    def _usage_line(run: RunState) -> str:
        return (
            f"用量：{run.steps} 步 · {run.tokens:,} tokens · "
            f"${run.cost_usd:.4f}" + ("（mock 模式不计费）" if run.cost_usd == 0 else "")
        )
