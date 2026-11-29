from __future__ import annotations

import ast
import asyncio
import hashlib
import html as html_lib
import ipaddress
import json
import locale
import operator
import os
import re
import socket
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qs, urlparse

import httpcore
import httpx

from .config import Settings
from .devices import REMOTE_TOOL_OPS
from .store import Store


KNOWLEDGE = [
    {
        "title": "多 Agent 编排的基本结构",
        "text": "控制面负责鉴权与 Run 管理，编排器负责规划 DAG 与调度，Worker 执行 Agent Loop。"
        "三者通过事件总线解耦，状态变更必须事件化，才能回放和审计。",
    },
    {
        "title": "上下文传递策略",
        "text": "上游任务只向 downstream 传递摘要与产物引用，不要拼接完整对话。"
        "长上下文应放进检索库，由下游按需查询，否则 token 成本会指数增长。",
    },
    {
        "title": "成本与预算",
        "text": "Run 级设置 max_steps、max_tokens、max_usd 与 deadline，"
        "每次模型响应后累加，超限立即熔断并取消剩余任务。",
    },
    {
        "title": "可靠性",
        "text": "消息队列采用至少一次投递，消费端用 task_id + attempt 做幂等键。"
        "重试需要指数退避，并区分可重试与不可重试错误。",
    },
    {
        "title": "插件与工具协议",
        "text": "工具通过 MCP 协议接入，平台作为 MCP Client 并统一走工具网关。"
        "网关负责 JSON Schema 校验、超时、权限白名单、沙箱与审计。",
    },
    {
        "title": "AI 集群产品路线",
        "text": "先做单机 MVP 验证场景，再做可运营版本（Postgres + Redis + 多租户），"
        "最后平台化（K8s、弹性伸缩、可视化编排、评测体系）。",
    },
]


@dataclass
class Tool:
    name: str
    description: str
    parameters: dict[str, Any]
    handler: Callable[[dict[str, Any], dict[str, Any]], Awaitable[str]]


_ALLOWED_BINOPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_ALLOWED_UNARY = {ast.UAdd: operator.pos, ast.USub: operator.neg}


def _safe_eval(node: ast.AST) -> float | int:
    if isinstance(node, ast.Expression):
        return _safe_eval(node.body)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return node.value
    if isinstance(node, ast.BinOp) and type(node.op) in _ALLOWED_BINOPS:
        left = _safe_eval(node.left)
        right = _safe_eval(node.right)
        if isinstance(node.op, ast.Pow) and abs(right) > 100:
            raise ValueError("指数过大")
        return _ALLOWED_BINOPS[type(node.op)](left, right)
    if isinstance(node, ast.UnaryOp) and type(node.op) in _ALLOWED_UNARY:
        return _ALLOWED_UNARY[type(node.op)](_safe_eval(node.operand))
    raise ValueError("只支持数字与 + - * / // % ** 运算")


async def _calc(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    expr = str(args.get("expression", "")).strip()
    if not expr or len(expr) > 200:
        raise ValueError("expression 不能为空且不超过 200 字符")
    tree = ast.parse(expr, mode="eval")
    value = _safe_eval(tree)
    return json.dumps({"expression": expr, "value": value}, ensure_ascii=False)


async def _now(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    return json.dumps(
        {
            "utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "local": datetime.now().isoformat(timespec="seconds"),
        },
        ensure_ascii=False,
    )


async def _search_knowledge(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    query = str(args.get("query", "")).strip()
    if not query:
        raise ValueError("query 不能为空")
    terms = [t for t in re.split(r"[\s,，。;；:：]+", query.lower()) if len(t) > 1]
    hits: list[tuple[int, str, str]] = []
    for entry in KNOWLEDGE:
        haystack = (entry["title"] + entry["text"]).lower()
        score = sum(haystack.count(t) for t in terms)
        if score:
            hits.append((score, entry["title"], entry["text"]))
    # Also surface results already produced by upstream tasks in this run.
    run = ctx["store"].get_run(ctx["run_id"])
    if run:
        for task in run["tasks"]:
            if task["status"] == "done" and task["result"]:
                haystack = task["result"].lower()
                score = sum(haystack.count(t) for t in terms)
                if score:
                    hits.append((score, f"上游结果：{task['title']}", task["result"][:600]))
    hits.sort(key=lambda x: -x[0])
    if not hits:
        return "未找到直接资料。请基于任务上下文做保守推断，并标注不确定性。"
    return "\n\n".join(f"[{title}]\n{text}" for _, title, text in hits[:4])


async def _search_tavily(query: str, max_results: int, settings: Settings) -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=25) as client:
        resp = await client.post(
            "https://api.tavily.com/search",
            json={
                "api_key": settings.tavily_api_key,
                "query": query,
                "max_results": max_results,
                "search_depth": "basic",
                "include_answer": False,
            },
        )
    if resp.status_code >= 400:
        raise ValueError(f"Tavily 返回 {resp.status_code}: {resp.text[:200]}")
    data = resp.json()
    return [
        {
            "title": str(item.get("title", "")),
            "url": str(item.get("url", "")),
            "snippet": str(item.get("content", "")),
        }
        for item in data.get("results", [])[:max_results]
    ]


async def _search_brave(query: str, max_results: int, settings: Settings) -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=25) as client:
        resp = await client.get(
            "https://api.search.brave.com/res/v1/web/search",
            headers={
                "X-Subscription-Token": settings.brave_api_key,
                "Accept": "application/json",
            },
            params={"q": query, "count": max_results},
        )
    if resp.status_code >= 400:
        raise ValueError(f"Brave 返回 {resp.status_code}: {resp.text[:200]}")
    data = resp.json()
    return [
        {
            "title": str(item.get("title", "")),
            "url": str(item.get("url", "")),
            "snippet": str(item.get("description", "")),
        }
        for item in (data.get("web") or {}).get("results", [])[:max_results]
    ]


async def _search_searxng(query: str, max_results: int, settings: Settings) -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=25) as client:
        resp = await client.get(
            f"{settings.searxng_url}/search",
            params={"q": query, "format": "json", "language": "zh-CN"},
        )
    if resp.status_code >= 400:
        raise ValueError(f"SearXNG 返回 {resp.status_code}: {resp.text[:200]}")
    data = resp.json()
    return [
        {
            "title": str(item.get("title", "")),
            "url": str(item.get("url", "")),
            "snippet": str(item.get("content", "")),
        }
        for item in data.get("results", [])[:max_results]
    ]


async def _search_duckduckgo(query: str, max_results: int) -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=25, follow_redirects=True) as client:
        resp = await client.get(
            "https://html.duckduckgo.com/html/",
            params={"q": query},
            headers={"User-Agent": "Mozilla/5.0 (compatible; ai-cluster/0.1)"},
        )
    if resp.status_code >= 400:
        raise ValueError(f"DuckDuckGo 返回 {resp.status_code}")
    text = resp.text
    links = re.findall(
        r'<a[^>]+class="result__a"[^>]+href="([^"]+)"[^>]*>(.*?)</a>',
        text,
        flags=re.S | re.I,
    )
    snippets = re.findall(
        r'class="result__snippet"[^>]*>(.*?)</(?:a|div)>', text, flags=re.S | re.I
    )
    results = []
    for index, (url, title) in enumerate(links[:max_results]):
        parsed = urlparse(url)
        if "duckduckgo.com" in (parsed.hostname or "") and parsed.path.startswith("/l/"):
            url = parse_qs(parsed.query).get("uddg", [url])[0]
        clean_title = html_lib.unescape(re.sub(r"<[^>]+>", "", title)).strip()
        snippet = ""
        if index < len(snippets):
            snippet = html_lib.unescape(re.sub(r"<[^>]+>", "", snippets[index])).strip()
        results.append({"title": clean_title, "url": url, "snippet": snippet})
    return results


async def _search_bing(query: str, max_results: int) -> list[dict[str, str]]:
    async with httpx.AsyncClient(timeout=25, follow_redirects=True) as client:
        resp = await client.get(
            "https://www.bing.com/search",
            params={"q": query, "count": max_results},
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            },
        )
    if resp.status_code >= 400:
        raise ValueError(f"Bing 返回 {resp.status_code}")
    text = resp.text
    blocks = re.findall(
        r'<li[^>]+class="b_algo"[^>]*>(.*?)</li>', text, flags=re.S | re.I
    )
    if not blocks:
        blocks = re.findall(
            r'<li class="b_algo">(.*?)</li>', text, flags=re.S | re.I
        )
    results: list[dict[str, str]] = []
    seen: set[str] = set()
    for block in blocks:
        match = re.search(
            r'<h2[^>]*>\s*<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>',
            block,
            flags=re.S | re.I,
        )
        if not match:
            continue
        url = html_lib.unescape(match.group(1)).strip()
        title = html_lib.unescape(re.sub(r"<[^>]+>", "", match.group(2))).strip()
        snippet_match = re.search(r"<p[^>]*>(.*?)</p>", block, flags=re.S | re.I)
        snippet = (
            html_lib.unescape(re.sub(r"<[^>]+>", "", snippet_match.group(1))).strip()
            if snippet_match
            else ""
        )
        if not url or url in seen:
            continue
        seen.add(url)
        results.append({"title": title, "url": url, "snippet": snippet})
        if len(results) >= max_results:
            break
    return results


async def _web_search(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    query = str(args.get("query", "")).strip()
    if not query:
        raise ValueError("query 不能为空")
    try:
        max_results = int(args.get("max_results", 5))
    except (TypeError, ValueError):
        max_results = 5
    max_results = max(1, min(10, max_results))
    settings: Settings = ctx["settings"]

    providers: list[tuple[str, Any]] = []
    if settings.tavily_api_key:
        providers.append(
            ("tavily", lambda q, n: _search_tavily(q, n, settings))
        )
    if settings.brave_api_key:
        providers.append(
            ("brave", lambda q, n: _search_brave(q, n, settings))
        )
    if settings.searxng_url:
        providers.append(
            ("searxng", lambda q, n: _search_searxng(q, n, settings))
        )
    # Bing is usually reachable without an API key and works as a fallback
    # in networks where DuckDuckGo / public SearXNG instances are blocked.
    providers.append(("bing", _search_bing))
    providers.append(("duckduckgo", _search_duckduckgo))

    errors: list[str] = []
    for name, search in providers:
        try:
            results = await search(query, max_results)
        except Exception as exc:  # noqa: BLE001 - try the next provider
            errors.append(f"{name}: {type(exc).__name__}: {exc}")
            continue
        if not results:
            errors.append(f"{name}: 无结果")
            continue
        return json.dumps(
            {"provider": name, "query": query, "results": results[:max_results]},
            ensure_ascii=False,
        )

    raise ValueError(
        "公网检索不可用（已尝试 "
        + "、".join(name for name, _ in providers)
        + "）："
        + "；".join(errors)[:500]
    )


MAX_FETCH_BYTES = 1_048_576
_FETCH_TIMEOUT = 15.0
_BLOCKED_V6_NETWORKS = tuple(
    ipaddress.ip_network(network) for network in ("2002::/16", "2001::/32", "64:ff9b::/96")
)


def _is_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if ip.version == 6:
        # Encapsulated IPv4 and NAT64 forms can hide a private destination.
        if ip.ipv4_mapped or ip.sixtofour or ip.teredo:
            return False
        if any(ip in network for network in _BLOCKED_V6_NETWORKS):
            return False
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_reserved
        and not ip.is_multicast
        and not ip.is_unspecified
    )


def _parse_fetch_url(raw: str) -> httpx.URL:
    text = str(raw or "").strip()
    try:
        url = httpx.URL(text)
        port = url.port if url.port is not None else (443 if url.scheme == "https" else 80)
    except Exception as exc:  # noqa: BLE001 - any parse failure means reject
        raise ValueError("只允许 http/https URL") from exc
    if url.scheme not in ("http", "https") or not url.host:
        raise ValueError("只允许 http/https URL")
    if url.userinfo:
        raise ValueError("URL 不能包含用户名或密码")
    if "%" in url.host:
        raise ValueError("URL 不能包含 IPv6 scope id")
    host = url.host.lower().rstrip(".")
    if host in ("localhost", "metadata.google.internal") or host.endswith(".localhost"):
        raise ValueError("禁止访问内网地址")
    if not 1 <= port <= 65535:
        raise ValueError("URL 端口无效")
    if url.host != host:
        # Keep Host/SNI consistent when the input used case or a trailing dot.
        url = url.copy_with(host=host)
    return url


async def _resolve_public_addresses(host: str, port: int) -> list[str]:
    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM), timeout=5.0
        )
    except (OSError, asyncio.TimeoutError) as exc:
        raise ValueError(f"无法解析主机：{host}") from exc
    addresses: list[str] = []
    for info in infos:
        try:
            ip = ipaddress.ip_address(str(info[4][0]).split("%", 1)[0])
        except ValueError as exc:
            raise ValueError(f"无法解析主机：{host}") from exc
        if not _is_public_ip(ip):
            raise ValueError("禁止访问内网地址")
        if str(ip) not in addresses:
            addresses.append(str(ip))
    if not addresses:
        raise ValueError(f"无法解析主机：{host}")
    return addresses


class _PublicNetworkBackend(httpcore.AsyncNetworkBackend):
    """Resolve once per connection and dial only the validated numeric IP."""

    def __init__(self) -> None:
        self._delegate = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        last_error: Exception | None = None
        for address in await _resolve_public_addresses(host, port):
            try:
                return await self._delegate.connect_tcp(
                    address, port, timeout, local_address, socket_options
                )
            except Exception as exc:  # noqa: BLE001 - try the next validated address
                last_error = exc
        raise httpcore.ConnectError(f"无法连接 {host}") from last_error

    async def connect_unix_socket(
        self, path: str, timeout: float | None = None, socket_options: Any = None
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("不允许使用 unix socket 抓取网页")

    async def sleep(self, seconds: float) -> None:
        await self._delegate.sleep(seconds)


def _header_value(headers: list[tuple[bytes, bytes]], name: bytes) -> bytes | None:
    for key, value in headers:
        if key.lower() == name:
            return value
    return None


async def _read_limited_body(
    response: httpcore.Response, limit: int = MAX_FETCH_BYTES
) -> bytes:
    encoding = (_header_value(response.headers, b"content-encoding") or b"").decode(
        "latin-1"
    ).strip().lower()
    if encoding and encoding != "identity":
        raise ValueError("不支持压缩响应")
    declared = _header_value(response.headers, b"content-length")
    if declared:
        try:
            length = int(declared)
        except ValueError:
            length = None
        if length is not None and length > limit:
            raise ValueError(f"响应超过 {limit} 字节上限")
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.aiter_stream():
        total += len(chunk)
        if total > limit:
            raise ValueError(f"响应超过 {limit} 字节上限")
        chunks.append(chunk)
    return b"".join(chunks)


def _decode_body(body: bytes, content_type: str) -> str:
    match = re.search(r"charset\s*=\s*['\"]?([\w-]+)", content_type or "", re.I)
    charset = match.group(1) if match else "utf-8"
    try:
        return body.decode(charset, errors="replace")
    except LookupError:
        return body.decode("utf-8", errors="replace")


async def _fetch_url(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    url = _parse_fetch_url(str(args.get("url", "")))
    headers = [
        (b"Host", url.netloc),
        (b"User-Agent", b"ai-cluster-mvp/0.1"),
        (b"Accept", b"text/html,text/plain;q=0.9,*/*;q=0.5"),
        (b"Accept-Encoding", b"identity"),
    ]
    try:
        async with asyncio.timeout(_FETCH_TIMEOUT):
            # Direct connections only: an environment proxy would dial the
            # target itself and bypass the address checks above.
            async with httpcore.AsyncConnectionPool(
                network_backend=_PublicNetworkBackend(),
                max_connections=1,
                retries=0,
            ) as pool:
                async with pool.stream(
                    "GET",
                    str(url),
                    headers=headers,
                    extensions={
                        "timeout": {
                            "connect": 5.0,
                            "read": _FETCH_TIMEOUT,
                            "write": 5.0,
                            "pool": 5.0,
                        }
                    },
                ) as response:
                    status = response.status
                    content_type = (
                        _header_value(response.headers, b"content-type") or b""
                    ).decode("latin-1")
                    body = await _read_limited_body(response)
    except TimeoutError as exc:
        raise ValueError("抓取超时") from exc
    text = _decode_body(body, content_type)
    text = re.sub(r"<script[\s\S]*?</script>|<style[\s\S]*?</style>", " ", text, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return f"HTTP {status}\n{text[:2000]}"


async def _save_artifact(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    name = re.sub(r"[^a-zA-Z0-9._\u4e00-\u9fa5-]", "_", str(args.get("name", "artifact.md")))[:80]
    content = str(args.get("content", ""))
    if not content:
        raise ValueError("content 不能为空")
    settings: Settings = ctx["settings"]
    target = Path(settings.artifact_dir) / ctx["run_id"]
    target.mkdir(parents=True, exist_ok=True)
    path = target / (name or "artifact.md")
    content_bytes = content.encode("utf-8")
    path.write_bytes(content_bytes)
    return json.dumps(
        {"saved": str(path.relative_to(settings.data_dir)), "bytes": len(content_bytes),
         "artifact": path.name, "sha256": hashlib.sha256(content_bytes).hexdigest()},
        ensure_ascii=False,
    )


# ----------------------------------------------------------------------
# Local workspace tools
# ----------------------------------------------------------------------

MAX_FILE_BYTES = 200_000
MAX_WRITE_BYTES = 1_000_000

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

_DENY_COMMANDS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\brm\s+(-[a-z]+\s+)*-[a-z]*r[a-z]*f[a-z]*\s+/(?:\s|$)", re.I), "递归删除根目录"),
    (re.compile(r"\brm\s+(-[a-z]+\s+)*-[a-z]*f[a-z]*r[a-z]*\s+/(?:\s|$)", re.I), "递归删除根目录"),
    (re.compile(r"\bmkfs(?:\.\w+)?\b", re.I), "格式化磁盘"),
    (re.compile(r"\bformat\s+[a-z]:", re.I), "格式化磁盘"),
    (re.compile(r"\bshutdown\b", re.I), "关机/重启"),
    (re.compile(r"\breboot\b", re.I), "关机/重启"),
    (re.compile(r"\bpoweroff\b", re.I), "关机/重启"),
    (re.compile(r"\bdiskpart\b", re.I), "磁盘分区"),
    (re.compile(r"\breg\s+delete\b", re.I), "删除注册表"),
    (re.compile(r"remove-item\s+.*-recurse\s+.*[a-z]:\\(?:\s|$)", re.I), "递归删除盘符根目录"),
    (re.compile(r"\bdel\s+/[sq]\s+[a-z]:\\", re.I), "递归删除盘符根目录"),
    (re.compile(r":\(\)\s*\{\s*:\|:&\s*\}\s*;\s*:", re.I), "fork bomb"),
]


def _workspace_path(settings: Settings, raw: Any, *, must_exist: bool = False) -> Path:
    base = settings.workspace_dir
    text = str(raw or ".").strip() or "."
    candidate = Path(text).expanduser()
    if not candidate.is_absolute():
        candidate = base / candidate
    resolved = candidate.resolve()
    try:
        common = os.path.commonpath([str(base), str(resolved)])
    except ValueError:
        common = ""
    if os.path.normcase(common) != os.path.normcase(str(base)):
        raise ValueError("路径超出工作区")
    if must_exist and not resolved.exists():
        raise ValueError(f"路径不存在: {text}")
    return resolved


def _relative_to_workspace(settings: Settings, path: Path) -> str:
    try:
        return path.relative_to(settings.workspace_dir).as_posix() or "."
    except ValueError:
        return str(path)


def _check_command(command: str) -> None:
    if len(command) > 4000:
        raise ValueError("命令过长（上限 4000 字符）")
    for pattern, reason in _DENY_COMMANDS:
        if pattern.search(command):
            raise ValueError(f"命令被安全策略拒绝：{reason}")


async def _list_files(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    settings: Settings = ctx["settings"]
    root = _workspace_path(settings, args.get("path", "."), must_exist=True)
    if not root.is_dir():
        raise ValueError("不是目录")
    try:
        depth = int(args.get("depth", 2))
    except (TypeError, ValueError):
        depth = 2
    depth = max(1, min(depth, 4))
    entries: list[dict[str, Any]] = []
    truncated = False
    for path in sorted(root.rglob("*")):
        try:
            rel_root = path.relative_to(root)
            if not path.resolve().is_relative_to(root):
                continue
        except (OSError, RuntimeError, ValueError):
            continue
        if len(rel_root.parts) > depth:
            continue
        if path.is_dir():
            entries.append({"path": _relative_to_workspace(settings, path) + "/", "type": "dir"})
        elif path.is_file():
            entries.append(
                {
                    "path": _relative_to_workspace(settings, path),
                    "type": "file",
                    "size": path.stat().st_size,
                }
            )
        else:
            continue
        if len(entries) >= 400:
            truncated = True
            break
    return json.dumps(
        {
            "path": _relative_to_workspace(settings, root),
            "workspace": str(settings.workspace_dir),
            "entries": entries,
            "truncated": truncated,
        },
        ensure_ascii=False,
    )


async def _read_file(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    settings: Settings = ctx["settings"]
    path = _workspace_path(settings, args.get("path", ""), must_exist=True)
    if not path.is_file():
        raise ValueError("不是文件")
    try:
        max_bytes = int(args.get("max_bytes", 20_000))
    except (TypeError, ValueError):
        max_bytes = 20_000
    max_bytes = max(1000, min(max_bytes, MAX_FILE_BYTES))
    data = path.read_bytes()
    truncated = len(data) > max_bytes
    text = data[:max_bytes].decode("utf-8", errors="replace")
    return json.dumps(
        {
            "path": _relative_to_workspace(settings, path),
            "bytes": len(data),
            "truncated": truncated,
            "content": text,
        },
        ensure_ascii=False,
    )


async def _write_file(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    settings: Settings = ctx["settings"]
    content = args.get("content")
    if content is None:
        raise ValueError("content 不能为空")
    content = str(content)
    encoded = content.encode("utf-8")
    if len(encoded) > MAX_WRITE_BYTES:
        raise ValueError(f"内容过大（上限 {MAX_WRITE_BYTES} 字节）")
    path = _workspace_path(settings, args.get("path", ""))
    if path == settings.workspace_dir:
        raise ValueError("path 必须是文件")
    path.parent.mkdir(parents=True, exist_ok=True)
    append = bool(args.get("append", False))
    with path.open("a" if append else "w", encoding="utf-8", newline="") as handle:
        handle.write(content)
    return json.dumps(
        {
            "path": _relative_to_workspace(settings, path),
            "bytes": len(encoded),
            "mode": "append" if append else "write",
            "sha256": hashlib.sha256(encoded).hexdigest(),
            **({"hash_scope": "appended_bytes"} if append else {}),
        },
        ensure_ascii=False,
    )


async def _edit_file(args: dict[str, Any], ctx: dict[str, Any]) -> str:
    settings: Settings = ctx["settings"]
    old = str(args.get("old_string", ""))
    new = str(args.get("new_string", ""))
    if not old:
        raise ValueError("old_string 不能为空")
    if len(new.encode("utf-8")) > MAX_WRITE_BYTES:
        raise ValueError("new_string 过大")
    path = _workspace_path(settings, args.get("path", ""), must_exist=True)
    if not path.is_file():
        raise ValueError("不是文件")
    raw = path.read_bytes().decode("utf-8")
    newline = "\r\n" if "\r\n" in raw else "\n"
    text = raw.replace("\r\n", "\n").replace("\r", "\n")
    old = old.replace("\r\n", "\n")
    new = new.replace("\r\n", "\n")
    count = text.count(old)
    if count == 0:
        raise ValueError("在文件中找不到 old_string")
    replace_all = bool(args.get("replace_all", False))
    if count > 1 and not replace_all:
        raise ValueError(
            f"old_string 在文件中出现 {count} 次；请提供更多上下文，或设置 replace_all=true"
        )
    updated = text.replace(old, new) if replace_all else text.replace(old, new, 1)
    if newline == "\r\n":
        updated = updated.replace("\n", "\r\n")
    updated_bytes = updated.encode("utf-8")
    path.write_bytes(updated_bytes)
    return json.dumps(
        {
            "path": _relative_to_workspace(settings, path),
            "replacements": count if replace_all else 1,
            "bytes": len(updated_bytes),
            "sha256": hashlib.sha256(updated_bytes).hexdigest(),
        },
        ensure_ascii=False,
    )


def _file_fingerprint(root: Path, relative: str) -> str | None:
    try:
        path = (root / relative).resolve()
        if not path.is_relative_to(root):
            return "unverified"
        if not path.exists():
            return None
        if not path.is_file():
            return "unverified"
        with path.open("rb") as handle:
            data = handle.read(MAX_WRITE_BYTES + 1)
        if len(data) <= MAX_WRITE_BYTES:
            return hashlib.sha256(data).hexdigest()
    except (OSError, RuntimeError, ValueError):
        pass
    return "unverified"


def command_target(ctx: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
    remote = ctx.get("remote")
    if remote is not None:
        return {"device_id": remote.device_id, "workspace": remote.workspace, "cwd": args.get("cwd") or "."}
    settings = ctx["settings"]
    return {
        "device_id": None,
        "workspace": str(settings.workspace_dir),
        "cwd": str(_workspace_path(settings, args.get("cwd", "."))),
    }


async def _run_command(
    args: dict[str, Any], ctx: dict[str, Any], *, on_dispatch: Callable[[], None] | None = None,
) -> str:
    settings: Settings = ctx["settings"]
    if not settings.shell_enabled:
        raise ValueError("命令执行已禁用（ENABLE_SHELL=0）")
    command = str(args.get("command", "")).strip()
    if not command:
        raise ValueError("command 不能为空")
    _check_command(command)
    cwd = _workspace_path(settings, args.get("cwd", "."), must_exist=True)
    if not cwd.is_dir():
        raise ValueError("cwd 不是目录")
    workspace = settings.workspace_dir
    relative_cwd = _relative_to_workspace(settings, cwd)
    paths = args.get("verify_paths", [])
    if not isinstance(paths, list) or len(paths) > 8 or any(not isinstance(path, str) for path in paths):
        raise ValueError("verify_paths 必须是最多 8 个工作区文件路径")
    before = {
        _relative_to_workspace(settings, _workspace_path(settings, path)): _file_fingerprint(workspace, path)
        for path in paths
    }
    try:
        timeout = int(args.get("timeout", settings.shell_timeout))
    except (TypeError, ValueError):
        timeout = settings.shell_timeout
    timeout = max(1, min(timeout, 600))

    if on_dispatch is not None:
        on_dispatch()
    try:
        process = await asyncio.create_subprocess_shell(
            command,
            cwd=str(cwd),
            env=_child_env(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
    except OSError as exc:
        raise ValueError(f"无法启动命令: {exc}") from exc

    try:
        output, _ = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        process.kill()
        try:
            await asyncio.wait_for(process.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass
        raise ValueError(f"命令超时（{timeout} 秒）")
    except asyncio.CancelledError:
        process.kill()
        await process.wait()
        raise

    try:
        text = output.decode("utf-8")
    except UnicodeDecodeError:
        text = output.decode(
            locale.getpreferredencoding(False) or "utf-8", errors="replace"
        )
    limit = max(1000, settings.command_max_output)
    after = {path: _file_fingerprint(workspace, path) for path in before}
    evidence = [
        {"path": path, "before": digest, "after": after[path]}
        for path, digest in before.items()
        if digest != after[path] and "unverified" not in (digest, after[path])
    ]
    return json.dumps(
        {
            "command": command,
            "cwd": relative_cwd,
            "exit_code": process.returncode,
            "output_sha256": hashlib.sha256(output).hexdigest(),
            "file_evidence": evidence,
            "output": text[:limit],
            "truncated": len(text) > limit,
        },
        ensure_ascii=False,
    )



TOOLS: dict[str, Tool] = {
    "calc": Tool(
        name="calc",
        description="安全计算数学表达式，例如 (1200*0.8)+350。",
        parameters={
            "type": "object",
            "properties": {"expression": {"type": "string", "description": "数学表达式"}},
            "required": ["expression"],
        },
        handler=_calc,
    ),
    "now": Tool(
        name="now",
        description="获取当前 UTC 与本地时间。",
        parameters={"type": "object", "properties": {}},
        handler=_now,
    ),
    "search_knowledge": Tool(
        name="search_knowledge",
        description="检索内置知识库与本次运行中已完成任务的结果。",
        parameters={
            "type": "object",
            "properties": {"query": {"type": "string", "description": "检索关键词"}},
            "required": ["query"],
        },
        handler=_search_knowledge,
    ),
    "web_search": Tool(
        name="web_search",
        description="搜索公开网页，返回标题、URL 和摘要。按 Tavily / Brave / SearXNG / Bing / DuckDuckGo 顺序自动回退。",
        parameters={
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "搜索关键词"},
                "max_results": {
                    "type": "integer",
                    "description": "返回条数，1-10，默认 5",
                },
            },
            "required": ["query"],
        },
        handler=_web_search,
    ),
    "fetch_url": Tool(
        name="fetch_url",
        description="抓取公开网页并返回纯文本（禁止内网地址）。",
        parameters={
            "type": "object",
            "properties": {"url": {"type": "string", "description": "http/https URL"}},
            "required": ["url"],
        },
        handler=_fetch_url,
    ),
    "save_artifact": Tool(
        name="save_artifact",
        description="把文本产物保存到本次运行的产物目录。",
        parameters={
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "文件名，如 report.md"},
                "content": {"type": "string", "description": "文件内容"},
            },
            "required": ["name", "content"],
        },
        handler=_save_artifact,
    ),
    "list_files": Tool(
        name="list_files",
        description=(
            "列出本地工作区中的文件和目录。工作区路径由 WORKSPACE_DIR 配置；"
            "所有路径都相对于工作区，禁止越界。"
        ),
        parameters={
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对工作区的目录，默认 ."},
                "depth": {
                    "type": "integer",
                    "description": "递归深度 1-4，默认 2",
                },
            },
        },
        handler=_list_files,
    ),
    "read_file": Tool(
        name="read_file",
        description="读取工作区内的文本文件；大文件会截断。",
        parameters={
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对工作区的文件路径"},
                "max_bytes": {
                    "type": "integer",
                    "description": "最多读取字节数，默认 20000，上限 200000",
                },
            },
            "required": ["path"],
        },
        handler=_read_file,
    ),
    "write_file": Tool(
        name="write_file",
        description="在工作区内创建或覆盖文本文件（自动创建父目录）。",
        parameters={
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对工作区的文件路径"},
                "content": {"type": "string", "description": "完整文件内容"},
                "append": {
                    "type": "boolean",
                    "description": "为 true 时追加而不是覆盖",
                },
            },
            "required": ["path", "content"],
        },
        handler=_write_file,
    ),
    "edit_file": Tool(
        name="edit_file",
        description=(
            "对工作区内的文本文件做精确替换（类似编辑器 patch）。"
            "old_string 必须在文件中唯一，除非 replace_all=true。"
        ),
        parameters={
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "相对工作区的文件路径"},
                "old_string": {"type": "string", "description": "要被替换的原文"},
                "new_string": {"type": "string", "description": "替换后的内容"},
                "replace_all": {
                    "type": "boolean",
                    "description": "是否替换所有匹配，默认 false",
                },
            },
            "required": ["path", "old_string", "new_string"],
        },
        handler=_edit_file,
    ),
    "run_command": Tool(
        name="run_command",
        description=(
            "在工作区内执行本地命令并返回 stdout/stderr 与退出码。"
            "默认 60 秒超时；危险命令（格式化磁盘、关机、递归删除根目录等）会被拒绝。"
        ),
        parameters={
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "要执行的命令"},
                "cwd": {
                    "type": "string",
                    "description": "相对工作区的执行目录，默认 .",
                },
                "timeout": {
                    "type": "integer",
                    "description": "超时秒数，默认 60，上限 600",
                },
                "verify_paths": {
                    "type": "array", "items": {"type": "string"}, "maxItems": 8,
                    "description": "要核对变更的工作区文件，包括预计新建的文件。每个文件最多 1 MB。",
                },
            },
            "required": ["command"],
        },
        handler=_run_command,
    ),
}


def schemas(names: list[str]) -> list[dict[str, Any]]:
    return [
        {
            "type": "function",
            "function": {
                "name": TOOLS[name].name,
                "description": TOOLS[name].description,
                "parameters": TOOLS[name].parameters,
            },
        }
        for name in names
        if name in TOOLS
    ]


def format_result(
    name: str, result: str, ctx: dict[str, Any], receipt: dict[str, Any] | None,
) -> str:
    if receipt is not None:
        _add_receipt(name, result, ctx, receipt)
    return result if len(result) <= 8000 else result[:8000] + "\n...[截断]"


def _add_receipt(
    name: str, result: str, ctx: dict[str, Any], receipt: dict[str, Any]
) -> None:
    if name not in REMOTE_TOOL_OPS and name != "save_artifact":
        return
    try:
        data = json.loads(result)
    except ValueError:
        return
    if not isinstance(data, dict) or "error" in data:
        return
    if name == "save_artifact":
        receipt.update(
            device_id=None,
            device_name="服务器本机",
            workspace=str(ctx["settings"].artifact_dir / ctx["run_id"]),
            path=data["artifact"],
            artifact=data["artifact"],
            sha256=data["sha256"],
        )
        return
    relative_path = data.get("cwd" if name == "run_command" else "path")
    if not isinstance(relative_path, str):
        return
    receipt.update(ctx.get("location") or {}, path=relative_path)
    if data.get("workspace"):
        receipt["workspace"] = data["workspace"]
    for key in ("sha256", "hash_scope", "exit_code", "output_sha256", "file_evidence"):
        if key in data:
            receipt[key] = data[key]
    if name == "run_command":
        receipt["changes_verified"] = bool(data.get("file_evidence"))


async def call(
    name: str, args: dict[str, Any], ctx: dict[str, Any], *,
    receipt: dict[str, Any] | None = None,
    operation: dict[str, str] | None = None,
    on_dispatch: Any = None,
    on_state: Any = None,
) -> str:
    if name.startswith("mcp__"):
        manager = ctx.get("mcp")
        if manager is None:
            raise ValueError("没有可用的 MCP 客户端")
        if not isinstance(args, dict):
            raise ValueError("工具参数必须是对象")
        result = await manager.call(name, args)
        if len(result) > 8000:
            result = result[:8000] + "\n...[截断]"
        return result
    if not isinstance(args, dict):
        raise ValueError("工具参数必须是对象")
    remote = ctx.get("remote")
    if remote is not None and name in REMOTE_TOOL_OPS:
        # Keep server-side safety checks even when the command runs remotely.
        if name == "run_command":
            if not ctx["settings"].shell_enabled:
                raise ValueError("命令执行已禁用（ENABLE_SHELL=0）")
            _check_command(str(args.get("command") or ""))
        if operation is None:
            result = await remote.call(name, args, on_state=on_state)
        else:
            result = await remote.call(
                name, args, operation=operation, on_dispatch=on_dispatch, on_state=on_state,
            )
    else:
        tool = TOOLS.get(name)
        if tool is None:
            raise ValueError(f"未知工具: {name}")
        if name in REMOTE_TOOL_OPS:
            workspace = (ctx.get("location") or {}).get("workspace")
            if workspace and workspace != str(ctx["settings"].workspace_dir):
                raise ValueError("服务器工作区已变更，原运行无法在新工作区继续执行工具")
        if name == "run_command" and on_dispatch is not None:
            result = await _run_command(args, ctx, on_dispatch=on_dispatch)
        else:
            result = await tool.handler(args, ctx)
    return format_result(name, result, ctx, receipt)


def build_context(
    store: Store,
    settings: Settings,
    run_id: str,
    task_id: str,
    mcp: Any = None,
    remote: Any = None,
    location: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "store": store,
        "settings": settings,
        "run_id": run_id,
        "task_id": task_id,
        "mcp": mcp,
        "remote": remote,
        "location": location,
    }
