# 云端部署与远程设备工作区

目标：服务器部署在云端；任何经认证的浏览器/设备登入后，可以指定一台**在线设备**，让 Agent 只在该设备授权的工作区内读写文件、执行命令。

## 架构

```text
浏览器 / 手机 / 其他电脑
        │  HTTPS + ACCESS_TOKEN
        ▼
┌──────────────────────────────┐
│ 云端服务器                    │
│ FastAPI + SQLite + DeviceHub │
│  - 对话/任务/审批/事件流       │
│  - 设备注册与在线状态          │
│  - 工具调用路由                │
└──────────┬───────────────────┘
           │  WebSocket（设备主动外连，wss）
           ▼
┌──────────────────────────────┐
│ 你的电脑 / 工作站              │
│ mvp.worker.agent             │
│  - 只暴露授权 workspace       │
│  - 执行 fs.* / shell.run      │
│  - 不需要公网 IP / 端口映射    │
└──────────────────────────────┘
```

- 云端只暴露 `80/443`；设备端**主动外连**，不要开放入站端口。
- 浏览器和服务器之间用 `ACCESS_TOKEN`；设备与服务器之间用**每设备独立 token**。
- 任务创建时选择设备和工作区，文件和命令工具通过 WebSocket RPC 转发到该设备。跨设备目录盘点可以指定多个只读来源及一个清单输出工作区。
- 没有选择设备时，行为与以前一致：在服务器的本地 workspace 执行。
- 不想要公网域名时，可以只用 Tailscale 组网，见 [`tailscale.md`](tailscale.md)。

## 1. 云端部署

要求：一台有公网 IP 的 Linux 服务器、一个域名（DNS A 记录指向服务器）、Docker + Docker Compose。

```bash
git clone <your-repo> agent-group
cd agent-group

cp deploy/.env.cloud.example deploy/.env.cloud
# 编辑 deploy/.env.cloud：
#   DOMAIN=cluster.example.com
#   ACME_EMAIL=you@example.com
#   ACCESS_TOKEN=<足够长的随机串>

docker compose --env-file deploy/.env.cloud \
  -f docker-compose.cloud.yml up -d --build
```

Caddy 会自动申请 HTTPS 证书；访问 `https://cluster.example.com`。

生成 `ACCESS_TOKEN`：

```bash
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

### 持久卷备份与恢复

Compose 把 `cluster-data` 挂载到 `/data`，默认包含 `cluster.db`、`artifacts` 和 `workspace`。若运行使用了 `/data` 之外的挂载工作区，也要备份该工作区。另行保管 `deploy/.env.cloud`，并限制对备份的访问，数据库可能包含模型 API Key。

等运行结束并停止控制器，再用同一个 Compose 项目打包数据卷。Compose 会选中实际的数据卷名。

```bash
cloud_compose() {
  docker compose --env-file deploy/.env.cloud -f docker-compose.cloud.yml "$@"
}
backup_dir=$(mktemp -d "$HOME/ai-cluster-backup.XXXXXXXX")
cloud_compose stop cluster &&
  cloud_compose run --rm --no-deps -T --entrypoint tar cluster \
    -czf - -C /data . > "$backup_dir/cluster-data.tar.gz" &&
  tar -tzf "$backup_dir/cluster-data.tar.gz" &&
  cloud_compose start cluster
```

恢复演练使用新的 Compose 项目。以下命令会在写入前确认恢复卷为空，并仅启动独立的控制器。

```bash
restore_project="cluster-restore-$(date +%s)"
cloud_compose -p "$restore_project" run --rm --no-deps -T --entrypoint sh cluster \
  -ec 'test -z "$(ls -A /data)" && tar -xzf - -C /data' \
  < "$backup_dir/cluster-data.tar.gz" &&
  cloud_compose -p "$restore_project" up -d --no-deps cluster
```

演练记录应包含控制器容器重建前后的运行 ID、最后一条事件序号、产物及工作区文件的 SHA-256。需要单独验证公网 HTTPS、Worker 的 WSS 反连和两种工作区的实际落点。

## 2. 配对设备

### 方式 A：网页里配对（推荐）

1. 打开网页 → 左下角「设置」→「设备」
2. 点「＋ 配对设备」，输入设备名称
3. 点「生成 token」，复制页面给出的 worker 命令
4. token 只显示一次；如果丢了，删除设备重新配对

### 方式 B：命令行配对

在能访问服务器的机器上（或直接在服务器上）执行：

```bash
python mvp/scripts/pair_device.py \
  --server https://cluster.example.com \
  --name "我的工作站" \
  --access-token "<ACCESS_TOKEN>"
```

它会输出：

- `device_id`
- 设备 token（只显示一次）
- 一条在设备上运行的命令

也可以在网页里用 API：

```bash
curl -X POST https://cluster.example.com/api/devices \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{"name":"我的工作站"}'
```

## 3. 在设备上启动 worker

设备需要 Python 3.10+。只需要 `websockets`：

```bash
pip install "websockets>=13"
```

把 `mvp/worker/agent.py` 复制到设备，或直接 clone 仓库。运行：

```bash
python -m mvp.worker.agent \
  --server https://cluster.example.com \
  --token "<设备 token>" \
  --name "我的工作站" \
  --workspace "C:\work\project-a" \
  --workspace "D:\research"
```

- `--workspace` 可重复，最多 32 个；Agent 只能访问这些根目录及其子目录。
- 默认允许命令执行；文件-only 设备加 `--no-shell`。
- worker 断线会自动重连（1s → 30s 退避）。
- 不需要在路由器上开端口；设备只发起 outbound `wss`。

### Windows 一键启动

仓库根目录运行 `start-worker.cmd`，首次会提示填服务器地址、token、名称和工作区，
配置保存在 `mvp/data/worker.json`；以后双击直接连接。重配：

```powershell
.\start-worker.cmd --reset
```

需要 Python 3.10+；脚本会自动创建 `.venv` 并只安装 `websockets`。

### 停机备份控制器和 Worker

从仓库根目录运行下列命令。备份脚本用 Python 标准库，输出到新目录，目标的父目录需已存在。先停止相应的控制器或 Worker，并停止其他对工作区的写入。下例适用于默认路径，改过 `DATA_DIR`、Worker 工作区或 `--receipt-db` 时传实际路径。

```powershell
New-Item -ItemType Directory -Force .\backup | Out-Null
python mvp/scripts/backup_data.py controller mvp/data .\backup\controller-snapshot
python mvp/scripts/backup_data.py worker 'C:\work\project-a' "$HOME\.ai-cluster\worker-receipts.db" .\backup\worker-snapshot
```

控制器快照包含 `cluster.db`、`artifacts` 和默认的 `workspace`。用同一命令把快照复制到另一个新目录，然后用独立实例的 `DATA_DIR` 打开恢复目录，核对历史、事件和文件。自定义控制器工作区单独备份，恢复时核对运行快照中的原始路径。

Worker 快照包含 `workspace` 和 `worker-receipts.db`。生产恢复时先将原目录移到一旁，把备份工作区复制到原授权路径，用原配对身份并通过 `--receipt-db` 指向恢复的数据库副本。旧回执与设备、运行、任务和操作参数绑定。换工作区路径或换设备身份后须重新核对旧运行。多个工作区在同一次停机期间分别保存。原回执库位于工作区内时，仍从快照顶层的 `worker-receipts.db` 恢复。符号链接、目录联接和特殊文件需单独处理。

## 4. 在网页里使用

1. 打开 `https://cluster.example.com`，输入 `ACCESS_TOKEN`
2. 底部输入框上方选择设备（在线设备会显示名称；离线会标注）
3. 点「浏览…」逐级查看设备授权目录，选择子目录作为工作区；每台设备的选择会单独记住
4. 正常发任务；文件读写、`run_command` 会在该设备的工作区执行

运行详情里会显示 `设备名:工作区路径`。没有选择设备时显示「服务器本机」。

### 跨设备目录盘点

在新任务中选择一个在线设备和来源目录，点击「加入只读盘点」，然后为其他来源重复这一步。添加完来源后，用同一个选择器指定输出设备和目录，也可选「服务器本机」。发送盘点目标后，来源任务只列出目录条目，汇总任务等所有来源完成后写入 `inventory-<run_id>.md`。来源离线或授权失效时，恢复原设备和目录后可重试失败的子任务。

API 创建方式为 `POST /api/runs`，请求体中的 `locations` 第一项是输出位置，其余最多 12 项为只读来源。输出位置用 `{}` 表示服务器当前工作区。提交 `locations` 时省略顶层的 `device_id` 和 `workspace`。使用自定义集群时，需允许目录盘点和写入所需的 Agent 与工具。

## 5. 权限与安全

- **控制面强制登录**：没有 `ACCESS_TOKEN` 时服务会自动生成一个写入 `mvp/.env` 并打印一次；任何 `/api` 调用都必须带有效会话或 Bearer token。
- **每台设备登录一次**：手机/电脑首次打开输入 `ACCESS_TOKEN`，换取 HttpOnly 会话 cookie（默认 180 天，`SESSION_DAYS` 可调）；之后不用重复输入。
- **会话可撤销**：设置 → 访问 里能看到已登录设备并单独撤销，也可以「撤销其他设备」或退出当前设备。
- **登录限速**：同一 IP 连续失败 5 次锁 15 分钟。
- **令牌泄露处理**：修改 `mvp/.env`（或云端环境变量）里的 `ACCESS_TOKEN` 并重启，阻止新登录；再到设置 → 访问撤销其他设备，清掉已有会话。
- **必须用 HTTPS/WSS**；不要把 `8000` 直接暴露到公网。会话 cookie 在 HTTPS 下自动带 `Secure`。
- 每台 worker 一个 token；泄露后在服务器删除该设备即可：
  ```bash
  curl -X DELETE https://cluster.example.com/api/devices/<device_id> \
    -H "Authorization: Bearer <ACCESS_TOKEN>"
  ```
- worker 只接受授权 workspace 内的路径，拒绝 `..` 越界。
- 命令执行仍会经过服务器端的审批 UI（如果 `COMMAND_APPROVAL=1`）；worker 端还有一层危险命令拦截。
- worker 的 shell 不是强沙箱。要执行不可信命令时，建议：
  - 用独立系统账号运行 worker；
  - 或把 worker 放进容器/虚拟机，只挂载工作区；
  - 或者用 `--no-shell` 只允许文件操作。

## 6. 当前限制

- 单用户；多用户/RBAC 还没做，但每台控制设备有独立会话，可以单独撤销。
- 设备在线状态和 RPC 在单进程内存里；多副本部署需要 Redis/NATS 或数据库租约。
- SQLite 适合单机/小规模；多用户或高并发建议迁移 PostgreSQL。
- 任务运行中设备掉线时，服务器会等待设备重连（默认 60 秒，`DEVICE_WAIT_SEC` 可调）：
  - 只读操作（列目录、读文件）重连后自动重试；
  - 写文件和命令不自动重试，避免重复执行，错误里会提示先检查结果。
- 远程 worker 目前支持文件读写、编辑、列目录、执行命令；`web_search`、MCP、模型调用仍在服务器端。

## 7. 故障排查

| 现象 | 检查 |
|---|---|
| 设备显示离线 | 设备 worker 是否在运行；`wss://域名/api/worker/ws` 是否被代理；token 是否被撤销 |
| 创建任务返回 409 | 设备离线或工作区不在授权列表 |
| 工具报“路径超出工作区” | 请求的路径不在 `--workspace` 根目录内 |
| 命令被拒绝 | 服务器审批拒绝，或 worker 危险命令拦截，或 `--no-shell` |
| 网页能开但 WebSocket 失败 | 反向代理未转发 Upgrade 头；Caddy 默认支持，Nginx 需要显式配置 |
| 访问页推荐的是内网地址 | 反向代理没有传原始 Host。Caddy 默认保留 Host；Nginx 用 `proxy_set_header Host $host;`，并加 `X-Forwarded-Proto` |
| HTTPS 证书失败 | 域名 DNS 未指向服务器，或 80 端口被占用/未放行 |
