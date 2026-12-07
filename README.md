# chatto-ai-bot

在 Chatto **所有房间**里响应 `@ai` 的极简 bot。登录与收发协议参照 cloudcone 上
`ehentai-gallery-bot` 的 `ehentai_gallery_bot.py`：只依赖 `requests`，走 Connect
JSON over HTTP，不碰 chatto-bot 那套已失配的 protobuf/websocket 实时流。

## 为什么另起一个

本地 `chatto-bot` 挂在 chatto 服务端更新上：日志里是
`chatto_bot.client.ChattoError: unimplemented: Not Found` 与
`ValueError: unexpected end of buffer`（ConnectRPC 端点/协议变了，实时流也解析失败）。
而云端 ehentai bot 用的 REST 轮询一直能用，这里复用的就是那条链路。

## 行为

- 登录账号后 `RoomDirectoryService/ListRooms` 拿到**全部房间**（频道 + 私聊）；
- 每轮对每个房间 `RoomService/GetRoomEvents` 拉最近 20 条，新消息里出现
  `@ai`（`MENTION_NAMES` 可配，纯文本、大小写不敏感）就回复；
- 默认直接回复到房间（`REPLY_MODE=room`，2026-10-24 用户指定），可改 `thread` 挂楼；
- 启动时把已有消息标记为已读，不回复历史；
- 自己发的消息不触发（`SKIP_SELF=1`）；
- 默认用模板回话（`REPLY_TEMPLATE` / `REPLY_FIXED`）；配了 OpenAI 兼容端点
  （`AI_BASE_URL`/`AI_API_KEY`/`AI_MODEL`）则走 LLM；
- `RefreshPresence` 每 30s 一次保持在线；token 到期前自动重登；401 兜底重登。

## 用法

```bash
cd chatto-ai-bot
cp .env.example .env      # 填 CHATTO_EMAIL / CHATTO_PASSWORD
pip3 install requests
python3 chatto_ai_bot.py --check   # 登录 + 列出房间，验证凭据
python3 chatto_ai_bot.py           # 常驻
```

## 部署（systemd，首选 cloudcone 同机部署）

**cloudcone（chatto 服务器所在机）走回环地址**，绕过 nginx 与 TLS 握手，直连 chatto 进程
（`chatto` 绑在 `127.0.0.1:4000`，见 `/opt/chatto/chatto.toml`）：

```bash
CHATTO_INSTANCE=http://127.0.0.1:4000
```

非同机部署才用公网入口（经 nginx 反代）：`CHATTO_INSTANCE=https://chatto.moonchan.xyz`。

```bash
rsync -av chatto-ai-bot/ root@<host>:/root/chatto-ai-bot/
scp chatto-ai-bot.service root@<host>:/etc/systemd/system/chatto-ai-bot.service
ssh root@<host> 'systemctl daemon-reload && systemctl enable --now chatto-ai-bot'
ssh root@<host> 'journalctl -u chatto-ai-bot -f'   # 或 tail -f /root/chatto-ai-bot/bot.log
```

`.env` 在服务器上创建（600 权限），字段与本地相同：

```bash
install -m 600 /dev/null /root/chatto-ai-bot/.env
# 编辑填入 CHATTO_EMAIL / CHATTO_PASSWORD 等
```

## 当前部署状态（2026-12-07 核对）

cloudcone 用 **git 部署**：`/root/chatto-ai-bot` 是 `git@github.com:Hana-ame/chatto-ai-bot.git`
的工作副本，跟踪 `origin/main`。更新流程：push 到 `main` 后，在 cloudcone
`cd /root/chatto-ai-bot && git fetch && git reset --hard origin/main && systemctl restart chatto-ai-bot`。
`.env` / `bot.log` / `memory.db*` 均被 `.gitignore` 排除，`git reset --hard` 不会动它们。

cloudcone systemd 服务全景（`systemctl list-unit-files | grep -E 'chatto|bot'`）：

| 服务 | 状态 | 说明 |
|---|---|---|
| `chatto.service` | active / running | Chatto 服务端本体，监听 `127.0.0.1:4000` |
| `chatto-ai-bot.service` | active / running | **本 bot**，@ai 回复器（全房间） |
| `dafeiyu-bot.service` | active / running | 大肥鱼人格 bot（仅 dafeiyu 房间），独立进程 |
| `ehentai-gallery-bot.service` | inactive / disabled | 2026-10-20 起单 bot 策略下停用 |
| `ehentai-torrent-bot.service` | inactive / disabled | 同上 |

本服务当前运行实例（2026-12-07 记忆库升级后实测）：

- 新版（commit `2fb98d0`）PID 20507，启动于 2026-12-07 06:05:48 EST，`active`
- 启动日志：`记忆库: /root/chatto-ai-bot/memory.db (tools=开启, auto_consolidate=开启, every_n=12)`、`LLM: 开启`
- LLM 走 `https://token.sensenova.cn/v1` + `sensenova-6.8-flash-lite`（复用 dafeiyu-bot 的
  `.env.dafeiyu` 里同一把 SenseNova key，仅在服务器侧复制，未进 git）；`max_tokens=2048`
- 记忆库为本地 WAL SQLite（`memory.db` + `-wal` + `-shm`，gitignore），`rooms` / `users` /
  `room_messages` / `memories` / `memory_history` 表 + FTS5 中文二元分词
- 监视 31 个房间，每 ~14 分钟重登一次（token TTL 900s）
- systemd unit 走 `StandardOutput/StandardError=append:/root/chatto-ai-bot/bot.log`，
  **不在 journald 里**，看日志用 `tail -f /root/chatto-ai-bot/bot.log`（不是 `journalctl -u`）
- `Restart=always / RestartSec=10`，崩溃自动拉起
- 每天 16:25 EST 收到 SIGTERM 重启一次（cron/timer 触发，非崩溃）

## 已知边界

- 轮询没有全局事件流，回复延迟 ≈ `SWEEP_INTERVAL` + 一轮房间数 × 单次请求耗时；
- 房间多了以后请求量 = 房间数 / SWEEP_INTERVAL，调大 `SWEEP_INTERVAL` 可降负载；
- 同一账号的另一个进程（ehentai bot）也在线时互不影响，但同一账号的 presence
  会互相覆盖，属于正常现象；
- `@ai` 是纯文本匹配，不解析 chatto 的富文本提及结构。

## 联合按需长期记忆（无外部依赖）

升级版仅依赖 Python 标准库 `sqlite3`（WAL 模式，本地单文件 `memory.db`），不依赖任何外部数据库或第三方记忆服务：

- **房间近期上下文**：轮询到的每条房间消息都会持久化入库（抗每日 `16:25` 定时重启），`@ai` 时自动带入本房间近期对话（`RECENT_CONTEXT_LIMIT=15`）。
- **三层联合记忆**：同一库内统一管理 `room`（房间记忆）、`user`（个人记忆，按 ID/昵称/别名解析）、`global`（跨房间共享基本事实），所有更新与删除均自动记入 `memory_history` 变更历史。
- **LLM 按需调用**：提示词默认只附带轻量的 L0 键名目录，由 LLM 通过 `memory_search` / `memory_get` / `memory_upsert` / `memory_delete` / `memory_history` 工具在需要时自行检索或在聊天中实时覆盖更新；若端点不支持 `tools`，自动降级为中文分词检索注入。
