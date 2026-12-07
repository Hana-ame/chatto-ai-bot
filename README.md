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

## 已知边界

- 轮询没有全局事件流，回复延迟 ≈ `SWEEP_INTERVAL` + 一轮房间数 × 单次请求耗时；
- 房间多了以后请求量 = 房间数 / SWEEP_INTERVAL，调大 `SWEEP_INTERVAL` 可降负载；
- 同一账号的另一个进程（ehentai bot）也在线时互不影响，但同一账号的 presence
  会互相覆盖，属于正常现象；
- `@ai` 是纯文本匹配，不解析 chatto 的富文本提及结构。
