#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chatto-ai-bot — 融合大肥鱼 (DSH) 记忆范式的纯 LLM + 本地 SQLite Chatto bot。

零外部服务（仅 Python 标准库 sqlite3 + threading + requests）：
  1. 分类差异化召回 (`on_recall`)：
     - `rule` 硬规则置顶常驻系统提示（稳定前缀，利于 Prompt Cache 复用）；
     - `fact`/`profile` 自动联合召回当前房间、发言人、提及群友与命中全局事实；
     - `state` 临时状态带 TTL，过期自动隐身但留库不删；
  2. 确定性回溯地图 (`room_summaries` + `memory_expand`)：
     - 滑出 15 条近期窗口的旧消息自动压缩为带时间段的摘要节点（S#1, S#2...），
       模型需要细节时按节点 ID 确定性钻回原始 `room_messages`；
  3. 节流异步提炼回调 (`on_consolidate`)：
     - `@ai` 回复后立即异步提炼；非 `@ai` 群聊按「条数满 N 且距上次满 T 秒」节流提炼；
     - 单作用域硬上限守卫 (`MEMORY_SCOPE_CAP`)，防记忆键无限膨胀。
"""

from __future__ import annotations

import json
import logging
import os
import re
try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]
import signal
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import requests

from memory_store import MEMORY_TOOLS, EmbeddingClient, MemoryStore, dispatch_memory_tool

BOT_DIR = os.path.dirname(os.path.abspath(__file__))


def _load_dotenv() -> None:
    """读脚本目录 .env；已存在的环境变量优先，不覆盖。"""
    path = os.path.join(BOT_DIR, ".env")
    if not os.path.exists(path):
        return
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key, value = key.strip(), value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                os.environ.setdefault(key, value)
    except OSError as e:
        logging.getLogger(__name__).warning("读取 .env 失败: %s", e)


_load_dotenv()

INSTANCE = os.environ.get("CHATTO_INSTANCE", "https://chatto.moonchan.xyz").rstrip("/")
EMAIL = os.environ.get("CHATTO_EMAIL", "")
PASSWORD = os.environ.get("CHATTO_PASSWORD", "")
TOKEN_OVERRIDE = os.environ.get("CHATTO_TOKEN", "")

ROOM_FILTER = [x.strip() for x in os.environ.get("ROOM_IDS", "").split(",") if x.strip()]
NO_RESPONSE_ROOMS = {x.strip() for x in os.environ.get("NO_RESPONSE_ROOMS", "").split(",") if x.strip()}

MENTION_NAMES = [x.strip() for x in os.environ.get("MENTION_NAMES", "ai").split(",") if x.strip()]
REPLY_MODE = os.environ.get("REPLY_MODE", "room").strip().lower()
REPLY_TEMPLATE = os.environ.get("REPLY_TEMPLATE", "收到：{text}")
REPLY_FIXED = os.environ.get("REPLY_FIXED", "在，有事说。")
MAX_REPLY_CHARS = int(os.environ.get("MAX_REPLY_CHARS", "500"))
SKIP_SELF = os.environ.get("SKIP_SELF", "1") == "1"

SWEEP_INTERVAL = float(os.environ.get("SWEEP_INTERVAL", "10"))
ROOM_LIST_INTERVAL = float(os.environ.get("ROOM_LIST_INTERVAL", "300"))
PRESENCE_INTERVAL = float(os.environ.get("PRESENCE_INTERVAL", "30"))
MAX_OUT_PER_MIN = int(os.environ.get("MAX_OUT_PER_MIN", "20"))

AI_BASE_URL = os.environ.get("AI_BASE_URL", "").rstrip("/")
AI_API_KEY = os.environ.get("AI_API_KEY", "")
AI_MODEL = os.environ.get("AI_MODEL", "")
MEMORY_LLM_MODEL = os.environ.get("MEMORY_LLM_MODEL", "")
EMBEDDING_BASE_URL = os.environ.get("EMBEDDING_BASE_URL", AI_BASE_URL).rstrip("/")
EMBEDDING_API_KEY = os.environ.get("EMBEDDING_API_KEY", AI_API_KEY)
EMBEDDING_MODEL = os.environ.get("EMBEDDING_MODEL", "").strip()
AI_SYSTEM_PROMPT = os.environ.get(
    "AI_SYSTEM_PROMPT",
    (
        "你是群聊里的常驻 AI 群友，说话像熟悉的技术群成员：自然、简短、直接，日常回复 1 到 3 句话，"
        "直奔重点，不写列表不做总结。用平实的现代汉语口语，不要客服腔，也禁用贴吧/二次元口癖"
        "（如“彳亍”、句尾单独半括号“（”、颜文字和刻意玩梗）。查记忆和记事都干脆利落，"
        "理解错了就直说改好了，不反复道歉。"
    ),
)
LLM_TEMPERATURE = float(os.environ.get("LLM_TEMPERATURE", "0.45"))
SANITIZE_REPLY_TICS = os.environ.get("SANITIZE_REPLY_TICS", "1") == "1"
REPLY_WORKERS = max(1, int(os.environ.get("REPLY_WORKERS", "4")))

# 大肥鱼风格本地长期记忆配置
MEMORY_DB_PATH = os.environ.get("MEMORY_DB_PATH", os.path.join(BOT_DIR, "memory.db"))
MEMORY_SCOPE_CAP = int(os.environ.get("MEMORY_SCOPE_CAP", "40"))
RECENT_CONTEXT_LIMIT = int(os.environ.get("RECENT_CONTEXT_LIMIT", "15"))
RECALL_PER_SCOPE_LIMIT = int(os.environ.get("RECALL_PER_SCOPE_LIMIT", "8"))
MAX_TOOL_ROUNDS = int(os.environ.get("MAX_TOOL_ROUNDS", "4"))
ENABLE_MEMORY_TOOLS = os.environ.get("ENABLE_MEMORY_TOOLS", "1") == "1"
ENABLE_AUTO_CONSOLIDATE = os.environ.get("ENABLE_AUTO_CONSOLIDATE", "1") == "1"
CONSOLIDATE_EVERY_N = int(os.environ.get("CONSOLIDATE_EVERY_N", "12"))
CONSOLIDATE_MIN_INTERVAL_SEC = float(os.environ.get("CONSOLIDATE_MIN_INTERVAL_SEC", "60"))

# 上下文/输出预算：不再用小 max_tokens 挤占 thinking（避免正文被截断）。
# 默认对齐上游平台配额 256k in / 64k out，可通过 env 覆盖。
LLM_MAX_TOKENS = int(os.environ.get("LLM_MAX_TOKENS", "65536"))
CONSOLIDATE_MAX_TOKENS = int(os.environ.get("CONSOLIDATE_MAX_TOKENS", str(LLM_MAX_TOKENS)))

# ── 意图闸门（INTENT_GATE）：非 @ai 消息用 LLM 预判「是否在找 ai」，确定性判定非随机 ──
# 防抖只用一个时间判断：同一房间 INTENT_COOLDOWN_SEC 内只触发一次判定。
INTENT_GATE = os.environ.get("INTENT_GATE", "0") == "1"
INTENT_CONF_THRESHOLD = float(os.environ.get("INTENT_CONF_THRESHOLD", "0.75"))
INTENT_MODEL = os.environ.get("INTENT_MODEL", "")          # 留空复用 AI_MODEL
INTENT_COOLDOWN_SEC = float(os.environ.get("INTENT_COOLDOWN_SEC", "60"))  # 同房间判定冷却（默认 1 分钟）
INTENT_MAX_TOKENS = int(os.environ.get("INTENT_MAX_TOKENS", "256"))

SEEN_CAP = 1500
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
)

MENTION_RE = None
if MENTION_NAMES:
    MENTION_RE = re.compile(
        r"|".join(rf"@{re.escape(n)}(?![A-Za-z0-9_])" for n in MENTION_NAMES),
        re.IGNORECASE,
    )

CONSOLIDATE_SYSTEM_PROMPT = """你是群聊机器人的长期记忆提炼器。请阅读给定的近期群聊片段与已有记忆，完成两件事并输出严格 JSON：
1. 生成一句简短摘要 `summary`（不超过 80 字，概括这段对话核心话题/结论，用于后续确定性回溯原文；纯寒暄可留空字符串）。
2. 提取**真正值得长期保存**或**明确更新/推翻旧事实**的操作列表 `operations`。

分类规则：
- scope: "global"（跨房间共享基本事实）| "room"（当前房间长期记忆）| "user"（具体某人的画像/偏好/经历，target 填该人昵称或 ID）
- kind:
  - "rule"：必须常驻遵守的硬性规则/房间约定
  - "fact"：客观事实、配置、决定
  - "profile"：个人画像、偏好、关系、经历
  - "state"：有时效的临时状态（如临时端口、今天行程），务必设置 ttl_hours（如 24 或 72）
- source_type: "stated"（当事人明确说出）或 "inferred"（从语境合理推断，不确定的不要瞎猜）

严格要求：
1. 一次性闲聊不要写入 operations；没有值得更新的记忆就返回 "operations": []。
2. 新消息纠正了旧事实时，必须复用原来的 key，用 action="upsert" 覆盖；明确作废用 action="delete"。
3. 若某作用域记忆接近上限，优先合并/覆盖旧键或删除过时键。
4. 只输出合法 JSON，格式如下：
{"summary": "一句话概括本段对话", "operations": [{"action": "upsert", "scope": "global|room|user", "kind": "rule|fact|profile|state", "target": null, "key": "稳定键名", "value": "简洁内容", "ttl_hours": null, "source_type": "stated", "tags": "可选标签"}]}"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("chatto_ai_bot")

# 意图闸门判定提示词：非 @ai 的自然语言消息，判定说话人是否在找 ai / 招呼 bot。
# 输出严格 JSON；temperature=0 确定性判定，非随机。
INTENT_SYSTEM_PROMPT = """你是群聊机器人 ai 的意图闸门。给定的这条消息**没有 @ 你**。请判定说话人是否在**招呼/询问你这个群聊 AI**（想让你帮忙、提问、找你对话），还是只是在跟别的群友闲聊。

判定为「在找 ai」的信号（满足任意即可，且语境明确指向你）：
- 直接向某个 AI/助手/机器人求助或提问（如「有人吗」「能帮我看看吗」「这怎么弄」「帮我查一下」），且此处没有别的明显受话人
- 接着你（ai）上一条刚说的话继续追问
- 用「你」「这个能…吗」等方式把 ai 当作对话对象

判定为「不是在找 ai」（默认倾向，宁可放过）：
- 明显在和别的群友对话、闲聊、玩梗、讨论与 ai 无关的话题
- 纯表情、纯媒体/链接、无实义的短句
- 泛泛感慨，没有寻求回应

严格只输出合法 JSON，不要多余文字：
{"is_seeking_ai": true|false, "confidence": 0.0-1.0, "reason": "一句话理由"}"""


def _parse_event_ts(event: dict[str, Any]) -> float:
    msg = (event.get("messagePosted") or {}).get("message") or {}
    for candidate in (event.get("createdAt"), msg.get("createdAt"), event.get("timestamp")):
        if isinstance(candidate, (int, float)) and candidate > 0:
            return float(candidate / 1000.0 if candidate > 1e12 else candidate)
        if isinstance(candidate, str) and candidate.strip():
            s = candidate.strip().replace("Z", "+00:00")
            try:
                return datetime.fromisoformat(s).timestamp()
            except ValueError:
                pass
    return time.time()


def _extract_json_object(raw: str) -> dict[str, Any]:
    text = (raw or "").strip()
    if not text:
        return {}
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*```$", "", text)
    try:
        obj = json.loads(text)
        return obj if isinstance(obj, dict) else {}
    except json.JSONDecodeError:
        m = re.search(r"\{.*\}", text, flags=re.DOTALL)
        if m:
            try:
                obj = json.loads(m.group(0))
                return obj if isinstance(obj, dict) else {}
            except json.JSONDecodeError:
                return {}
    return {}


def _sanitize_reply(text: str) -> str:
    """轻量后处理兜底：清理高频网络口癖与句尾孤立半括号，不影响成对括号。"""
    s = (text or "").strip()
    if not s or not SANITIZE_REPLY_TICS:
        return s
    s = s.replace("彳亍", "行")
    # 仅剥离末尾未闭合的孤立半括号（如 "...（" 或 "...("）
    while s.endswith("（") and s.count("（") > s.count("）"):
        s = s[:-1].rstrip()
    while s.endswith("(") and s.count("(") > s.count(")"):
        s = s[:-1].rstrip()
    return s


class Chatto:
    """Connect JSON over HTTP 客户端。"""

    _REFRESH_MARGIN = 60

    def __init__(self) -> None:
        self.http = requests.Session()
        self.http.trust_env = False
        self.token = ""
        self.expires_in = 900
        self.issued = 0.0
        self.user: dict[str, Any] = {}
        if TOKEN_OVERRIDE:
            self.token = TOKEN_OVERRIDE
            self.issued = time.time()
        else:
            self.login()

    def login(self) -> None:
        if not EMAIL or not PASSWORD:
            raise SystemExit("缺少 CHATTO_EMAIL / CHATTO_PASSWORD")
        r = self.http.post(
            f"{INSTANCE}/auth/login",
            json={"identifier": EMAIL, "password": PASSWORD},
            headers={"User-Agent": UA},
            timeout=30,
        )
        r.raise_for_status()
        data = r.json()
        token = data.get("token") or ""
        if not token:
            raise SystemExit("登录成功但没有拿到 token")
        self.token = token
        self.user = data.get("user") or {}
        try:
            self.expires_in = int(data.get("expiresIn") or 900)
        except (TypeError, ValueError):
            self.expires_in = 900
        self.issued = time.time()
        logger.info(
            "登录成功 user=%s(%s) token_ttl=%ss",
            self.user.get("login", "?"),
            self.user.get("id", "?"),
            self.expires_in,
        )

    def refresh_if_needed(self) -> None:
        threshold = max(self.expires_in - self._REFRESH_MARGIN, 30)
        if time.time() - self.issued < threshold:
            return
        try:
            self.login()
        except Exception as e:
            logger.warning("token 提前刷新失败(保留旧 token): %s", e)

    def call(self, service_method: str, body: dict) -> dict:
        for attempt in (1, 2):
            r = self.http.post(
                f"{INSTANCE}/api/connect/{service_method}",
                json=body,
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                    "User-Agent": UA,
                },
                timeout=30,
            )
            if r.status_code == 401 and attempt == 1:
                logger.warning("调用 %s 返 401，重登后重试", service_method)
                self.login()
                continue
            if r.status_code != 200:
                raise RuntimeError(f"{service_method}: HTTP {r.status_code} {r.text[:160]}")
            return r.json()
        raise RuntimeError(f"401 重登后仍失败: {service_method}")

    def presence(self) -> None:
        self.call("chatto.api.v1.MyAccountService/RefreshPresence", {})

    def list_rooms(self) -> list:
        data = self.call("chatto.api.v1.RoomDirectoryService/ListRooms", {})
        return data.get("rooms") or []

    def page_events(self, room_id: str, limit: int = 20) -> dict:
        data = self.call(
            "chatto.api.v1.RoomService/GetRoomEvents", {"roomId": room_id, "limit": limit}
        )
        return data.get("page") or {}

    def send(self, room_id: str, body: str, thread_root: str = "") -> dict:
        payload = {"roomId": room_id, "body": body}
        if thread_root:
            payload["threadRootEventId"] = thread_root
        return self.call("chatto.api.v1.MessageService/CreateMessage", payload)


class SeenSet:
    """有界去重集合。"""

    def __init__(self, cap: int = SEEN_CAP) -> None:
        self.cap = cap
        self.order: deque[str] = deque()
        self.items: set[str] = set()

    def __contains__(self, item: str) -> bool:
        return item in self.items

    def add(self, item: str) -> None:
        if item in self.items:
            return
        self.items.add(item)
        self.order.append(item)
        while len(self.order) > self.cap:
            old = self.order.popleft()
            self.items.discard(old)


class Bot:
    def __init__(
        self,
        client: Chatto | None = None,
        memory: MemoryStore | None = None,
        async_consolidate: bool = True,
        async_reply: bool = True,
    ) -> None:
        self.client = client or Chatto()
        if memory is not None:
            self.memory = memory
        else:
            embedder = (
                EmbeddingClient(EMBEDDING_BASE_URL, EMBEDDING_API_KEY, EMBEDDING_MODEL)
                if EMBEDDING_MODEL
                else None
            )
            self.memory = MemoryStore(MEMORY_DB_PATH, scope_cap=MEMORY_SCOPE_CAP, embedder=embedder)
        self.self_id = (self.client.user or {}).get("id", "")
        self.self_login = (self.client.user or {}).get("login", "")
        self.rooms: dict[str, dict] = {}
        self.seen: dict[str, SeenSet] = {}
        self.last_presence = 0.0
        self.last_room_refresh = 0.0
        self.out_times: deque[float] = deque()
        self.stop = False
        self._tools_supported = ENABLE_MEMORY_TOOLS
        self._async_consolidate = async_consolidate
        self._last_consolidate_ts: dict[str, float] = {}
        self._consolidate_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="mem-consolidate")
        # 意图闸门运行时状态（INTENT_GATE）：仅一个时间判断防抖
        self._intent_last_ts: dict[str, float] = {}   # room_id -> 上次判定时间
        self._async_reply = async_reply
        self._reply_pool = ThreadPoolExecutor(max_workers=REPLY_WORKERS, thread_name_prefix="room-reply")
        self._room_locks_guard = threading.Lock()
        self._room_locks: dict[str, threading.Lock] = {}
        self._out_lock = threading.Lock()
        self._lock_fh: Any = None

    # ---------- 房间 ----------

    def refresh_rooms(self) -> None:
        try:
            rooms = self.client.list_rooms()
        except Exception as e:
            logger.warning("拉房间列表失败: %s", e)
            return
        changed = 0
        for item in rooms:
            room = item.get("room") or {}
            rid = room.get("id")
            if not rid:
                continue
            if ROOM_FILTER and rid not in ROOM_FILTER:
                continue
            rname = room.get("name") or room.get("kind", "?")
            self.memory.touch_room(rid, rname, room.get("kind", ""))
            if rid not in self.rooms:
                self.rooms[rid] = room
                self.seen[rid] = SeenSet()
                self._bootstrap_room(rid)
                changed += 1
        self.last_room_refresh = time.time()
        if changed:
            logger.info("新房间 %s 个，当前监视 %s 个房间", changed, len(self.rooms))

    def _record_event_into_memory(
        self,
        room_id: str,
        ev: dict,
        users: dict,
        consolidated: bool = False,
    ) -> tuple[str, str, str]:
        msg = (ev.get("messagePosted") or {}).get("message") or {}
        if not msg:
            return "", "", ""
        eid = ev.get("id", "")
        actor_id = msg.get("actorId", "")
        user = users.get(actor_id) or {}
        login = user.get("login") or ""
        display_name = user.get("displayName") or ""
        actor_name = display_name or login or actor_id[:6] or "?"
        body = (msg.get("body") or "").strip()
        if actor_id:
            self.memory.touch_user(actor_id, login=login, display_name=display_name or actor_name)
        if eid and body:
            self.memory.record_message(
                event_id=eid,
                room_id=room_id,
                room_name=self.room_name(room_id),
                actor_id=actor_id,
                actor_name=actor_name,
                body=body,
                is_bot=(actor_id == self.self_id and bool(self.self_id)),
                created_at=_parse_event_ts(ev),
                consolidated=consolidated,
            )
        return actor_id, actor_name, body

    def _bootstrap_room(self, room_id: str) -> None:
        try:
            page = self.client.page_events(room_id, 20)
        except Exception as e:
            logger.warning("初始化房间 %s 失败: %s", room_id, e)
            return
        users = (page.get("includes") or {}).get("users") or {}
        events = list(page.get("events") or [])
        events.sort(key=_parse_event_ts)
        for ev in events:
            if ev.get("messagePosted"):
                self.seen[room_id].add(ev.get("id", ""))
                self._record_event_into_memory(room_id, ev, users, consolidated=True)

    def room_name(self, room_id: str) -> str:
        room = self.rooms.get(room_id) or {}
        return room.get("name") or room.get("kind", "?")

    # ---------- Callback 1: 分类主动召回 + 回溯地图 (on_recall) ----------

    def on_recall(
        self,
        room_id: str,
        user_id: str,
        text: str,
        recent_messages: list[dict[str, Any]],
    ) -> dict[str, Any]:
        recalled = self.memory.recall_for_turn(
            room_id=room_id,
            user_id=user_id,
            query=text,
            recent_messages=recent_messages,
            room_limit=RECALL_PER_SCOPE_LIMIT,
            user_limit=RECALL_PER_SCOPE_LIMIT,
            global_limit=RECALL_PER_SCOPE_LIMIT,
        )
        logger.info(
            "on_recall [%s] rules=%s room=%s speaker=%s mentioned=%s global=%s summaries=%s",
            self.room_name(room_id),
            len(recalled["pinned_rules"]),
            len(recalled["room_memories"]),
            len(recalled["speaker_memories"]),
            len(recalled["mentioned_user_memories"]),
            len(recalled["global_facts"]),
            len(recalled["summary_map"]),
        )
        return recalled

    # ---------- Callback 2: 节流提炼 + 摘要树生成 (on_consolidate) ----------

    def schedule_consolidate(
        self,
        room_id: str,
        trigger_reason: str,
        trigger_user_id: str = "",
        trigger_user_name: str = "auto",
    ) -> None:
        if not ENABLE_AUTO_CONSOLIDATE or not self._llm_enabled():
            return
        now = time.time()
        # 批量触发走节流防抖（避免水群高频刷 LLM）；post_reply 立即执行
        if trigger_reason == "batch":
            last_ts = self._last_consolidate_ts.get(room_id, 0.0)
            if CONSOLIDATE_MIN_INTERVAL_SEC > 0 and (now - last_ts) < CONSOLIDATE_MIN_INTERVAL_SEC:
                return
        self._last_consolidate_ts[room_id] = now
        if self._async_consolidate:
            self._consolidate_pool.submit(
                self.on_consolidate, room_id, trigger_reason, trigger_user_id, trigger_user_name
            )
        else:
            self.on_consolidate(room_id, trigger_reason, trigger_user_id, trigger_user_name)

    def on_consolidate(
        self,
        room_id: str,
        trigger_reason: str,
        trigger_user_id: str = "",
        trigger_user_name: str = "auto",
    ) -> list[dict[str, Any]]:
        if not self._llm_enabled():
            return []
        unconsolidated = self.memory.get_unconsolidated_messages(room_id, limit=30)
        if not unconsolidated:
            return []

        rname = self.room_name(room_id)
        existing_room = self.memory.get_memories("room", room_id, trigger_user_id, limit=20)
        existing_global = self.memory.get_memories("global", room_id, trigger_user_id, limit=20)
        existing_user = (
            self.memory.get_memories("user", room_id, trigger_user_id, limit=20) if trigger_user_id else []
        )

        def _fmt_mem(items: list[dict[str, Any]]) -> str:
            if not items:
                return "（无）"
            return "\n".join(f"- [{m['kind']}] {m['key']} = {m['value']}" for m in items)

        conv_lines = []
        for m in unconsolidated:
            ts_str = time.strftime("%Y-%m-%d %H:%M", time.localtime(m["created_at"]))
            tag = "(bot)" if m["is_bot"] else ""
            conv_lines.append(f"[{ts_str}] {m['actor_name']}{tag}: {m['body']}")

        user_prompt = (
            f"当前房间: {rname} (room_id={room_id}) | 触发原因: {trigger_reason} | 单域上限: {self.memory.scope_cap}\n\n"
            f"【已有全局基本事实 ({len(existing_global)}/{self.memory.scope_cap})】\n{_fmt_mem(existing_global)}\n\n"
            f"【已有本房间记忆 ({len(existing_room)}/{self.memory.scope_cap})】\n{_fmt_mem(existing_room)}\n\n"
            f"【已有发言人({trigger_user_name})记忆 ({len(existing_user)}/{self.memory.scope_cap})】\n{_fmt_mem(existing_user)}\n\n"
            f"【待提炼的新对话 ({len(unconsolidated)} 条)】\n" + "\n".join(conv_lines)
        )

        payload: dict[str, Any] = {
            "model": MEMORY_LLM_MODEL or AI_MODEL,
            "messages": [
                {"role": "system", "content": CONSOLIDATE_SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
            "max_tokens": CONSOLIDATE_MAX_TOKENS,
        }

        try:
            r = self._post_chat_completions(payload)
            r.raise_for_status()
            data = r.json()
            raw_content = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            parsed = _extract_json_object(raw_content)

            # 1) 写入确定性摘要节点（openseek-lcm 风格回溯地图）
            summary_text = str(parsed.get("summary") or "").strip()
            sid = None
            if summary_text:
                sid = self.memory.add_room_summary(room_id, summary_text, unconsolidated)

            # 2) 应用结构化记忆增改删
            ops = parsed.get("operations") if isinstance(parsed.get("operations"), list) else []
            applied = self.memory.apply_memory_operations(
                ops,
                current_room_id=room_id,
                current_user_id=trigger_user_id,
                default_updated_by=trigger_user_name or "auto",
            )
            self.memory.mark_messages_consolidated([m["event_id"] for m in unconsolidated])
            changed = [x for x in applied if x.get("status") in ("created", "updated", "deleted", "capacity_exceeded")]
            if changed or sid:
                logger.info(
                    "on_consolidate [%s/%s] summary=S#%s 写入=%s",
                    rname,
                    trigger_reason,
                    sid or "-",
                    [(c.get("scope"), c.get("key"), c.get("status")) for c in changed],
                )
            return applied
        except Exception as e:
            logger.warning("on_consolidate [%s/%s] 失败: %s", rname, trigger_reason, e)
            return []

    # ---------- Prompt 拼装（稳定前缀保缓存 + 动态召回放后面） ----------

    def _llm_enabled(self) -> bool:
        return bool(AI_BASE_URL and AI_API_KEY and AI_MODEL)

    def _llm_endpoint(self) -> str:
        url = AI_BASE_URL
        if not url.endswith("/chat/completions"):
            url = url.rstrip("/") + "/chat/completions"
        return url

    def _build_system_prompt(
        self,
        room_id: str,
        user_id: str,
        user_name: str,
        recalled: dict[str, Any],
        with_tools: bool,
    ) -> str:
        # ---- 稳定前缀区（利于 Prompt Cache 命中） ----
        parts = [AI_SYSTEM_PROMPT]

        pinned = recalled.get("pinned_rules") or []
        if pinned:
            rule_lines = [f"- [{m['scope']}] {m['key']}: {m['value']}" for m in pinned]
            parts.append("[常驻硬性规则]\n" + "\n".join(rule_lines))

        if with_tools:
            parts.append(
                "[按需深度记忆工具]\n"
                "下方已自动召回核心长期记忆与历史对话摘要地图。仅当需要查更早细节、其它房间/未列出群友、"
                "事实变更历史，或当场立即修改事实时，按需调用 memory_search / memory_expand / memory_get / memory_upsert / memory_delete / memory_history。"
            )

        # ---- 动态每轮区（放在前缀之后） ----
        rname = self.room_name(room_id)
        now_str = time.strftime("%Y-%m-%d %H:%M", time.localtime())
        parts.append(f"[当前环境] 时间: {now_str} | 房间: {rname} (id={room_id}) | 发言人: {user_name} (id={user_id})")

        mapping = [
            ("global_facts", "相关全局基本事实"),
            ("room_memories", "本房间长期记忆"),
            ("speaker_memories", "当前发言人记忆"),
            ("mentioned_user_memories", "提及/活跃群友记忆"),
        ]
        for field, title in mapping:
            items = recalled.get(field) or []
            if not items:
                continue
            lines = []
            for m in items:
                prefix = f"[{m['owner']}] " if field == "mentioned_user_memories" else ""
                kind_tag = f"({m['kind']})" if m.get("kind") and m["kind"] != "fact" else ""
                src_tag = "[推测]" if m.get("source_type") == "inferred" else ""
                lines.append(f"- {prefix}{kind_tag}{src_tag}{m['key']}: {m['value']} ({m['updated_at_iso']})")
            parts.append(f"[{title}]\n" + "\n".join(lines))

        summary_map = recalled.get("summary_map") or []
        if summary_map:
            s_lines = [
                f"- [S#{s['summary_id']} | {s['time_range']} | {s['msg_count']}条] {s['summary']}"
                for s in summary_map
            ]
            parts.append("[历史对话回溯地图（需要细节时调用 memory_expand(summary_id) 钻回原文）]\n" + "\n".join(s_lines))

        if with_tools:
            l0 = self.memory.build_l0_index(room_id, user_id)
            parts.append(
                f"[键名目录] 全局={l0['global_fact_keys'] or '[]'} | "
                f"本房间={l0['room_memory_keys'] or '[]'} | "
                f"发言人={l0['speaker_memory_keys'] or '[]'}"
            )

        return "\n\n".join(parts)

    def _build_recent_messages_block(self, recent: list[dict[str, Any]], current_event_id: str) -> str:
        lines = []
        for m in recent:
            if m["event_id"] == current_event_id:
                continue
            ts_str = time.strftime("%H:%M", time.localtime(m["created_at"]))
            role_tag = "(我)" if m["is_bot"] else ""
            lines.append(f"[{ts_str}] {m['actor_name']}{role_tag}: {m['body']}")
        return "\n".join(lines)

    def _post_chat_completions(self, payload: dict[str, Any]) -> requests.Response:
        return requests.post(
            self._llm_endpoint(),
            json=payload,
            headers={"Authorization": f"Bearer {AI_API_KEY}", "Content-Type": "application/json"},
            timeout=60,
        )

    def _ask_llm(
        self,
        room_id: str,
        user_id: str,
        user_name: str,
        text: str,
        event_id: str,
    ) -> str:
        recent = self.memory.get_recent_messages(room_id, limit=RECENT_CONTEXT_LIMIT)
        recalled = self.on_recall(room_id, user_id, text, recent)

        recent_block = self._build_recent_messages_block(recent, event_id)
        user_content = f"{user_name}: {text}"
        if recent_block:
            user_content = f"【本房间近期对话】\n{recent_block}\n\n【当前 @ai 消息】\n{user_name}: {text}"

        use_tools = self._tools_supported
        messages: list[dict[str, Any]] = [
            {
                "role": "system",
                "content": self._build_system_prompt(
                    room_id, user_id, user_name, recalled=recalled, with_tools=use_tools
                ),
            },
            {"role": "user", "content": user_content},
        ]

        for _round in range(MAX_TOOL_ROUNDS + 1):
            payload: dict[str, Any] = {
                "model": AI_MODEL,
                "messages": messages,
                "temperature": LLM_TEMPERATURE,
                "max_tokens": LLM_MAX_TOKENS,
            }
            if use_tools and _round < MAX_TOOL_ROUNDS:
                payload["tools"] = MEMORY_TOOLS
                payload["tool_choice"] = "auto"

            r = self._post_chat_completions(payload)
            if r.status_code in (400, 422) and use_tools:
                logger.warning("LLM 端点不支持 tools (HTTP %s)，保留主动召回并降级为无工具模式", r.status_code)
                self._tools_supported = False
                use_tools = False
                messages[0]["content"] = self._build_system_prompt(
                    room_id, user_id, user_name, recalled=recalled, with_tools=False
                )
                continue
            r.raise_for_status()
            data = r.json()
            choice = (data.get("choices") or [{}])[0]
            msg = choice.get("message") or {}
            tool_calls = msg.get("tool_calls") or []

            if not tool_calls:
                return (msg.get("content") or "").strip()

            messages.append(msg)
            for tc in tool_calls:
                fn = tc.get("function") or {}
                fn_name = fn.get("name") or ""
                raw_args = fn.get("arguments") or "{}"
                try:
                    parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                except json.JSONDecodeError:
                    parsed_args = {}
                result = dispatch_memory_tool(
                    self.memory,
                    fn_name,
                    parsed_args,
                    current_room_id=room_id,
                    current_user_id=user_id,
                    current_user_name=user_name,
                )
                logger.info("按需深度工具 %s(%s) -> %s", fn_name, str(parsed_args)[:100], str(result)[:120])
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.get("id") or fn_name,
                        "content": json.dumps(result, ensure_ascii=False),
                    }
                )

        return ""

    def compose(self, room_id: str, user_id: str, user_name: str, text: str, event_id: str) -> str:
        text = (text or "").strip()
        if self._llm_enabled():
            try:
                answer = self._ask_llm(
                    room_id, user_id, user_name, text or "（只 @ 了我一下，没有正文）", event_id
                )
                if answer.strip():
                    return answer.strip()
            except Exception as e:
                logger.warning("LLM 失败，回退模板: %s", e)
        if not text:
            return REPLY_FIXED
        if REPLY_TEMPLATE:
            return REPLY_TEMPLATE.format(text=text, user=user_name)
        return REPLY_FIXED

    # ---------- 限速 ----------

    def allow_out(self) -> bool:
        with self._out_lock:
            now = time.time()
            while self.out_times and now - self.out_times[0] > 60:
                self.out_times.popleft()
            if len(self.out_times) >= MAX_OUT_PER_MIN:
                logger.warning("触发限速(%s/分钟)，跳过这条", MAX_OUT_PER_MIN)
                return False
            self.out_times.append(now)
            return True

    # ---------- 意图闸门（非 @ai 消息的确定性 LLM 预判） ----------

    def judge_intent(self, room_id: str, user_name: str, body: str) -> dict[str, Any]:
        """确定性判定一条非 @ai 消息是否在找 ai。返回 {is_seeking_ai, confidence, reason}。"""
        empty = {"is_seeking_ai": False, "confidence": 0.0, "reason": "error"}
        if not self._llm_enabled():
            return empty
        model = INTENT_MODEL or AI_MODEL
        recent = self.memory.get_recent_messages(room_id, limit=RECENT_CONTEXT_LIMIT)
        recent_block = self._build_recent_messages_block(recent, "")
        user_content = f"【说话人】{user_name}\n【消息】{body}"
        if recent_block:
            user_content = f"【本房间近期对话】\n{recent_block}\n\n{user_content}"
        payload: dict[str, Any] = {
            "model": model,
            "messages": [
                {"role": "system", "content": INTENT_SYSTEM_PROMPT},
                {"role": "user", "content": user_content},
            ],
            "temperature": 0,
            "max_tokens": INTENT_MAX_TOKENS,
        }
        try:
            r = self._post_chat_completions(payload)
            r.raise_for_status()
            parsed = _extract_json_object(
                ((r.json().get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            )
            return {
                "is_seeking_ai": bool(parsed.get("is_seeking_ai")),
                "confidence": float(parsed.get("confidence") or 0.0),
                "reason": str(parsed.get("reason") or ""),
            }
        except Exception as e:
            logger.warning("意图判定失败 [%s]: %s", self.room_name(room_id), e)
            return empty

    # ---------- 处理一条消息 ----------

    def handle_event(self, room_id: str, event: dict, users: dict) -> None:
        actor, user_name, body = self._record_event_into_memory(room_id, event, users, consolidated=False)
        if not body:
            return
        if room_id in NO_RESPONSE_ROOMS:
            return
        if SKIP_SELF and actor == self.self_id:
            return

        if not MENTION_RE or not MENTION_RE.search(body):
            # 非显式 @ai：先攒记忆，再走意图闸门（LLM 确定性判定是否在找 ai）
            if CONSOLIDATE_EVERY_N > 0 and self.memory.count_unconsolidated_messages(room_id) >= CONSOLIDATE_EVERY_N:
                self.schedule_consolidate(room_id, trigger_reason="batch", trigger_user_id=actor, trigger_user_name=user_name)
            if INTENT_GATE:
                self._dispatch_room_task(room_id, self._intent_gate_check, room_id, event, actor, user_name, body)
            return

        clean_text = MENTION_RE.sub("", body, count=1).strip()
        self._dispatch_room_task(room_id, self._send_reply, room_id, event, actor, user_name, clean_text)

    def _get_room_lock(self, room_id: str) -> threading.Lock:
        with self._room_locks_guard:
            lock = self._room_locks.get(room_id)
            if lock is None:
                lock = threading.Lock()
                self._room_locks[room_id] = lock
            return lock

    def _dispatch_room_task(self, room_id: str, fn: Any, *args: Any) -> None:
        """按房间串行、跨房间并行执行回复/意图判定，避免单房间阻塞全部轮询。"""
        def _runner() -> None:
            lock = self._get_room_lock(room_id)
            with lock:
                try:
                    fn(*args)
                except Exception as e:
                    logger.exception("房间任务异常 [%s]: %s", self.room_name(room_id), e)

        if self._async_reply:
            self._reply_pool.submit(_runner)
        else:
            _runner()

    def _send_reply(self, room_id: str, event: dict, actor: str, user_name: str, text: str) -> None:
        """生成并发出一条回复（@ai 显式触发与意图闸门共用），含持久化幂等占坑与口癖兜底清洗。"""
        eid = event.get("id", "")
        if eid and not self.memory.claim_reply_event(eid, room_id):
            logger.info("事件已回复过，跳过重复发送 [%s] eid=%s", self.room_name(room_id), eid)
            return
        reply = _sanitize_reply(self.compose(room_id, actor, user_name, text, eid))[:MAX_REPLY_CHARS]
        if not reply:
            self.memory.release_reply_event(eid)
            return
        if not self.allow_out():
            self.memory.release_reply_event(eid)
            return
        try:
            resp = self.client.send(room_id, reply, eid if REPLY_MODE == "thread" else "")
            sent_id = (
                (resp.get("event") or {}).get("id")
                or (resp.get("message") or {}).get("id")
                or f"bot:{room_id}:{int(time.time() * 1000)}"
            )
            self.memory.record_message(
                event_id=sent_id,
                room_id=room_id,
                room_name=self.room_name(room_id),
                actor_id=self.self_id or "bot",
                actor_name=self.self_login or "ai",
                body=reply,
                is_bot=True,
                consolidated=False,
            )
            logger.info("回复 [%s] @%s: %s", self.room_name(room_id), user_name, reply[:80])
            self.schedule_consolidate(room_id, trigger_reason="post_reply", trigger_user_id=actor, trigger_user_name=user_name)
        except Exception as e:
            logger.warning("发送失败 [%s]: %s", self.room_name(room_id), e)

    def _intent_gate_check(self, room_id: str, event: dict, actor: str, user_name: str, body: str) -> None:
        """对非 @ai 消息做确定性意图判定，命中则回复。仅用一个时间冷却防抖（默认 1 分钟一次）。"""
        now = time.time()
        last = self._intent_last_ts.get(room_id, 0.0)
        if INTENT_COOLDOWN_SEC > 0 and now - last < INTENT_COOLDOWN_SEC:
            return
        self._intent_last_ts[room_id] = now
        verdict = self.judge_intent(room_id, user_name, body)
        if verdict["is_seeking_ai"] and verdict["confidence"] >= INTENT_CONF_THRESHOLD:
            logger.info(
                "意图闸门命中 [%s] @%s conf=%.2f %s",
                self.room_name(room_id), user_name, verdict["confidence"], verdict["reason"][:40],
            )
            self._send_reply(room_id, event, actor, user_name, body)

    # ---------- 主循环 ----------

    def sweep(self) -> None:
        total = 0
        for rid in list(self.rooms):
            if self.stop:
                return
            self.client.refresh_if_needed()
            try:
                page = self.client.page_events(rid, 20)
            except Exception as e:
                logger.debug("拉事件失败 [%s]: %s", self.room_name(rid), e)
                time.sleep(0.2)
                continue
            users = (page.get("includes") or {}).get("users") or {}
            events = list(page.get("events") or [])
            events.sort(key=_parse_event_ts)
            for ev in events:
                eid = ev.get("id", "")
                if not eid or eid in self.seen.setdefault(rid, SeenSet()):
                    continue
                self.seen[rid].add(eid)
                total += 1
                self.handle_event(rid, ev, users)
            time.sleep(0.15)
        logger.debug("sweep done, %s new event(s)", total)

    def _acquire_instance_lock(self, lock_path: str | None = None) -> None:
        """单实例文件锁：防止同机误启动两个 chatto-ai-bot 进程导致双发。"""
        if fcntl is None:
            return
        path = lock_path or f"{self.memory.db_path}.lock"
        fh = open(path, "a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            fh.close()
            raise SystemExit(f"已有另一个 chatto-ai-bot 实例正在运行（锁文件: {path}），退出防双发")
        fh.seek(0)
        fh.truncate()
        fh.write(f"{os.getpid()}\n")
        fh.flush()
        self._lock_fh = fh

    def _release_instance_lock(self) -> None:
        if self._lock_fh is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
                self._lock_fh.close()
            except OSError:
                pass
            self._lock_fh = None

    def run(self) -> None:
        self._acquire_instance_lock()
        logger.info("登录身份: %s (%s)", self.self_login or "?", self.self_id or "?")
        if not MENTION_RE:
            raise SystemExit("MENTION_NAMES 为空，没有可响应的提及名")
        logger.info(
            "提及名: %s；房间范围: %s；记忆库: %s (cap=%s, tools=%s, auto_consolidate=%s, every_n=%s, interval=%ss)",
            ", ".join(MENTION_NAMES),
            "全部" if not ROOM_FILTER else f"{len(ROOM_FILTER)} 个指定房间",
            MEMORY_DB_PATH,
            MEMORY_SCOPE_CAP,
            "开启" if self._tools_supported else "降级",
            "开启" if ENABLE_AUTO_CONSOLIDATE else "关闭",
            CONSOLIDATE_EVERY_N,
            int(CONSOLIDATE_MIN_INTERVAL_SEC),
        )
        embed_status = (
            f"开启({self.memory.embedder.model})"
            if (self.memory.embedder and not self.memory.embedder.disabled)
            else "未配置(词法检索)"
        )
        logger.info(
            "回复方式: %s；LLM: %s；向量检索: %s；意图闸门: %s",
            REPLY_MODE,
            "开启" if self._llm_enabled() else "关闭(模板)",
            embed_status,
            (
                f"开启(thr={INTENT_CONF_THRESHOLD}, 冷却={INTENT_COOLDOWN_SEC}s, model={INTENT_MODEL or AI_MODEL})"
                if INTENT_GATE
                else "关闭(仅@ai触发)"
            ),
        )
        self.refresh_rooms()
        if not self.rooms:
            raise SystemExit("账号不在任何房间里")
        try:
            while not self.stop:
                try:
                    if time.time() - self.last_presence >= PRESENCE_INTERVAL:
                        try:
                            self.client.presence()
                            self.last_presence = time.time()
                        except Exception as e:
                            logger.warning("presence 失败: %s", e)
                    if time.time() - self.last_room_refresh >= ROOM_LIST_INTERVAL:
                        self.refresh_rooms()
                    self.sweep()
                except Exception as e:
                    logger.exception("主循环异常（继续）: %s", e)
                for _ in range(int(SWEEP_INTERVAL * 10)):
                    if self.stop:
                        break
                    time.sleep(0.1)
        finally:
            self._reply_pool.shutdown(wait=True)
            self._consolidate_pool.shutdown(wait=True)
            self.memory.close()
            self._release_instance_lock()
        logger.info("退出")


def _on_signal(signum, _frame) -> None:
    logger.info("收到信号 %s，准备退出", signum)
    _bot.stop = True


if __name__ == "__main__":
    if "--check" in sys.argv:
        c = Chatto()
        rooms = c.list_rooms()
        print(f"login OK: {c.user.get('login')} ({c.user.get('id')}), rooms={len(rooms)}")
        for item in rooms:
            room = item.get("room") or {}
            print(f"  {room.get('id')}  {room.get('kind','').replace('ROOM_KIND_','')}  {room.get('name') or ''}")
        sys.exit(0)
    _bot = Bot()
    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)
    _bot.run()