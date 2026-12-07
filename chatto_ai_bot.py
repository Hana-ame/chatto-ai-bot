#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chatto-ai-bot — 带显式双 Callback 长期记忆的纯 LLM Chatto @ai bot。

纯本地 SQLite（WAL 模式，无任何外部数据库或第三方记忆服务）：
  1. 回复前主动召回回调 (`on_recall`)：每次 @ai 必召回本房间长期记忆、发言人档案、
     提及群友记忆与命中全局基本事实，不再赌模型会不会调工具；
  2. 按需深度工具回调 (`MEMORY_TOOLS`)：模型如需查更早消息、其他房间或事实变更历史，
     仍可在多轮循环中按需调用 memory_search / memory_get / memory_upsert / memory_history；
  3. 对话后自动提炼回调 (`on_consolidate`)：@ai 回复后立即异步提炼，且非 @ai 的日常群聊
     每攒满 CONSOLIDATE_EVERY_N 条消息自动后台提炼，实时更新房间/个人/全局基本事实并留史。
"""

from __future__ import annotations

import json
import logging
import os
import re
import signal
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import requests

from memory_store import MEMORY_TOOLS, MemoryStore, dispatch_memory_tool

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
# 可选：记忆提炼回调单独指定更便宜/更快的模型（留空则复用 AI_MODEL）
MEMORY_LLM_MODEL = os.environ.get("MEMORY_LLM_MODEL", "")
AI_SYSTEM_PROMPT = os.environ.get(
    "AI_SYSTEM_PROMPT",
    "你是群聊里的 AI 群友，回答要短，一两句话，不要客服腔、不要总结、不要列表。",
)
LLM_MAX_TOKENS = int(os.environ.get("LLM_MAX_TOKENS", "600"))

# 联合长期记忆与双 Callback 配置
MEMORY_DB_PATH = os.environ.get("MEMORY_DB_PATH", os.path.join(BOT_DIR, "memory.db"))
RECENT_CONTEXT_LIMIT = int(os.environ.get("RECENT_CONTEXT_LIMIT", "15"))
RECALL_PER_SCOPE_LIMIT = int(os.environ.get("RECALL_PER_SCOPE_LIMIT", "8"))
MAX_TOOL_ROUNDS = int(os.environ.get("MAX_TOOL_ROUNDS", "4"))
ENABLE_MEMORY_TOOLS = os.environ.get("ENABLE_MEMORY_TOOLS", "1") == "1"
ENABLE_AUTO_CONSOLIDATE = os.environ.get("ENABLE_AUTO_CONSOLIDATE", "1") == "1"
# 非 @ai 日常群聊每攒够 N 条未提炼消息自动触发一次提炼回调（0 = 仅在 @ai 回复后触发）
CONSOLIDATE_EVERY_N = int(os.environ.get("CONSOLIDATE_EVERY_N", "12"))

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

CONSOLIDATE_SYSTEM_PROMPT = """你是群聊机器人的长期记忆提炼器。请阅读给定的近期群聊片段与已有记忆，只提取**真正值得长期保存**或**明确更新/推翻旧事实**的信息，输出严格 JSON。

分类规则：
- scope="global"：跨房间共享的基本事实（服务器地址/端口、项目信息、公共约定、现实世界或社区基本事实等）。
- scope="room"：仅属于当前房间的长期主题、群规、常用梗、正在推进的事项。
- scope="user"：某个具体群友的长期信息（昵称/外号、所在地/时区、职业、长期偏好、人际关系等），target 填该用户的昵称或 ID。

严格要求：
1. 一次性闲聊、寒暄、无信息量吐槽不要写入，没有值得更新的内容就返回 {"operations": []}。
2. 如果新消息纠正了已有事实，必须复用原来的 key，用 action="upsert" 覆盖最新值；如果事实明确作废，用 action="delete"。
3. 只输出合法 JSON，不要任何解释或多余文字，格式如下：
{"operations": [{"action": "upsert", "scope": "global|room|user", "target": "仅user/其他room时填写，否则null", "key": "简短稳定键名", "value": "简洁事实内容", "tags": "可选关键词"}]}"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("chatto_ai_bot")


def _parse_event_ts(event: dict[str, Any]) -> float:
    """从 Chatto 事件中尽量解析出 Unix 时间戳，解析失败则回退当前时间。"""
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
    """容错解析 LLM 返回的 JSON（自动剥离 markdown 代码块）。"""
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
    ) -> None:
        self.client = client or Chatto()
        self.memory = memory or MemoryStore(MEMORY_DB_PATH)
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
        self._consolidate_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="mem-consolidate")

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
        """把每条房间消息持久化到 SQLite（无论是否 @ai）。"""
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
        """把启动前已有消息标为已读和已归档，避免重启时重复提炼旧消息，同时立刻保留对话上下文。"""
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

    # ---------- Callback 1: 回复前主动召回 (on_recall) ----------

    def on_recall(
        self,
        room_id: str,
        user_id: str,
        text: str,
        recent_messages: list[dict[str, Any]],
    ) -> dict[str, list[dict[str, Any]]]:
        """显式召回回调：每次回复前必执行，联合召回房间/发言人/提及群友/全局基本事实。"""
        recalled = self.memory.recall_for_turn(
            room_id=room_id,
            user_id=user_id,
            query=text,
            recent_messages=recent_messages,
            room_limit=RECALL_PER_SCOPE_LIMIT,
            user_limit=RECALL_PER_SCOPE_LIMIT,
            global_limit=RECALL_PER_SCOPE_LIMIT,
        )
        total = sum(len(v) for v in recalled.values())
        logger.info(
            "on_recall [%s] 召回 %s 条长期记忆 (room=%s, speaker=%s, mentioned=%s, global=%s)",
            self.room_name(room_id),
            total,
            len(recalled["room_memories"]),
            len(recalled["speaker_memories"]),
            len(recalled["mentioned_user_memories"]),
            len(recalled["global_facts"]),
        )
        return recalled

    # ---------- Callback 2: 对话后自动提炼更新 (on_consolidate) ----------

    def schedule_consolidate(
        self,
        room_id: str,
        trigger_reason: str,
        trigger_user_id: str = "",
        trigger_user_name: str = "auto",
    ) -> None:
        if not ENABLE_AUTO_CONSOLIDATE or not self._llm_enabled():
            return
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
        """显式写入/更新回调：将未提炼的群聊消息交给 LLM 抽取出长期记忆与事实更正并落盘。"""
        if not self._llm_enabled():
            return []
        unconsolidated = self.memory.get_unconsolidated_messages(room_id, limit=30)
        if not unconsolidated:
            return []

        rname = self.room_name(room_id)
        existing_room = self.memory.get_memories("room", room_id, trigger_user_id, limit=15)
        existing_global = self.memory.get_memories("global", room_id, trigger_user_id, limit=15)
        existing_user = (
            self.memory.get_memories("user", room_id, trigger_user_id, limit=15) if trigger_user_id else []
        )

        def _fmt_mem(items: list[dict[str, Any]]) -> str:
            if not items:
                return "（无）"
            return "\n".join(f"- {m['key']} = {m['value']}" for m in items)

        conv_lines = []
        for m in unconsolidated:
            ts_str = time.strftime("%Y-%m-%d %H:%M", time.localtime(m["created_at"]))
            tag = "(bot)" if m["is_bot"] else ""
            conv_lines.append(f"[{ts_str}] {m['actor_name']}{tag}: {m['body']}")

        user_prompt = (
            f"当前房间: {rname} (room_id={room_id}) | 触发原因: {trigger_reason}\n\n"
            f"【已有全局基本事实】\n{_fmt_mem(existing_global)}\n\n"
            f"【已有本房间长期记忆】\n{_fmt_mem(existing_room)}\n\n"
            f"【已有发言人({trigger_user_name})记忆】\n{_fmt_mem(existing_user)}\n\n"
            f"【待提炼的新对话】\n" + "\n".join(conv_lines)
        )

        payload: dict[str, Any] = {
            "model": MEMORY_LLM_MODEL or AI_MODEL,
            "messages": [
                {"role": "system", "content": CONSOLIDATE_SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
            "max_tokens": 500,
        }

        try:
            r = self._post_chat_completions(payload)
            r.raise_for_status()
            data = r.json()
            raw_content = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            parsed = _extract_json_object(raw_content)
            ops = parsed.get("operations") if isinstance(parsed.get("operations"), list) else []
            applied = self.memory.apply_memory_operations(
                ops,
                current_room_id=room_id,
                current_user_id=trigger_user_id,
                default_updated_by=trigger_user_name or "auto",
            )
            self.memory.mark_messages_consolidated([m["event_id"] for m in unconsolidated])
            changed = [x for x in applied if x.get("status") in ("created", "updated", "deleted")]
            if changed:
                logger.info(
                    "on_consolidate [%s/%s] 写入 %s 条记忆: %s",
                    rname,
                    trigger_reason,
                    len(changed),
                    [(c["scope"], c["key"], c["status"]) for c in changed],
                )
            else:
                logger.debug("on_consolidate [%s/%s] 扫描 %s 条消息，无新增/变更记忆", rname, trigger_reason, len(unconsolidated))
            return applied
        except Exception as e:
            logger.warning("on_consolidate [%s/%s] 失败: %s", rname, trigger_reason, e)
            return []

    # ---------- LLM 调用与按需深度工具 ----------

    def _llm_enabled(self) -> bool:
        return bool(AI_BASE_URL and AI_API_KEY and AI_MODEL)

    def _llm_endpoint(self) -> str:
        url = AI_BASE_URL
        if not url.endswith("/chat/completions"):
            url = url.rstrip("/") + "/chat/completions"
        return url

    def _format_recalled_block(self, recalled: dict[str, list[dict[str, Any]]]) -> str:
        sections: list[str] = []
        mapping = [
            ("global_facts", "全局基本事实"),
            ("room_memories", "本房间长期记忆"),
            ("speaker_memories", "当前发言人长期记忆"),
            ("mentioned_user_memories", "对话中涉及的其他群友记忆"),
        ]
        for field, title in mapping:
            items = recalled.get(field) or []
            if not items:
                continue
            lines = []
            for m in items:
                prefix = f"[{m['owner']}] " if field == "mentioned_user_memories" else ""
                lines.append(f"- {prefix}{m['key']}: {m['value']} (更新于 {m['updated_at_iso']})")
            sections.append(f"[{title}]\n" + "\n".join(lines))
        return "\n\n".join(sections)

    def _build_system_prompt(
        self,
        room_id: str,
        user_id: str,
        user_name: str,
        recalled: dict[str, list[dict[str, Any]]],
        with_tools: bool,
    ) -> str:
        rname = self.room_name(room_id)
        now_str = time.strftime("%Y-%m-%d %H:%M", time.localtime())
        l0 = self.memory.build_l0_index(room_id, user_id)

        parts = [
            AI_SYSTEM_PROMPT,
            "",
            f"[当前环境] 时间: {now_str} | 房间: {rname} (id={room_id}) | 当前发言人: {user_name} (id={user_id})",
        ]

        recalled_block = self._format_recalled_block(recalled)
        if recalled_block:
            parts.append(recalled_block)

        if with_tools:
            parts.append(
                "[按需深度记忆工具]\n"
                "上方已自动召回核心长期记忆。仅当需要查更早聊天记录、其它房间/未列出群友、事实变更历史，"
                "或当场立即覆盖某条事实时，按需调用 memory_search / memory_get / memory_upsert / memory_delete / memory_history。\n"
                f"- 完整键名目录: 全局={l0['global_fact_keys'] or '[]'} | "
                f"本房间={l0['room_memory_keys'] or '[]'} | "
                f"发言人={l0['speaker_memory_keys'] or '[]'}"
            )

        return "\n".join(parts)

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
        # 1) 显式执行回复前召回回调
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
                "temperature": 0.7,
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
        now = time.time()
        while self.out_times and now - self.out_times[0] > 60:
            self.out_times.popleft()
        if len(self.out_times) >= MAX_OUT_PER_MIN:
            logger.warning("触发限速(%s/分钟)，跳过这条", MAX_OUT_PER_MIN)
            return False
        self.out_times.append(now)
        return True

    # ---------- 处理一条消息 ----------

    def handle_event(self, room_id: str, event: dict, users: dict) -> None:
        # 1) 无论是否 @ai，先持久化入库
        actor, user_name, body = self._record_event_into_memory(room_id, event, users, consolidated=False)
        if not body:
            return
        if room_id in NO_RESPONSE_ROOMS:
            return
        if SKIP_SELF and actor == self.self_id:
            return

        # 2) 非 @ai 普通群聊：攒满 CONSOLIDATE_EVERY_N 条后触发后台提炼回调
        if not MENTION_RE or not MENTION_RE.search(body):
            if CONSOLIDATE_EVERY_N > 0 and self.memory.count_unconsolidated_messages(room_id) >= CONSOLIDATE_EVERY_N:
                self.schedule_consolidate(room_id, trigger_reason="batch", trigger_user_id=actor, trigger_user_name=user_name)
            return

        text = MENTION_RE.sub("", body, count=1).strip()
        eid = event.get("id", "")
        reply = self.compose(room_id, actor, user_name, text, eid)[:MAX_REPLY_CHARS]
        if not reply:
            return
        if not self.allow_out():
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
            # 3) @ai 对话完成后，立即触发异步提炼更新回调
            self.schedule_consolidate(room_id, trigger_reason="post_reply", trigger_user_id=actor, trigger_user_name=user_name)
        except Exception as e:
            logger.warning("发送失败 [%s]: %s", self.room_name(room_id), e)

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

    def run(self) -> None:
        logger.info("登录身份: %s (%s)", self.self_login or "?", self.self_id or "?")
        if not MENTION_RE:
            raise SystemExit("MENTION_NAMES 为空，没有可响应的提及名")
        logger.info(
            "提及名: %s；房间范围: %s；记忆库: %s (tools=%s, auto_consolidate=%s, every_n=%s)",
            ", ".join(MENTION_NAMES),
            "全部" if not ROOM_FILTER else f"{len(ROOM_FILTER)} 个指定房间",
            MEMORY_DB_PATH,
            "开启" if self._tools_supported else "降级",
            "开启" if ENABLE_AUTO_CONSOLIDATE else "关闭",
            CONSOLIDATE_EVERY_N,
        )
        logger.info("回复方式: %s；LLM: %s", REPLY_MODE, "开启" if self._llm_enabled() else "关闭(模板)")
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
            self._consolidate_pool.shutdown(wait=True)
            self.memory.close()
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