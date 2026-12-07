#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chatto-ai-bot — 在 Chatto 的所有房间里响应 @ai 的极简 bot。

登录与收发协议完全参照 cloudcone 上运行的 ehentai_gallery_bot.py（同一套
Connect JSON over HTTP，不用 chatto-bot 的 protobuf/websocket 实时流）：

    POST {INSTANCE}/auth/login                                  → token + user{id,login}
    POST {INSTANCE}/api/connect/{service}/{method}              (Connect JSON over HTTP)
    POST {INSTANCE}/api/connect/chatto.api.v1.RoomDirectoryService/ListRooms
    POST {INSTANCE}/api/connect/chatto.api.v1.RoomService/GetRoomEvents
    POST {INSTANCE}/api/connect/chatto.api.v1.MessageService/CreateMessage
    POST {INSTANCE}/api/connect/chatto.api.v1.MyAccountService/RefreshPresence

行为：
  - 轮询账号所在的全部房间（频道 + 私聊），发现「@ai …」就回一句；
  - 默认直接回复到房间（REPLY_MODE=room，2026-10-24 用户指定）；可改 thread 挂楼；
  - 没配 LLM 时用模板/固定话术（能回话就行）；配了 OpenAI 兼容端点则走 LLM；
  - 自己发的消息不触发；启动时把历史消息标记为已读，不回复旧消息。

环境变量见 .env.example。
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

import requests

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
    except OSError as e:  # 读不到就按环境变量走
        logging.getLogger(__name__).warning("读取 .env 失败: %s", e)


_load_dotenv()

INSTANCE = os.environ.get("CHATTO_INSTANCE", "https://chatto.moonchan.xyz").rstrip("/")
EMAIL = os.environ.get("CHATTO_EMAIL", "")
PASSWORD = os.environ.get("CHATTO_PASSWORD", "")
TOKEN_OVERRIDE = os.environ.get("CHATTO_TOKEN", "")

# 只盯这些房间（逗号分隔，留空 = 全部房间）
ROOM_FILTER = [x.strip() for x in os.environ.get("ROOM_IDS", "").split(",") if x.strip()]

# 提及名：默认 ai；可加多个（@ai / @AIbot …）
MENTION_NAMES = [x.strip() for x in os.environ.get("MENTION_NAMES", "ai").split(",") if x.strip()]
# 回复位置：room（默认，直接发房间，2026-10-24 用户指定）或 thread（挂在被@那条消息的楼里）
REPLY_MODE = os.environ.get("REPLY_MODE", "room").strip().lower()
# 模板：{text} = 去掉 @ 后的话，{user} = 发话人昵称；留空则用 REPLY_FIXED
REPLY_TEMPLATE = os.environ.get("REPLY_TEMPLATE", "收到：{text}")
REPLY_FIXED = os.environ.get("REPLY_FIXED", "在，有事说。")
MAX_REPLY_CHARS = int(os.environ.get("MAX_REPLY_CHARS", "500"))
SKIP_SELF = os.environ.get("SKIP_SELF", "1") == "1"

SWEEP_INTERVAL = float(os.environ.get("SWEEP_INTERVAL", "10"))     # 一轮全房间之间的间隔
ROOM_LIST_INTERVAL = float(os.environ.get("ROOM_LIST_INTERVAL", "300"))  # 房间列表刷新
PRESENCE_INTERVAL = float(os.environ.get("PRESENCE_INTERVAL", "30"))
MAX_OUT_PER_MIN = int(os.environ.get("MAX_OUT_PER_MIN", "20"))

# 可选 LLM（OpenAI 兼容 /chat/completions）；不配就用模板
AI_BASE_URL = os.environ.get("AI_BASE_URL", "").rstrip("/")
AI_API_KEY = os.environ.get("AI_API_KEY", "")
AI_MODEL = os.environ.get("AI_MODEL", "")
AI_SYSTEM_PROMPT = os.environ.get(
    "AI_SYSTEM_PROMPT",
    "你是群聊里的 AI 群友，回答要短，一两句话，不要客服腔、不要总结、不要列表。",
)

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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("chatto_ai_bot")


class Chatto:
    """Connect JSON over HTTP 客户端（与 ehentai_gallery_bot.py 同款）。"""

    _REFRESH_MARGIN = 60

    def __init__(self) -> None:
        self.http = requests.Session()
        self.http.trust_env = False  # 直连 chatto，不走系统代理
        self.token = ""
        self.expires_in = 900
        self.issued = 0.0
        self.user = {}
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
        except Exception as e:  # 保留旧 token 继续试，401 兜底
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
    """有界去重集合（防止房间消息涨到无限大）。"""

    def __init__(self, cap: int = SEEN_CAP) -> None:
        self.cap = cap
        self.order = deque()
        self.items = set()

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
    def __init__(self) -> None:
        self.client = Chatto()
        self.self_id = (self.client.user or {}).get("id", "")
        self.self_login = (self.client.user or {}).get("login", "")
        self.rooms = {}       # room_id -> room dict
        self.seen = {}        # room_id -> SeenSet
        self.last_presence = 0.0
        self.last_room_refresh = 0.0
        self.out_times = deque()  # 最近回复时间戳（限速）
        self.stop = False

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
            if rid not in self.rooms:
                self.rooms[rid] = room
                self.seen[rid] = SeenSet()
                self._bootstrap_room(rid)
                changed += 1
        self.last_room_refresh = time.time()
        if changed:
            logger.info("新房间 %s 个，当前监视 %s 个房间", changed, len(self.rooms))

    def _bootstrap_room(self, room_id: str) -> None:
        """把房间现有消息标记为已读，避免重启后回复历史消息。"""
        try:
            page = self.client.page_events(room_id, 20)
        except Exception as e:
            logger.warning("初始化房间 %s 失败: %s", room_id, e)
            return
        for ev in page.get("events") or []:
            if ev.get("messagePosted"):
                self.seen[room_id].add(ev.get("id", ""))

    def room_name(self, room_id: str) -> str:
        room = self.rooms.get(room_id) or {}
        return room.get("name") or room.get("kind", "?")

    # ---------- 回复内容 ----------

    def _llm_enabled(self) -> bool:
        return bool(AI_BASE_URL and AI_API_KEY and AI_MODEL)

    def _ask_llm(self, user_name: str, text: str) -> str:
        url = AI_BASE_URL
        if not url.endswith("/chat/completions"):
            url = url.rstrip("/") + "/chat/completions"
        r = requests.post(
            url,
            json={
                "model": AI_MODEL,
                "messages": [
                    {"role": "system", "content": AI_SYSTEM_PROMPT},
                    {"role": "user", "content": f"{user_name}: {text}"},
                ],
                "temperature": 0.8,
                "max_tokens": 300,
            },
            headers={"Authorization": f"Bearer {AI_API_KEY}", "Content-Type": "application/json"},
            timeout=60,
        )
        r.raise_for_status()
        data = r.json()
        return ((data.get("choices") or [{}])[0].get("message") or {}).get("content", "") or ""

    def compose(self, user_name: str, text: str) -> str:
        text = (text or "").strip()
        if self._llm_enabled():
            try:
                answer = self._ask_llm(user_name, text or "（只 @ 了我一下，没有正文）")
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
        msg = (event.get("messagePosted") or {}).get("message") or {}
        if not msg:
            return
        actor = msg.get("actorId", "")
        if SKIP_SELF and actor == self.self_id:
            return
        body = msg.get("body") or ""
        if not MENTION_RE or not MENTION_RE.search(body):
            return
        text = MENTION_RE.sub("", body, count=1).strip()
        user = users.get(actor) or {}
        user_name = user.get("displayName") or user.get("login") or actor[:6] or "?"
        reply = self.compose(user_name, text)[:MAX_REPLY_CHARS]
        if not reply:
            return
        if not self.allow_out():
            return
        try:
            self.client.send(room_id, reply, event.get("id", "") if REPLY_MODE == "thread" else "")
            logger.info("回复 [%s] @%s: %s", self.room_name(room_id), user_name, reply[:80])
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
            for ev in page.get("events") or []:
                eid = ev.get("id", "")
                if not eid or eid in self.seen.setdefault(rid, SeenSet()):
                    continue
                self.seen[rid].add(eid)
                total += 1
                self.handle_event(rid, ev, users)
            time.sleep(0.15)  # 房间之间轻微间隔，别打爆服务器
        logger.debug("sweep done, %s new event(s)", total)

    def run(self) -> None:
        logger.info("登录身份: %s (%s)", self.self_login or "?", self.self_id or "?")
        if not MENTION_RE:
            raise SystemExit("MENTION_NAMES 为空，没有可响应的提及名")
        logger.info("提及名: %s；房间范围: %s", ", ".join(MENTION_NAMES),
                    "全部" if not ROOM_FILTER else f"{len(ROOM_FILTER)} 个指定房间")
        logger.info("回复方式: %s；LLM: %s", REPLY_MODE, "开启" if self._llm_enabled() else "关闭(模板)")
        self.refresh_rooms()
        if not self.rooms:
            raise SystemExit("账号不在任何房间里")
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
