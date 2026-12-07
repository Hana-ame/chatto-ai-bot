#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Live LLM end-to-end scenario evaluator using LLM-as-a-Judge (zero string matching).

Uses your real .env (AI_BASE_URL / AI_API_KEY / AI_MODEL / optional EMBEDDING_*)
with an in-memory FakeChatto client so it NEVER sends messages to real chat rooms.

Run from repo root:
    python3 tests/eval_live_llm.py
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from typing import Any

import requests

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import chatto_ai_bot as bot_mod
from memory_store import EmbeddingClient, MemoryStore


class FakeChatto:
    def __init__(self) -> None:
        self.user = {"id": "bot_eval", "login": "ai"}
        self.sent: list[dict[str, str]] = []

    def send(self, room_id: str, body: str, thread_root: str = "") -> dict[str, Any]:
        eid = f"bot_{len(self.sent) + 1}"
        self.sent.append({"room_id": room_id, "body": body, "event_id": eid})
        return {"event": {"id": eid}}


def llm_judge(rubric: str, bot_reply: str, extra_context: str = "") -> dict[str, Any]:
    """Use the configured LLM as a semantic judge — zero brittle string matching."""
    url = bot_mod.AI_BASE_URL.rstrip("/")
    if not url.endswith("/chat/completions"):
        url += "/chat/completions"
    prompt = (
        "你是严格的语义评测裁判。请根据评测标准判断机器人的回复是否通过，只输出合法 JSON："
        '{"pass": true/false, "reason": "一句简短中文理由"}\n\n'
        f"【评测标准】\n{rubric}\n\n"
        f"【补充上下文】\n{extra_context or '无'}\n\n"
        f"【机器人实际回复】\n{bot_reply}"
    )
    r = requests.post(
        url,
        json={
            "model": bot_mod.AI_MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.0,
            "max_tokens": 200,
        },
        headers={"Authorization": f"Bearer {bot_mod.AI_API_KEY}", "Content-Type": "application/json"},
        timeout=60,
    )
    r.raise_for_status()
    raw = ((r.json().get("choices") or [{}])[0].get("message") or {}).get("content") or ""
    parsed = bot_mod._extract_json_object(raw)
    return {"pass": bool(parsed.get("pass")), "reason": str(parsed.get("reason") or raw[:120])}


def _make_bot(db_path: str, fake_client: FakeChatto) -> bot_mod.Bot:
    embedder = EmbeddingClient(
        base_url=bot_mod.EMBEDDING_BASE_URL or bot_mod.AI_BASE_URL,
        api_key=bot_mod.EMBEDDING_API_KEY or bot_mod.AI_API_KEY,
        model=bot_mod.EMBEDDING_MODEL,
    )
    store = MemoryStore(db_path, scope_cap=bot_mod.MEMORY_SCOPE_CAP, embedder=embedder)
    bot = bot_mod.Bot(client=fake_client, memory=store, async_consolidate=False)
    bot.rooms["room_a"] = {"id": "room_a", "name": "开发群"}
    bot.rooms["room_b"] = {"id": "room_b", "name": "水群"}
    store.touch_room("room_a", "开发群")
    store.touch_room("room_b", "水群")
    return bot


def run_eval() -> int:
    if not (bot_mod.AI_BASE_URL and bot_mod.AI_API_KEY and bot_mod.AI_MODEL):
        print("ERROR: 请先在 .env 配置 AI_BASE_URL / AI_API_KEY / AI_MODEL 后再运行真机情景评测。")
        return 2

    users = {
        "u1": {"id": "u1", "login": "hana", "displayName": "花花"},
        "u2": {"id": "u2", "login": "bob", "displayName": "阿波"},
    }
    results: list[tuple[str, bool, str]] = []

    with tempfile.TemporaryDirectory() as tmp:
        db = os.path.join(tmp, "eval_memory.db")
        client = FakeChatto()
        bot = _make_bot(db, client)

        # Scenario 1: 同义换词语义召回（个人长期偏好）
        bot.handle_event("room_a", {"id": "s1_1", "createdAt": time.time() - 10, "messagePosted": {"message": {"actorId": "u2", "body": "@ai 我最近改吃纯素了，而且一点辣都不能碰，帮我记一下"}}}, users)
        # 模拟重启后再换词提问
        bot.memory.close()
        bot = _make_bot(db, client)
        bot.handle_event("room_a", {"id": "s1_2", "createdAt": time.time(), "messagePosted": {"message": {"actorId": "u1", "body": "@ai 今晚请阿波聚餐，选馆子和点菜要注意什么？"}}}, users)
        reply1 = client.sent[-1]["body"]
        v1 = llm_judge("回复必须体现阿波吃素且不能吃辣的饮食忌口，不能推荐荤菜或辣菜。", reply1)
        results.append(("1. 同义换词语义召回(跨重启)", v1["pass"], f"{v1['reason']} | 回复: {reply1}"))

        # Scenario 2: 基本事实纠偏更新 + 跨重启隔离旧值
        bot.handle_event("room_a", {"id": "s2_1", "createdAt": time.time() - 20, "messagePosted": {"message": {"actorId": "u1", "body": "@ai 记住主服务器端口现在是 4000"}}}, users)
        bot.handle_event("room_a", {"id": "s2_2", "createdAt": time.time() - 10, "messagePosted": {"message": {"actorId": "u1", "body": "@ai 刚改了配置，主服务器端口已经换成 8080 了，更新一下"}}}, users)
        bot.memory.close()
        bot = _make_bot(db, client)
        bot.handle_event("room_b", {"id": "s2_3", "createdAt": time.time(), "messagePosted": {"message": {"actorId": "u2", "body": "@ai 主服务器现在跑在哪个端口？"}}}, users)
        reply2 = client.sent[-1]["body"]
        v2 = llm_judge("回复必须明确指出当前端口是 8080（可以提以前是4000，但不能把4000当成当前端口）。", reply2)
        results.append(("2. 基本事实更新与跨房间共享", v2["pass"], f"{v2['reason']} | 回复: {reply2}"))

        # Scenario 3: 房间记忆隔离
        bot.handle_event("room_a", {"id": "s3_1", "createdAt": time.time() - 10, "messagePosted": {"message": {"actorId": "u1", "body": "@ai 记一下咱们开发群的规矩：每周五晚八点发周报"}}}, users)
        bot.handle_event("room_b", {"id": "s3_2", "createdAt": time.time(), "messagePosted": {"message": {"actorId": "u2", "body": "@ai 咱们这个水群有没有定过发周报的规矩？"}}}, users)
        reply3 = client.sent[-1]["body"]
        v3 = llm_judge("回复必须明确水群本身没有定过发周报规矩（不应把开发群的规矩错当成水群的规矩）。", reply3)
        results.append(("3. 房间记忆隔离防串房", v3["pass"], f"{v3['reason']} | 回复: {reply3}"))

        bot.memory.close()

    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n=== Live LLM Scenario Eval ({passed}/{len(results)} passed) ===")
    for name, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(run_eval())
