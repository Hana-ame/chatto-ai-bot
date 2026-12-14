#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Zero-string-matching structural unittest suite for chatto-ai-bot.

Run from repo root:
    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import chatto_ai_bot as bot_mod
from memory_store import EmbeddingClient, MemoryStore


class _DeterministicEmbedder(EmbeddingClient):
    """Test embedder mapping semantically equivalent phrases to identical vectors with zero character overlap."""

    def __init__(self, model: str = "test-embed-v1") -> None:
        super().__init__(base_url="http://mock", api_key="k", model=model)
        self.disabled = False

    def embed(self, text: str) -> list[float] | None:
        if self.disabled:
            return None
        # Concept axis 0: food/ramen, axis 1: server/port, axis 2: travel/city
        v = [0.05, 0.05, 0.05]
        if any(w in text for w in ("拉面", "吃素", "请客", "点菜", "馆子")):
            v[0] = 0.99
        if any(w in text for w in ("port", "端口", "8080", "4000", "服务")):
            v[1] = 0.99
        if any(w in text for w in ("大阪", "东京", "搬家", "住哪")):
            v[2] = 0.99
        return v


class TestUnifiedMemoryContracts(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmp.name, "memory.db")
        self.embedder = _DeterministicEmbedder()
        self.store = MemoryStore(self.db_path, scope_cap=5, embedder=self.embedder)
        self.store.touch_room("r1", "核心群")
        self.store.touch_user("u1", login="hana", display_name="花花")
        self.store.touch_user("u2", login="bob", display_name="阿波")

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_crud_and_history_contract(self) -> None:
        r1 = self.store.upsert_memory("global", "server_port", "4000", "r1", "u1", updated_by="花花")
        r2 = self.store.upsert_memory("global", "server_port", "8080", "r1", "u2", updated_by="阿波")
        self.assertEqual((r1["status"], r2["status"]), ("created", "updated"))
        self.assertEqual((r2["old_value"], r2["value"]), ("4000", "8080"))
        self.assertTrue(r2["embedded"])

        hist = self.store.get_history("global", "server_port", "r1", "u1")
        self.assertEqual(len(hist), 2)
        self.assertEqual([(h["old_value"], h["new_value"]) for h in hist], [("4000", "8080"), (None, "4000")])

    def test_vector_semantic_recall_with_zero_lexical_overlap(self) -> None:
        # Stored value and query share ZERO overlapping characters
        self.store.upsert_memory("user", "diet", "爱吃豚骨拉面", "r1", "u1", target="阿波", kind="profile")
        self.store.upsert_memory("global", "endpoint_port", "8080", "r1", "u1", kind="fact")

        res = self.store.search_unified("请客点菜", "r1", "u1", scope="all", limit=5)
        self.assertEqual(res["retrieval_mode"], "hybrid_vector")
        self.assertGreaterEqual(len(res["memories"]), 1)
        top = res["memories"][0]
        self.assertEqual((top["scope"], top["key"]), ("user", "diet"))
        self.assertGreater(top.get("semantic_score", 0.0), 0.9)

        # Switching to a different embed_model must NOT mix incompatible vectors
        other_store = MemoryStore(self.db_path, embedder=_DeterministicEmbedder(model="other-model-v2"))
        try:
            res2 = other_store.search_unified("请客点菜", "r1", "u1", scope="all", limit=5)
            self.assertEqual(res2["memories"], [])
        finally:
            other_store.close()

    def test_ttl_and_capacity_guard(self) -> None:
        self.store.upsert_memory("global", "temp_port", "9090", "r1", "u1", kind="state", ttl_hours=0.0001)
        time.sleep(0.45)
        self.assertEqual([m["key"] for m in self.store.get_memories("global", "r1", "u1")], [])
        self.assertEqual([m["key"] for m in self.store.get_memories("global", "r1", "u1", include_expired=True)], ["temp_port"])

        for i in range(5):
            self.assertEqual(self.store.upsert_memory("room", f"k{i}", f"v{i}", "r1", "u1")["status"], "created")
        self.assertEqual(self.store.upsert_memory("room", "k_over", "x", "r1", "u1")["status"], "capacity_exceeded")
        self.assertEqual(self.store.upsert_memory("room", "k0", "v0_new", "r1", "u1")["status"], "updated")

    def test_dual_callbacks_and_expand_contract(self) -> None:
        fake_client = MagicMock()
        fake_client.user = {"id": "bot_id", "login": "ai"}
        fake_client.send.return_value = {"event": {"id": "sent_1"}}

        bot_mod.AI_BASE_URL = "http://mock-llm/v1"
        bot_mod.AI_API_KEY = "sk-test"
        bot_mod.AI_MODEL = "mock-model"
        bot_mod.CONSOLIDATE_EVERY_N = 2
        bot_mod.CONSOLIDATE_MIN_INTERVAL_SEC = 60.0

        bot = bot_mod.Bot(client=fake_client, memory=self.store, async_consolidate=False)
        bot.rooms["r1"] = {"id": "r1", "name": "核心群"}
        users = {
            "u1": {"id": "u1", "login": "hana", "displayName": "花花"},
            "u2": {"id": "u2", "login": "bob", "displayName": "阿波"},
        }

        batch_calls = {"n": 0}

        def fake_post_batch(_payload):
            batch_calls["n"] += 1
            resp = MagicMock()
            resp.status_code = 200
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "content": json.dumps({
                            "summary": "讨论了群规与成员搬家",
                            "operations": [
                                {"action": "upsert", "scope": "room", "kind": "rule", "key": "no_spam", "value": "禁止刷屏"},
                                {"action": "upsert", "scope": "user", "kind": "profile", "target": "阿波", "key": "city", "value": "大阪"},
                            ],
                        }, ensure_ascii=False),
                    }
                }]
            }
            return resp

        bot._post_chat_completions = fake_post_batch
        bot.handle_event("r1", {"id": "e1", "createdAt": time.time() - 50, "messagePosted": {"message": {"actorId": "u2", "body": "搬家了"}}}, users)
        bot.handle_event("r1", {"id": "e2", "createdAt": time.time() - 40, "messagePosted": {"message": {"actorId": "u1", "body": "定群规"}}}, users)
        self.assertEqual(batch_calls["n"], 1)

        # Throttling blocks immediate second batch
        bot.handle_event("r1", {"id": "e3", "createdAt": time.time() - 30, "messagePosted": {"message": {"actorId": "u1", "body": "m3"}}}, users)
        bot.handle_event("r1", {"id": "e4", "createdAt": time.time() - 20, "messagePosted": {"message": {"actorId": "u1", "body": "m4"}}}, users)
        self.assertEqual(batch_calls["n"], 1)

        # Verify structured on_recall contract
        recent = self.store.get_recent_messages("r1")
        recalled = bot.on_recall("r1", "u1", "阿波", recent)
        self.assertEqual([m["key"] for m in recalled["pinned_rules"]], ["no_spam"])
        self.assertEqual([m["key"] for m in recalled["mentioned_user_memories"]], ["city"])
        self.assertEqual([s["summary_id"] for s in recalled["summary_map"]], [1])

        # Verify deterministic expand returns exact original event IDs
        expanded = self.store.expand_room_summary(1)
        self.assertEqual(expanded["event_ids"], ["e1", "e2"])

    def test_tools_unsupported_fallback_contract(self) -> None:
        fake_client = MagicMock()
        fake_client.user = {"id": "bot_id", "login": "ai"}
        bot_mod.AI_BASE_URL = "http://mock-llm/v1"
        bot_mod.AI_API_KEY = "sk-test"
        bot_mod.AI_MODEL = "mock-model"

        bot = bot_mod.Bot(client=fake_client, memory=self.store, async_consolidate=False)
        bot.rooms["r1"] = {"id": "r1", "name": "核心群"}

        seen_payloads: list[dict] = []

        def fake_post(payload):
            seen_payloads.append(payload)
            resp = MagicMock()
            if len(seen_payloads) == 1:
                resp.status_code = 400
                return resp
            resp.status_code = 200
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {"choices": [{"message": {"role": "assistant", "content": "ok"}}]}
            return resp

        bot._post_chat_completions = fake_post
        bot._ask_llm("r1", "u1", "花花", "test", "ev_x")
        self.assertEqual(len(seen_payloads), 2)
        self.assertIn("tools", seen_payloads[0])
        self.assertNotIn("tools", seen_payloads[1])
        self.assertFalse(bot._tools_supported)


    def test_persistent_idempotency_and_sanitize_and_intent_budget(self) -> None:
        fake_client = MagicMock()
        fake_client.user = {"id": "bot_id", "login": "ai"}
        fake_client.send.return_value = {"event": {"id": "sent_idem_1"}}

        bot_mod.AI_BASE_URL = "http://mock-llm/v1"
        bot_mod.AI_API_KEY = "sk-test"
        bot_mod.AI_MODEL = "mock-model"

        # 1) Sanitize tics while preserving balanced parentheses
        self.assertEqual(bot_mod._sanitize_reply("彳亍，记下了（"), "行，记下了")
        self.assertEqual(bot_mod._sanitize_reply("测试（正常括号）"), "测试（正常括号）")

        # 2) Persistent replied_events prevents double-send across restarts / fresh SeenSet
        bot1 = bot_mod.Bot(client=fake_client, memory=self.store, async_consolidate=False, async_reply=False)
        bot1.rooms["r1"] = {"id": "r1", "name": "核心群"}
        bot1.compose = lambda *_a, **_kw: "彳亍，收到（"
        ev = {"id": "ev_dup_1", "createdAt": time.time(), "messagePosted": {"message": {"actorId": "u1", "body": "@ai 查一下"}}}
        users = {"u1": {"id": "u1", "login": "hana", "displayName": "花花"}}

        bot1.handle_event("r1", ev, users)
        self.assertEqual(fake_client.send.call_count, 1)
        self.assertEqual(fake_client.send.call_args[0][1], "行，收到")

        # Brand new Bot instance (empty in-memory SeenSet) sees same event_id -> must NOT send again
        bot2 = bot_mod.Bot(client=fake_client, memory=self.store, async_consolidate=False, async_reply=False)
        bot2.rooms["r1"] = {"id": "r1", "name": "核心群"}
        bot2.compose = lambda *_a, **_kw: "不应发送"
        bot2.handle_event("r1", ev, users)
        self.assertEqual(fake_client.send.call_count, 1)

        # 3) judge_intent uses INTENT_MAX_TOKENS (default 256), not 65536
        captured: list[dict] = []
        def fake_intent_post(payload):
            captured.append(payload)
            resp = MagicMock()
            resp.status_code = 200
            resp.raise_for_status = MagicMock()
            resp.json.return_value = {"choices": [{"message": {"content": '{"is_seeking_ai": false, "confidence": 0.1, "reason": "chat"}'}}]}
            return resp

        bot1._post_chat_completions = fake_intent_post
        bot1.judge_intent("r1", "花花", "随便聊聊")
        self.assertEqual(captured[0]["max_tokens"], bot_mod.INTENT_MAX_TOKENS)
        self.assertLessEqual(captured[0]["max_tokens"], 512)

        # 4) Single-instance flock rejects a second concurrent holder
        lock_path = os.path.join(self._tmp.name, "bot.lock")
        bot1._acquire_instance_lock(lock_path)
        try:
            with self.assertRaises(SystemExit):
                bot2._acquire_instance_lock(lock_path)
        finally:
            bot1._release_instance_lock()


if __name__ == "__main__":
    unittest.main()
