# 2026-12-07 升级记录：纯 LLM + 本地 SQLite 双 Callback 联合长期记忆

基于原仓库 commit `5370cfc4` 改造，**零外部数据库与第三方记忆服务**（仅依赖 Python 标准库 `sqlite3` + `threading`）。

## 问题根因

原版 `chatto_ai_bot.py` 只能回复单句无上下文内容：

1. `handle_event()` 遇到非 `@ai` 消息直接 `return`，房间上下文完全丢失。
2. `_ask_llm()` 只发单条用户消息，无近期对话、无房间/个人/事实长期记忆。
3. 仅有内存态 `SeenSet`，每日 `16:25 EST` 定时重启后一切清零。

## 核心改动：显式双 Callback 闭环 + 按需深查

### 1. 回复前主动召回回调 (`Bot.on_recall` / `MemoryStore.recall_for_turn`)

- 每次 `@ai` 生成回复前**必定执行**，不再赌模型会不会自觉调工具：
  - 自动拉取**本房间长期记忆**（`room`）
  - 自动拉取**当前发言人长期记忆**（`user`）
  - 自动识别本轮消息与近期对话中**提及/活跃的群友**并召回其记忆
  - 自动匹配并拉取相关**全局基本事实**（`global`）
- 同时保留 `MEMORY_TOOLS`（`memory_search` / `memory_get` / `memory_upsert` / `memory_delete` / `memory_history`）供模型在需要查更早聊天记录、其他房间或变更历史时**按需深查**；若上游模型不支持 `tools`（HTTP 400/422），自动降级但仍完整保留主动召回能力。

### 2. 对话后自动提炼更新回调 (`Bot.on_consolidate` / `MemoryStore.apply_memory_operations`)

- 通过单线程后台池异步执行（不阻塞回复、串行安全写 SQLite），触发条件有两处：
  - **即时触发**：每次 `@ai` 回复完成后立刻提炼本轮未归档消息；
  - **日常批量触发**：非 `@ai` 普通群聊每攒满 `CONSOLIDATE_EVERY_N`（默认 `12`，设 `0` 可关闭）条消息自动提炼一次。
- 由 LLM 输出严格 JSON 操作，自动对 `global` / `room` / `user` 执行新增、同键覆盖更新或删除，并把旧值写入 `memory_history` 留史。

## 文件变更清单

- **新增 `memory_store.py`**：本地 WAL 模式 SQLite（`rooms`、`users`、`room_messages`、`memories`、`memory_history` + FTS5/中文二元分词），线程安全，含主动召回 `recall_for_turn()`、批量写回 `apply_memory_operations()` 与 5 个按需工具。
- **修改 `chatto_ai_bot.py`**：接入全量消息入库、`on_recall` 主动召回、`on_consolidate` 自动提炼更新、按需工具循环与降级逻辑；同时生效原 `.env.example` 中未读取的 `NO_RESPONSE_ROOMS` 与 `LLM_MAX_TOKENS`。
- **修改 `.env.example` / `.gitignore` / `README.md`**：补充双回调与记忆库配置项（`MEMORY_DB_PATH`、`MEMORY_LLM_MODEL`、`RECENT_CONTEXT_LIMIT`、`RECALL_PER_SCOPE_LIMIT`、`ENABLE_AUTO_CONSOLIDATE`、`CONSOLIDATE_EVERY_N`），忽略 `memory.db*`。
