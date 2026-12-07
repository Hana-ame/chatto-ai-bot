# 2026-12-07 升级记录：融合大肥鱼 (DSH) 范式 + 本地向量混合检索 + 两层无字符串匹配测试

基于原仓库 commit `5370cfc4` 改造，**零外部数据库与第三方记忆服务**（仅依赖 Python 标准库 `sqlite3` / `array` / `math` / `threading` + `requests`）。

## 问题根因

原版 `chatto_ai_bot.py` 只能回复单句无上下文内容：

1. `handle_event()` 遇到非 `@ai` 消息直接 `return`，房间上下文完全丢失。
2. `_ask_llm()` 只发单条用户消息，无近期对话、无房间/个人/事实长期记忆。
3. 仅有内存态 `SeenSet`，每日 `16:25 EST` 定时重启后一切清零。

## 核心架构：双 Callback + 大肥鱼 (DSH) 实践 + 本地向量混合检索

### 1. 分类差异化召回与 TTL（借鉴 `@restregular/dsh-memory`）

- `memories` 表新增 `kind`（`rule` / `fact` / `profile` / `state`）、`expires_at`（TTL 过期时间戳）与 `source_type`（`stated` 明确说出 / `inferred` 推断）。
- **`rule`（硬性规则）**：回复前由 `on_recall` 置顶拼入系统提示词的**稳定前缀区**（复用 Prompt Cache），不等模型去搜。
- **`state`（临时状态）**：可带 `ttl_hours`，过期后自动从默认召回与搜索中隐身，但数据保留在库里不删。
- **`fact` / `profile`**：每次 `@ai` 必召回本房间长期记忆、发言人记忆、提及/活跃群友记忆与相关全局基本事实。

### 2. 本地 SQLite 向量混合检索（零外部向量库）

- `memory_store.py` 新增 `EmbeddingClient`（OpenAI 兼容 `/embeddings` 接口），通过 `EMBEDDING_BASE_URL` / `EMBEDDING_API_KEY` / `EMBEDDING_MODEL` 独立配置（兼容 `token.sensenova.cn/v1` 等不提供 `/v1/embeddings` 的对话通道，遇到 HTTP 400/404/405/501 自动降级，不阻塞主链路）。
- 向量以 `float32` 二进制 `BLOB` 直接存储在 `memories` 表的 `embedding` 列，同时记录 `embed_model` 与 `embed_dim` 身份头；换模型后自动隔离不同模型的旧向量，避免维度或语义空间混算。
- `search_unified()` 与 `on_recall` 在开启向量时自动执行「余弦相似度 + 词法 FTS5/CJK 二元分词」混合打分，零词面重叠的语义查询（如“吃不下东西”命中“忌口海鲜”）也能稳定召回。

### 3. 无损归档 + 确定性摘要回溯地图（借鉴 `openseek-lcm`）

- 新增 `room_summaries` 表，每次 `on_consolidate` 提炼时顺带生成一条带时间范围与消息数的摘要节点（`S#1`, `S#2`...）。
- 回复前将近期摘要地图注入提示词；当需要翻找滑出 15 条窗口的旧细节时，模型调用新增工具 `memory_expand(summary_id)` 确定性钻回原始 `room_messages`。

### 4. 作用域硬上限守卫 + 节流异步提炼（借鉴 `dsh-engramory` & `dsh-memory-openviking`）

- 每个 `(scope, scope_id)` 默认上限 `MEMORY_SCOPE_CAP=40` 条活跃记忆；超限后拒绝新增键并返回 `capacity_exceeded` 提示，只放行更新/合并已有键或删除旧键。
- `on_consolidate` 在单线程后台池异步执行：`@ai` 回复后立即触发；非 `@ai` 普通群聊需同时满足「未提炼条数 ≥ `CONSOLIDATE_EVERY_N`（默认 12）」且「距上次提炼 ≥ `CONSOLIDATE_MIN_INTERVAL_SEC`（默认 60 秒）」。
- 系统提示词严格按「人设 → 常驻硬规则 → 工具说明（稳定前缀）→ 当轮环境/召回/回溯地图（动态后缀）」排布，最大化 Prompt Cache 命中率。

### 5. 两层无字符串匹配测试体系

- **`tests/test_memory_bot.py`（离线结构契约 + 确定性向量测试）**：零自然语言子串匹配断言，全部通过结构化字段（`scope`/`kind`/`key`/`status`/`summary_id`/`match_mode`/`embed_model`）与确定性向量嵌入验证：TTL 隐身、容量守卫、摘要钻回、零词面重叠向量语义召回、换模型向量隔离、双回调触发与节流、不支持 `tools` 端点自动降级与重启持久化。
- **`tests/eval_live_llm.py`（真实 LLM 端到端场景评测）**：复用 `.env` 里的真实 LLM，通过 `FakeChatto` 驱动多轮群聊并引入 **LLM-as-a-Judge** 语义裁判（无字符串匹配），自动评测跨重启事实记忆、事实推翻更新与历史追溯、以及自然对话提炼召回 3 个端到端场景。

## 文件变更清单

- **新增 `memory_store.py`**：本地 WAL 模式 SQLite + `EmbeddingClient` + `float32 BLOB` 混合语义检索 + 分类召回/TTL/摘要树/容量守卫与 6 个按需工具。
- **修改 `chatto_ai_bot.py`**：接入全量消息入库、`on_recall` 分类混合召回、`on_consolidate` 节流异步提炼、独立 `EMBEDDING_*` 配置与自动降级；生效 `NO_RESPONSE_ROOMS` 与 `LLM_MAX_TOKENS`。
- **新增 `tests/test_memory_bot.py` 与 `tests/eval_live_llm.py`**：离线结构/向量单测与真实 LLM 端到端评测脚本。
- **修改 `.env.example` / `.gitignore` / `README.md`**：补充记忆、向量与测试说明，忽略 `memory.db*`。
