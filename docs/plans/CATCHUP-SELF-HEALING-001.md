# CATCHUP-SELF-HEALING-001：网关自愈、后台保活接力与大上下文文件重开方案

- **状态：** 已完成实施并验证通过
- **适用分支：** `exp/vibe-ab-hydrogen-task-2`
- **目标：** 彻底消除客户端无从处理的 `409 Conflict`；把“客户端断连/超时”和“网关继续等回复+回读捞取”解耦；能续接则尽量保住原会话续接，必须重开且普通通道超阈值时通过 `files` 上传历史文件继续。

---

## 一、核心原则

1. **彻底消除 `409`**：标准 OpenAI 客户端不会重试 `409`，也不会解析自定义 `detail.code`。能由服务端消化的场景全部内部自愈回 `200`；必须由客户端重发等待的场景统一返回标准可重试的 `503`（带 `Retry-After`）；请求参数缺陷返回 `400`；超出重开体量极限返回 `413`。
2. **客户端超时 ≠ 网关中断**：网关的“发请求 + 等回复 + 捞历史”在后台任务中独立完成；客户端断开只退出等待，重试同请求时若仍在运行则原地等待同一结果，已结束则直接复用本地 `receipt` 或触发 `_recover`。
3. **尽量续接，其次大上下文文件重开**：原号只是临时冷却时返回 `503` 保住原会话续接；必须新开且普通问答通道（StreamGenerate）超过 `MAX_HTTP_FRESH_REPLAY_BYTES` 时，把历史对话落成临时 `.txt` 文件走 `files` 上传附带，不再卡死长对话。

---

## 二、8 种原 `409` 场景对照与处置

| # | 原 `409` code | 触发场景 | 新方案 |
|---|---|---|---|
| 1 | `upstream_unconfirmed` | 发给上游后超时/断流，当场未确认 | 后台任务不随客户端断开而取消 + `_recover` 短轮询（`0s, 2s, 4s`）；仍无法确认时保留 `pending` 并回 `503`（`Retry-After: 2`），重试进同通道捞回 `200` |
| 2 | `prior_request_unconfirmed` | ① 同请求重发；② 切备选断点撞上 `pending`；③ 撤回工具轮次重问 | ① 优先等待飞行中任务 / `_recover`（读回本身失败不盲目重发，回 `503`；确认 `ABSENT` 才作废重发）；② 跳过带 `pending` 的脏备选断点；③ 撤回重问直接允许 `client_rewind` 新开 `200` |
| 3 | `reconciled_but_history_diverged` | 捞回旧回复后与客户端跳过该轮的新历史分叉 | 服务端自愈，以客户端当前完整 `messages` 新开会话（`reconciled_new_session`）回 `200` |
| 4 | `history_conflict` | 早期历史被改写且最近锚点不足以接回 | 能续接继续续接；确实无法接回时自动降级新开会话（`history_conflict_new_session`）回 `200` |
| 5 | `ambiguous_anchor` | 同时命中多条历史会话 | 优先选 `updated_at` 严格最新的会话续接；无法区分时自动 `ambiguous_anchor_new_session` 新开回 `200`，移除错误映射 |
| 6 | `ambiguous_pending` | 本地库命中多条重复 `pending` 或 `receipt` | 服务端自愈：有 `receipt` 取 `updated_at` 最新直接回 `200`；多条 `pending` 保留 `updated_at` 最新一条并清理其余旧记录 |
| 7 | `replay_limit` | 重开新会话时历史超长（含 `feature_changed` 等误用 16KB 的路径） | ① `original_account_unavailable` 先回 `503` 保住原会话；② 统一 HTTP 新开路径预算到 `MAX_HTTP_FRESH_REPLAY_BYTES`（256KB）；③ StreamGenerate 超 256KB 自动把历史转成 `conversation_history.txt` 走 `files` 上传回 `200`；④ Task（PA）或单轮仍超限回标准 `413` |
| 8 | `missing_history` | 仅传 `previous_response_id` 且无本地断点、历史不足 2 条 | 回标准 `400 Bad Request` |

---

## 三、实施步骤与进度

- [x] **Step 1：`task_catchup.py` 服务端自愈与 `_recover` 短轮询**
  - `readback_delays = (0.0, 2.0, 4.0)`（支持测试覆盖）；区分 `ABSENT` 与读回异常 `None`。
  - `_route`：处理 `ambiguous_pending` 自愈；`exact` 命中 `pending` 且 `_recover` 为 `None` 时保留 `pending` 并设 `session_reason='upstream_unconfirmed'` 抛错（让 HTTP 回 `503`），而非重发；`reconciled_but_history_diverged` 降级新开 `reconciled_new_session`；`history_conflict` 不可恢复时降级 `history_conflict_new_session`。
  - `_rewind_reason`：不再因 `pending` 拦死 `client_rewind`。
  - `_select_lease`：跳过带 `pending` 的备选断点；原号 `original_account_unavailable` 且无备选时抛错保会话（`503`）。
  - 异常兜底（375-388）：`ABSENT` 时清理无效 `pending`，将历史文本超过预算时的附件重开挂钩交由子类重写（`ChatCatchupRequest`）。
- [x] **Step 2：`main.py` 后台飞行中任务去重 + 大上下文文件上传 + 清理 409**
  - 新增 `_INFLIGHT_CATCHUP` 表与请求键 `(db_path, scope, request_hash)`；使用 `asyncio.shield` 分离客户端断连与后台任务生命周期。
  - `ChatCatchupRequest._replay_limit` 覆盖所有合法 HTTP 新开原因（256KB）。
  - `ChatCatchupRequest` 支持普通问答（非 `PaTaskSession`）超 `MAX_HTTP_FRESH_REPLAY_BYTES` 时，将历史写入临时 `conversation_history.txt` 经 `files` 上传，并在 `finally` 清理临时目录。
  - `create_catchup_completion` 状态码映射移除 `409`：`503`（含 `upstream_unconfirmed`、`prior_request_unconfirmed`、`original_account_unavailable` 等，带 `Retry-After`）、`400`（含 `missing_history`）、`413`（`replay_limit`）、`502`。
- [x] **Step 3：回归测试与整仓验证**
  - `tests/test_chat_catchup.py`：覆盖自愈、后台保活/断连恢复、503/400/413、文件重开用例。
  - `experiments/vibe-ab/harness/test_gateway_catchup.py`：兼容 `requires_paid=False`、`PaTaskSession` 桩与新自愈逻辑。
  - 执行 `.venv/bin/pytest -q`、`.venv/bin/pytest -q experiments/vibe-ab/harness/test_gateway_catchup.py`、`git diff --check` 全量通过。
