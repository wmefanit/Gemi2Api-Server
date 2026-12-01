# TASK-PA-001：Task 与问答传输彻底分离

- **严重度：** P1（Task 模型当前被送入普通问答链路，会退化成普通 Q&A）
- **缺陷：** `featureMode=40` 写进 `StreamGenerate` 不等于真实 Task；用户要求 Task 与回答模型 100% 区分，并将 Task 协议独立成文档。
- **范围：** 独立 `processSession` 提交、进度轮询、`hNvQHb` 结果回读；接通 Chat Completions、Anthropic Messages、OpenAI Responses、Gemini generateContent/streamGenerateContent；普通 Q&A 行为保持原样。
- **状态机：** 待办 → 红（测试已失败，待修）→ 绿（已修，测试通过）→ 验收。
- **规则：** 严格测试先行；只用抓包/单测/内存 fake，不对真实 Gemini 账号发请求；不扩大范围；不 commit、不 push。

## 离线测试合同

1. Task 路由必须只调用 PA transport，不得调用 `generate_content`、`generate_content_stream` 或 `StreamGenerate`。
2. 普通聊天必须继续调用现有聊天链路，不得打开 PA 通道。
3. PA 握手、JSPB→protobuf、上行表单、心跳/进度/结束帧解析、Task 历史读回必须可用本地样本或 fake HTTP session 验证。
4. PA 任一步骤失败都要报错；禁止悄悄退回 Q&A。
5. Task 成功结果采用 `hNvQHb` 中对应轮次正文与思考字段，不把进度/引导话术当完成结果。

## 进展

| 项目 | 状态 | 证据 |
|---|---|---|
| 抓包结构与 Go WebChannel 参考交叉核验 | 绿 | `docs/samples/task-pa/` 的 01~11 帧逐条解出；与 `gemini-task-refs/Gemini-Web2API/internal/gemini/{channel,payload}.go` 交叉一致 |
| 协议原语与离线合同测试 | 绿 | `tests/test_pa_task_transport.py` 覆盖编码、握手、帧解析、上行表单 |
| 上行二进制帧 | 绿 | 结束消息 `IgIIAQ%3D%3D`（proto `22 02 08 01`）与输入消息 59 字节均与抓包逐字节相同；`X-WebChannel-Content-Type:application/x-protobuf` |
| 纯 HTTP 请求头与 28 槽模型头对齐 | 绿 | 补齐 `Origin`/`Referer`/`Sec-Fetch-*`/Chrome 145 头、`x-goog-ext-73010990-bin: CAAQABgA`、28 槽 `x-goog-ext-525001261-bin`（与 `01_req.json` 逐字节一致）、`thykhd` 条款令牌与 403 `__sm__` 状态帧解析 |
| 独立 Task transport 与历史回读 | 绿 | `pa_task_client.py`：握手 → 双消息上行 → 读帧 → 结束消息 → `hNvQHb` 回读；只取 model 轮 |
| 全 API 入口严格分流 | 绿 | `main.py` 非流式/流式、`protocols.py` 三种协议都走 `generate_task`；`use_chat_catchup` 对 Task 直接返回 False |
| 流式读取与 protobuf 下行解帧 | 绿 | `iter_pages()` + `consume_pages()` 增量切帧；`decode_proto_roots()` / `is_proto_end()` 解出 `cid`/`rid`、正文、思考、`response_committed` 与结束帧；已用真实 Cookie 端到端通过 |
| feature 判定显式化 | 绿 | `main.py` / `protocols.py` 里所有 Task 分支改为 `feature == FEATURE_TASK`；`feature` 是通用槽位，别的值不得借道 PA，也不得被当成 Task 收尾 |
| 会话不分裂 | 绿 | 网关模拟客户端实测：单次请求通道里只出现 1 个 `c_<id>`；新增 `test_one_request_opens_exactly_one_channel` 固定「一次请求只开一个通道、消息同批上行」 |
| 网关端到端（模拟 OpenAI 客户端） | 绿 | 非流式 Task 14.7s 返回；带历史第二轮 11.9s 正确回忆；SSE 流式 12.7s 4 chunk `finish=stop`；普通问答 20.6s 正常 |
| 全仓离线测试 | 绿 | `pytest tests/` → 105 passed, 1 skipped |

## 未做（受约束）

- 多轮会话复用：`inner[4]` 实测不是复用键（同值仍拿到新 cid），多轮上下文由 API 层拼 `messages` 保证；上游账号维度的关联键未解出。
- 不 commit、不 push。
