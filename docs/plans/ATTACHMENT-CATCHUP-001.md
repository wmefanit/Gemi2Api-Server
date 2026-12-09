# ATTACHMENT-CATCHUP-001：Task 附件续聊与工具回包一致性

- **严重度：** P1（带图 Task 请求绕开 catchup；工具围栏可能作为普通正文发给客户端）
- **基线：** `exp/vibe-ab-hydrogen-task-3`，HEAD `d67119f`；工作分支 `exp/vibe-ab-hydrogen-task-4`
- **范围：** Chat Completions 的 Task/PA 路径：附件内容识别、历史锚点、附件上传/续接/回读、Task SSE 工具调用解析与复盘记录。
- **状态机：** 待办 → 红（回归测试已失败）→ 绿（实现后通过）→ 验收。
- **硬规则：** 严格测试先行；只用本地 fake PA、fake SDK、临时目录和已有脱敏日志，不向真实 Gemini / OpenAI Gateway 发送测试请求；本批不 commit、不 push；不改账号池、Cookie Keeper、DSH/pi-web 或其他 API 协议。

## 已核实的缺陷与边界

1. `main.py:1698-1714` 因任何历史消息中含非文本块就拒绝 catchup；`task_transcript.py:68-76` 也只接受纯文本。一次旧图留在客户端历史里，就会把后续纯文本追问也打回普通处理路径。
2. PA 本身支持同一轮同时提交提示词、上一轮 `[cid, rid, rcid]` 和文件：`pa_task_transport.py:348-366` 将文件放 `inner[0][3]`，把续聊 metadata 放 `inner[2]`。因此“有图不能续聊”不是 PA 限制，是网关没有把附件纳入续接模型。
3. catchup 已支持按断点 `offset` 只发送新消息；`ChatCatchupRequest._generate_prompt()` 目前只传大历史生成的 `conversation_history.txt`，没有传这轮用户附件。
4. Task + SSE 的直通处理使用 `generate_task()` 等完整结果后一次性回包；当前该出口直接发送正文，没有统一跑工具围栏解析/失败复盘。catchup 的 `_reply_parts()` 已有解析与记录逻辑。
5. PA 的上游读回校验当前只以 prompt 文本摘要确认一轮（`task_readback.py`）。相同文字、不同图片的 pending 不能错误认领为同一已完成任务；必须先确认上游读回数据是否能核验附件，否则采用 fail-closed，不以文字相同作为附件请求的完成证明。
6. 首轮 Task 请求在提交后、收到 metadata 前断连时，旧恢复逻辑把 `metadata=None` 当作确定未发送并清掉 pending；但 PA `on_sent` 已触发即无法证明上游未收到，重试可能重复执行。修复后先将 pending 的 `sent` 标记持久化，再计入 wire send；已标记但无 metadata 的请求 fail-closed。
7. 附件身份必须包括 basename 文件名；同字节不同文件名会进入提示词并可能改变请求语义。Base64 允许省略末尾 padding（长度余数 2/3 自动补齐，余数 1 拒绝）。两项已由 `task_transcript.py` 的 identity/解码逻辑覆盖。
8. 当前实现明确拒绝 system/developer 消息中的附件（400），避免指令附件遗漏于 user offset 上传筛选或 instruction configuration hash。
9. 上线后发现一个跨模型挂账串扰：同一 API key 下旧版普通 Hydrogen Q&A 遗留的 `metadata=null` pending 被 Task 路由误当成已提交 Task，导致后续 Task 请求在发包前直接返回 503。失败日志的 `send_mode=none sent=0` 可证实这些重试没有向 PA 发送新请求。修复时按 feature 隔离 pending 的 fail-closed 和清理判断，避免 Task 误阻断或删除 Q&A 挂账。
10. Task 等待预算维持项目既有设计：catchup 外层 `max(120, COOKIE_STALL_TIMEOUT + 45)`，PA 超时为外层减 5 秒；18081 配置对应外层 165 秒、PA 160 秒。进度帧期间也受 PA 通道超时约束，不得擅自改成 PA 客户端默认的 600 秒；该超时设置不是本次 503 根因。本次一度误改成 600/672 秒，已撤销。

## 实施拆分与验收合同

### A. 将附件纳入续聊锚点（先红后绿）

- 为消息 content 建统一规范化函数：提取有序文本与附件描述；对 data URL 解码后以原始字节 SHA-256 识别内容，摘要同时包含附件类型、MIME、文件名及顺序。不可将 Base64/原始文件字节写入 SQLite、JSON 日志或 request-id 日志。
- 同一文本但附件不同必须产生不同 `Stamp`，不得因现有文本宽松匹配、链接别名或 `head` 匹配而跨过附件差异。相同字节重新编码/填充差异应仍能识别为同一附件。
- 对当前支持的 data URL 解析失败、只有远程 URL/文件名而没有内容的类型，明确判为不支持或 4xx；不能静默忽略后继续宣称已处理图片。
- 测试：纯文本现有锚点行为不变；旧图原样重传时可命中原 session；同文本换图不可命中；data URL 重编码但字节相同可命中；文件名/MIME及多个附件顺序按定义参与比对；未知附件格式不会错误退回纯文本匹配。

### B. 续聊只传断点之后的附件

- `use_chat_catchup()` 不再因为受支持的附件直接返回 False；由规范化后的 `Transcript` 决定匹配。移除 text-only 限制前，先让 transcript/render/anchor 的附件语义完整。
- `ChatCatchupRequest` 在已有消息选择出的 `offset` 上收集待发送附件：新 session/全量重放收集需要补充的历史附件；已命中断点仅收集 `message_indices`/消息边界之后的附件。旧历史里每轮重复出现的同一图片不能再上传到续接请求。
- 附件仅在内存/短命临时文件中供 `_upload_pa_files()` 使用；临时目录在成功、失败、取消、换号重开所有路径清理。PA 收到的附件必须与提示词中标注的附件一一对应，不能只剩文件名。
- 超限历史走 `conversation_history.txt` 时：该文本文件与仍需重放的历史附件/当前轮附件都传给 PA；不得把图片压成文件名当作历史上下文。明确超限及不支持附件的失败语义。
- 测试：首次图文 Task 上传一张图且有可验证的 payload；第二轮请求携带完整旧历史+同一张图再问纯文本，只续原 metadata，上传附件数为 0；第二轮新发另一张图时只上传新图；客户端裁剪历史导致新 session 时完整必要历史附件会随重放上传；长历史转文本附件不会漏掉当前图；异常后临时文件已删除。

### C. PA 回读幂等与附件安全

- 研究/测试 `LIST_CONVERSATION_TURNS` 的本地 fixture/脱敏抓包，确认上游回读候选是否暴露用户轮文件引用或可验证的附件内容指纹。
- 若可核验：pending 的 prompt 摘要扩展为文字+附件摘要，并在回读时核验。
- 若不可核验：附件请求遇到“已发送但回包不确定”时不得只用文字摘要认领；保留 pending / 返回可重试错误，或采用能避免重复执行且不误认附件的已证实机制。禁止盲目重发、禁止把另一张图的答复返回。
- 测试：相同文字、不同附件的重试不读取/返回另一任务答复；同一附件的完全相同请求仍幂等；回读不确定时保留 pending 且不会二次发送。

### D. Task 流式回包工具解析统一

- 将 catchup、Task SSE 缓冲、普通 SSE 收尾的“解析 tool-call fence → 产出 OpenAI tool_calls → 记录不能解析的原文”收口为一套纯函数/回包辅助逻辑；Task 通道仍然是 PA，不改变发送协议。
- 成功解析围栏时以 `finish_reason=tool_calls` 发标准调用，而不是把 ```tool_call 原文当正文、`finish_reason=stop`。真正有失败诊断时调用 `record_unparsed_tool_call(source=...)`，包含 request id/model/cid/failure/raw text；保留原始文字作用户可见兜底。
- `<think>` 处理按 `thoughts` 字段与正文来源分别定义；不得粗暴从合法用户/模型正文删除相同字面字符串。测试显式覆盖正文含字面 `<think>...</think>` 与 PA `thoughts` 分离，不把思考块误吞工具 fence。
- 测试：Task SSE + 工具 fence 返回标准 `tool_calls`/`tool_calls` finish reason；畸形/截断 fence 一定落 JSONL 复盘并保留可见正文；纯文本结果不新增日志；SSE 心跳和已有 buffered Task 行为不回归。

## 执行状态与证据

| 缺陷 | 测试覆盖与修前红证据 | 绿：实现后测试 | 状态 |
|---|---|---|---|
| A. 附件指纹与锚点匹配（文件名、MIME、顺序、等价 Base64 padding） | `test_inline_image_is_part_of_anchor_and_same_bytes_match`、`test_inline_attachment_request_hash_uses_decoded_bytes_not_url_spelling`、`test_attachment_order_and_mime_are_part_of_anchor_identity`；这些用例在本轮续接中未重新捕获修前红 | `.venv/bin/pytest -q tests/test_task_transcript.py` | 绿 |
| B. offset 附件选择与 PA 上传 | `test_http_task_catchup_uploads_only_new_inline_attachments`；本轮只验证修后行为，未重新捕获修前红 | 同名测试通过；确认只上传新附件及文件清理 | 绿 |
| C. 附件回读幂等 | 上游回读不暴露可核验附件身份；使用 fail-closed 合同，本轮未重新捕获修前红 | 附件 pending 不能被仅文本读回认领，精确重试与挂账路径由 catchup 回归覆盖 | 绿（fail-closed） |
| D. Task SSE 工具解析/复盘 | 既有工具围栏解析、坏围栏留正文与 JSONL 记录用例；本轮未重新捕获修前红 | `.venv/bin/pytest -q tests/test_tool_protocol.py tests/test_chat_catchup.py::test_task_stream_buffered_reply_parses_or_records_tool_fence` | 绿 |
| P1. metadata 未生成的 post-send 断连可能重复执行 | `test_pa_task_post_send_failure_keeps_pending_and_never_resends`（修前失败：pending 行为不存在） | 同名测试通过：pending 保留；同请求和新追问均不触发第二次发送 | 绿 |
| P2. 指令角色附件边界 | user 附件正常，system/developer 附件输入应 400 | `test_http_task_catchup_routes_inline_image_to_pa` 覆盖拒绝用例 | 绿 |
| P1. 旧 Q&A 未确认记录串扰 Task | `test_task_request_ignores_unrelated_legacy_qa_pending` 修前失败：先收到 `503 ... A sent Task turn without metadata is still unconfirmed`；加强为相同 input hash 后再次红：旧 Q&A pending 被误删 | feature 分类同时保护 fail-closed 与 stale 清理：Task 正常发送，旧 Q&A pending 保留 | 绿 |
| Task 超时保持既有配置 | 固定 `COOKIE_STALL_TIMEOUT=120`，断言外层 165 秒、PA 160 秒 | `test_http_pa_task_post_send_timeout_preserves_pending_and_reports_cause` | 绿 |
| 联动与全量测试 | — | `.venv/bin/pytest -q`：通过（1 skipped）；`py_compile` 与 `git diff --check` 通过 | 验收 |

## 部署后验证（2026-12-10，Asia/Singapore）

- 回退重启前日志偏移：`2046793`；增量日志确认 PID `32479` startup 完成，通过 `CookieKeeper` 模式装载 7 个账号。
- 最终网关进程于 `06:23:54` 启动，晚于恢复后的 `main.py`（`06:21:10`）；`GET /v1/models` 返回 200（10 个模型）。18081 环境 `COOKIE_STALL_TIMEOUT=120`，代码预算为外层 165 秒、PA 160 秒。
- Keeper `/health` 返回 200：total=7、active=3、cooldown=0、auth_failed=0、restricted=4、standby=4。未用真实上游 Task 做验收。
- Cookie Keeper `/health` 返回 200：total=7、active=3、cooldown=0、auth_failed=0、restricted=4、standby=4。

## 风险控制

- 现有 `tests/test_chat_catchup.py` fake 只记录上传文件名/文本，需增加二进制友好的 fake 检查内容摘要和 metadata；不将实际附件内容输出到日志。
- 任何已有存量 session 的旧版纯文本 stamp 与新附件 stamp 的兼容性要显式处理：无附件消息保持旧 digest/可续接；有附件旧断点不能在附件身份未核验时猜测续接，安全地新开会话并记原因。
- `evidence/` 是开始任务前就存在的未跟踪目录，属用户数据；保留，不暂存、不覆盖。
