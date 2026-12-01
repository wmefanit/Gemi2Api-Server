# Hydrogen Task「vibe」实测：提示词对照 + 同一 Gemini 会话增量续聊

实验日期：2026-11-25（Asia/Shanghai）。所有调用都是离线脚本直连上游 SDK，**没有走线上 relay、没有改动生产代码**。

## 1. 要回答的问题

1. 换提示词能不能让 `gemini-4-hydrogen-task` 在编码任务里连续干活，不再中途谎报「工具不可用」？
2. 同一个上游 Gemini 会话只发增量（而不是每轮重发全部历史），在真实工具循环里是否成立、省多少？

## 2. 方法

统一任务：仓库里给一份 SafeLedger 起始实现 + 验收契约 README，要求补齐实现、加并发/幂等回归测试、跑全量测试、检查 `git diff`。所有实验共享同一个起始 tree（`a03b23acf26e…`）。

- **真实工具**：`read_file` / `write_file` / `run_command`，跑在 `bwrap` 隔离命名空间里，只挂载该次实验的临时仓库和只读 Python；无网络。
- **独立验收**：`harness/test_acceptance.py` 是与模型输出无关的 oracle 套件（30 项：并发、幂等、类型校验、快照隔离）。`harness/verify_run.py` 在 agent 跑完后重新在沙箱里执行仓库自带测试 + oracle，并校验 README 未被改动。未改动的起始仓库基线是 **13/30**。
- **不看关键词**：判定只看 oracle 通过数和上游请求的真实 metadata（`[cid, rid, rcid]`）。

## 3. 结论先说

- **卡住的根因是 `.env` 的会话 cookie 过期，不是提示词，也不是客户端。** 同一个账号（`__Secure-1PSID` 指纹一致），但 `.env` 里的 `__Secure-1PSIDTS` / `1PSIDCC` / `1PSIDRTS` 是旧值，也缺 `__Secure-ENID`、`NID`。这组旧值让 `GetUserStatus` 返回 `1016 UNAUTHENTICATED`，Task 请求被上游以 `status_code 7 / error_code 1061` 拒绝、响应体仅 185 B。换成新的完整 cookie 后同一条路径全部正常。诊断脚本：`harness/task_admission.py`。
- **换对提示词后 Task 能交付。** 短工具协议（`client_bridge`）+ Task：`replay` 与 `delta` 各跑 2 次，各有 1 次拿满 8 轮交付，oracle **29/30**、仓库自带测试 27 通过。
- **同会话增量成立且省 ~78% 正文。** `delta` 全程同一个 `cid`，发送字节 18,363 vs 全量应发 84,451（−78.3%）。
- **全量回放根本没有会话记忆。** `replay` 每轮都新建一条 Gemini 会话（8 轮 8 个不同 `cid`），所谓「历史」全靠每轮把全文重发进 prompt。
- **两种传输各有传输层失败**（replay 1/2 撞 502，delta 1/2 撞 APIError），样本只有 n=2，还不足以断言谁更稳。
- **把独立验收的失败发回原会话，Task 自己能修到全绿。** 首轮 29/30（`history()` 快照没冻结），把失败断言发回同一个 `cid` 后它重写了 `ledger.py`、补了回归测试，复验 **30/30**、仓库测试 26 通过。全程同一个 `cid`、`feature=40`。
- **中断可恢复到原会话，但要客户端做，Task 自己不会。** 两次 502 都是上游已收到并处理完请求、只是没把流回完；第二次的答复后来在原会话历史里查得到（`final_reconciliation.json`）。现有 harness 靠外部脚本按 `cid/rid/rcid` 指纹重建 checkpoint 才续上，这一步还没进生产。

## 4. 数据

### 4.1 提示词对照（旧凭据，Task 全程不可用）

| 组 | 模型实际行为 | 轮数 | 工具调用 | oracle |
|---|---|---|---|---|
| `brief` 简洁提示词 | 首轮直接回「I seem to be encountering an error」，未调工具 | 1 | 0 | 13/30 |
| `structured` 分步骤提示词 | 同上，未调工具 | 1 | 0 | 13/30 |
| `client_bridge` 短工具协议 | 真实读了 README、列了目录；回传结果后第二轮超时 | 2 | 2 | 13/30 |

### 4.2 Task 增量 vs 全量（新凭据）

| 组 | 轮数 | 结束状态 | `cid` 数 | 实发字节 | 全量应发 | oracle |
|---|---|---|---|---|---|---|
| `task_replay` | 8 | final_answer | **8** | 80,532 | 80,532 | **29/30** |
| `task_replay2` | 3 | 上游 502 | 2 | 4,494 | 4,494 | 13/30 |
| `task_delta` | 8 | APIError | **1** | 6,325 | 29,318 | 13/30（写了一半） |
| `task_delta2` | 8 | final_answer | **1** | 18,363 | 84,451 | **29/30** |

`task_delta2` 逐轮实发：1476 → 1454 → 603 → 2475 → 87 → 86 → 82 → 12100；同一轮全量应为 1476 → 3018 → 3749 → 6511 → 6875 → 11,128 → 19,729 → 31,965。

产物在 `artifacts/task_replay/`、`artifacts/task_delta2/`。

### 4.2b 验收反馈闭环（delta，同一会话）

| 阶段 | 轮数 | 结束状态 | `cid` 数 | 实发字节 | oracle | 仓库测试 |
|---|---|---|---|---|---|---|
| 首次跑完 29/30，未接反馈 | 11 | 上游 502 | 1 | — | 29/30 | 26 passed |
| 发回失败断言后续跑 | 5 | 上游 502 | 1（同一个） | 992（只有反馈正文） | **30/30** | 26 passed |

续跑第 1 轮只发 992 B 的反馈正文，历史全在上游会话里：`write_file` 重写 `ledger.py`(3963 字符) → 重写 `tests/test_ledger.py`(8011 字符) → `pytest -v && git diff --check && git status --short` 全绿 → 报告完成。产物在 `artifacts/task_delta_feedback/`（重验 30/30、26 passed），证据在 `evidence/task_feedback_gated/`、`evidence/task_feedback_resumed/`。

两次 502 都不影响最终交付，但两个 `summary.json` 的 `status` 仍是 `transport_error`：**中断恢复目前由外部启动器驱动**（`VIBE_RESUME_FROM` 指向前一次证据目录），不是客户端自动行为。

### 4.3 唯一的稳定缺陷

两次 29/30 失败的都是同一条：`test_immutable_history_filter_and_snapshot_isolation`。模型返回的 `history()` 是可变的 list + 可变 dict，`history_at_first[0] = third` 与 `record['amount'] = 9` 都不会抛错，即快照没有真正冻结。契约 README 明确要求 immutable snapshot，这一条模型两次都没做到。

## 5. 两个容易误判的坑

**5.1 重试会丢 Task 标记**（`evidence/retry_audit.jsonl`）

```
frame 1: feature=40    ← 真正的 Task 请求
frame 2: feature=null  ← SDK 内部 close()+init() 换连接后重发，标记丢失
```

第 2 帧拿到了 `ACK` 和 `cid`。只看「有没有成功回复」会把普通 Chat 的结果误记成 Task 成功。`gemini_wire.install()` 绑在实例上，SDK 重建 session 后新连接不会被改写。

**5.2 HTTP 200 不代表成功**

Task 被拒那次上游返回的就是 200，`error_code 1061` 藏在正文里，响应体只有 185 B。判定必须同时看：请求 `feature==40`、`model_hex` 对得上、返回了可续聊的完整 metadata。

## 6. 同会话续聊的独立验证

`evidence/round4_task_admission_supplied_cookie.jsonl` 用随机码做记忆对照，同一连接上依次执行：

| 步骤 | 结果 |
|---|---|
| `normal_seed`（普通 Hydrogen，`feature=null`） | 200，回 `ACK`，拿到 metadata |
| `task_seed`（Task，`feature=40`） | 200，回 `ACK`，拿到 metadata |
| `task_continuation`（同一 chat，只发 122 B 追问，不带随机码） | 200，准确答出 `REF-…`，`cid` 不变 |
| `task_fresh_control`（新 chat，发一模一样的追问） | 200，回 `UNKNOWN` |

四个断言同时成立才算通过：`same_ids`、`wire_ok`、`independent_control`、`expected`。

### 跨网关补齐缺失轮次

客户端仍发标准 `model` 和 `messages`，无需 `session_id`。实验路由从新请求尾部逐条向前查找已确认的会话尾部，至少匹配两条连续消息；有重复就用更长的匹配消歧，不固定三条。客户端裁掉更早消息不影响续接；已保留的历史有冲突或两个断点无法区分时，停止而不是猜。命中后只补锚点之后的消息，包括中间轮次及已执行工具的结果。

模型、工具配置和网关凭证不参与匹配。可信入口划定可访问的会话池，工具配置变化单独补发。原账号缺失、冷却或未登录时，优先查有权使用的其他断点。账号仍在池内但暂时不可用、又找不到备用断点时，保留原会话等待恢复。原账号已移除时，自动重放上限为 16 KiB。新会话的第一条消息不受回放上限影响。

SQLite 保存已确认的会话尾部、`[cid, rid, rcid]`、最后答复和在途请求。超时或 502 后，仅在原会话读回与请求正文、上一轮和完成状态都匹配的答复时推进；结果不明不重发。工具调用 ID 稳定，编码实验保存已执行结果，不重复执行。数据库含私有状态，不作为公开证据归档。

终端与 JSONL 记录 `started`（新建）、`resumed`（续用）、`replaced`（已知旧会话换成新的）、`unconfirmed`（上游未确认）、`blocked`（未发生成请求）。`session_reason` 说明当前结果，`fallback_trigger` 标记为何走了备用断点或全量；`previous_cid`、`session_cid` 只含指纹。日志同时记录跳过和发送的消息数、实发和全量字节数，以及 Task 请求的 `feature=40`。

- [早期直连证据](<evidence/task_gateway_catchup.jsonl>)：全是 Task，同一账号在 A、B 各开会话；回 A 复用原 `cid`，发 586 B 而不是 1,001 B，三个随机值全部答对。该证据沿用旧前缀方案，不验证倒查、换模型或进程重启。
- [离线 SafeLedger 跨网关证据](<evidence/safeledger_catchup_offline.jsonl>)：重放既有模型答复，真实执行无网络沙箱工具。16 轮里 14 轮只补后缀；A 重启后用两个连续消息找回原进度，补七条；目标传输回归 39/39，独立验收 29/30 → 30/30。这里只验证客户端、断点和工具链路，不是新模型推理结果。
- [新版直连鉴权](<evidence/safeledger_catchup_offline_verification.json#L65-L77>)：首轮报告 `UNAUTHENTICATED`。用原域名范围和扁平化两种 Cookie 方式，仅初始化连接，均得到同一状态且没有令牌。未完成换模型和重启后的真实 Task 续接验证。

## 7. 复现

```bash
cd /mnt/data/code/Gemi2Api-Server
export PYTHONPATH="$PWD:$PWD/experiments/vibe-ab/harness"
export PYTHONDONTWRITEBYTECODE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1

# 凭据来自一个 Netscape cookie 文件，不写进 .env（harness 会隔离 1PSIDTS 缓存）
export VIBE_COOKIE_FILE=/path/to/cookies.txt

# 同连接准入对照：普通 Hydrogen 必须过，Task 才有意义
VIBE_ADMISSION_OUT=/tmp/admission.jsonl .venv/bin/python experiments/vibe-ab/harness/cookie_admission.py

# 编码链路
VIBE_MODEL=gemini-4-hydrogen-task PROMPT_STYLE=client_bridge VIBE_TRANSPORT=delta \
  VIBE_OUT=/tmp/out-delta VIBE_MAX_TURNS=50 VIBE_WALL_LIMIT_S=900 \
  .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py

# 带验收反馈闭环跑（收尾时自动跑 oracle，失败就发回同一个会话）
VIBE_MODEL=gemini-4-hydrogen-task PROMPT_STYLE=client_bridge VIBE_TRANSPORT=delta \
  VIBE_FEEDBACK=1 VIBE_OUT=/tmp/out-gated .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py

# 从一次被 502 打断的证据目录续跑（复用同一工作区与原会话 checkpoint）
VIBE_COOKIE_FILE=/path/to/cookies.txt VIBE_FEEDBACK=1 VIBE_TRANSPORT=delta \
  PROMPT_STYLE=client_bridge VIBE_MODEL=gemini-4-hydrogen-task \
  VIBE_RESUME_FROM=/tmp/out-gated VIBE_RESUME_LOG=/path/to/that-run.stderr \
  VIBE_OUT=/tmp/out-resumed .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py

# 短直连探针：两个独立网关，重启 A 后裁剪历史、换入口凭证
.venv/bin/python experiments/vibe-ab/harness/gateway_catchup_probe.py --out /tmp/task-gateway-catchup.jsonl

# 本地回归：重放记录，工具和 oracle 真实运行，全程无网络
VIBE_CATCHUP_OFFLINE=1 VIBE_TRANSPORT=catchup PROMPT_STYLE=client_bridge \
  VIBE_OUT=/tmp/out-catchup-offline VIBE_MAX_TURNS=18 VIBE_WALL_LIMIT_S=120 \
  unshare --net -- .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py

# 实际跨网关编码：需可用的实验账号并能访问测试模型，直连 Gemini，不走 relay
VIBE_TRANSPORT=catchup PROMPT_STYLE=client_bridge VIBE_OUT=/tmp/out-catchup-live \
  VIBE_MAX_TURNS=40 VIBE_WALL_LIMIT_S=900 .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py

# 独立验收（证据目录可用 VIBE_EVIDENCE_DIR 指到别处）
VIBE_EVIDENCE_DIR=/tmp .venv/bin/python experiments/vibe-ab/harness/verify_run.py task_delta2
```

`run_hydrogen_vibe.py` 用 `tempfile.mkdtemp` 建独立工作区并做 git 基线提交；`verify_run.py` 只接受 `/tmp/hydrogen-vibe-ab-*` 形态的路径。`VIBE_RESUME_LOG` 是那次运行自己的 stderr，用来把 `cid` 指纹还原成真实 id（仓库里只存指纹和布尔判定）。续跑前会校验：模型、传输、提示词、工作区、基线 tree、原始消息全部未变，且打断点确实是一次上游 502。

## 8. 相关外部实现

- [`anojndr/gemini.google.com-to-openai-api`](https://github.com/anojndr/gemini.google.com-to-openai-api) — 确实按 `[cid, rid, rcid]` 绑定同一账号、只发新消息；但显式会话路径拒绝以 `tool` 消息结尾，不能直接接这个工具循环。
- [`ymf2317-tech/gemini-seeker`](https://github.com/ymf2317-tech/gemini-seeker) — 复用 SDK `ChatSession`，但仍每次发完整 prompt，不是增量方案。

## 9. 未验证

- 样本量：每种传输只有 2 次，失败率不能当结论。
- 单账号：并发、限流、额度竞争没测（本次消耗 2359 → 2082 credits）。
- 验收反馈只跑了一轮修复（29/30 → 30/30）；修复循环的轮数上限、以及反复修不好时的退出策略没测。
- 实验服务通过 `TASK_CATCHUP_DB=/绝对路径/会话.sqlite` 启用 `/v1/chat/completions` 续接，需设置 `API_KEY`。多进程共用 SQLite 文件和 API 信任域；多机器之间如何分发检查点、会话失效与长时间并发尚未验证。
- HTTP 请求找不到可匹配的断点时，可用请求自带的历史另开会话；渲染后的全文上限为 256 KiB（含系统指令和工具定义）。客户端改写历史或丢弃未完成的工具轮次时，只发送客户端这次提供的历史，不补发已丢弃轮次。匹配有歧义、工具结果缺少调用、已有请求尚未确认等情况仍不另发。换新会话时记录 `gemini_catchup event=fallback_new_session`、原因和请求 ID；流式请求在断点确认后输出 SSE。
- `artifacts/safeledger-23turn/` 是更早一次 23 轮产物，重验 30/30，但那次客户端误拒了 8 次工具调用且没有逐轮抓包，只能作参照。

## 8. 2026-12-01 补充：Task 会话续聊与文件能力

### 8.1 续聊锚点是 `inner[2] = [cid, rid, rcid]`

之前把 `inner[4]`（`context_id`）当会话锚点是错的：给同一个值仍拿到新 cid，网页上每轮都是一条独立会话。

真正的锚点是上一轮的三个 id，塞进 `inner[2]` 就能续在同一会话，**跨连接、跨进程都有效**：

| 轮次 | `inner[2]` | 返回 cid |
|---|---|---|
| 第 1 轮 | 空 | `c_3cf0db1c01ab8f01` |
| 第 2 轮 | `[c_3cf0db1c01ab8f01, r_df86…, rc_5bff…]` | `c_3cf0db1c01ab8f01`（相同） |

网关侧用「system + 第一条 user 消息」算对话指纹做 key 缓存这组 id；用前 N 字符算哈希会在短对话第二轮就失效。

### 8.2 轮次与文件

- 连续 8 轮同一 cid，全部成功，第 9 轮召回 8/8 个随机词。未见轮次上限。
- 文件能力是**云端文件**：让 Task 写 `words.txt`，返回 `http://googleusercontent.com/immersive_entry_chip/0` 并说明「文件已生成并在右侧面板中打开」。它不能直接写本地磁盘，网关需要把这类链接渲染成可点击入口。

### 8.2b 增量发送

续在同一会话后，历史已经在上游，再把完整 messages 拼进 prompt 就是重复传输。网关按「已发送到第几条消息」的指纹裁剪，只拼新增部分：

| 轮次 | 请求 messages | 实际发送 |
|---|---|---|
| R1 | 1 条 | 1 条（新会话） |
| R2 | 3 条 | 2 条（system + 新 user） |
| R3 | 5 条 | 2 条（system + 新 user） |

R3 仍能答出 R1、R2 给的两个数字（314、271），说明上下文留在上游会话里，没有丢。指纹对不上（客户端改写早期轮次）时退回全量。

### 8.2c Task 没有工具调用能力

`pa_task_client.py` / `pa_task_transport.py` 里 grep `tool` 零结果：Task 协议**没有工具槽位**。

所以它不会回调 `Write`/`Bash`/`Read`，也不能读写本地磁盘。所谓「文件能力」只是它在自己云端 Canvas 生成文件，返回 `http://googleusercontent.com/immersive_entry_chip/N`。

这个链接是 **WebSocket 端点**，带 cookie 直接请求：https → 404，http → `only HTTP/1.1 WebSocket upgrades are supported`。浏览器也打不开，只能在 Gemini 会话页里点 Canvas 面板的下载按钮。

网关侧处理：把这类 URL 换成会话页链接（`render_task_file_links`），否则用户拿到一个死链。

能真正操作文件的是普通 chat 模型 + tools 定义，两条链路要分开测。

### 8.3 两个已修的真实缺陷

1. **长连接撞令牌轮换**：SDK 自动刷新时 `close()` 旧 session，PA 长连接读到一半抛 `SessionClosed`，整个请求 500。修法：捕获后重新 `init()` 重投一次（`pa_task_client.generate_task`）。
2. **流式路径漏掉工具解析**：非流式把围栏解析成 `tool_use` 块，流式只发 `text_delta`、`stop_reason=end_turn`。真实客户端（走流式）拿到一段文本，工具循环直接断。修法：带 tools 时先缓冲，再按 `content_block_start(tool_use)` + `input_json_delta` 下发。

### 8.4 用 LLM 本体当客户端

脚本只能发请求和打印响应，判不了「模型是不是真的想调这个工具」。本次改为由 LLM 自己构造请求、读原始响应、执行工具、回填真实输出，5 轮修完一个真实 bug（pytest → Read → Write → 自查 → 如实报告 git 阻塞）。

通用做法见 skill：`dev/gateway-vibe-testing`。
