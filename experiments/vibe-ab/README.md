# Hydrogen Task「vibe」实测：提示词对照 + 同一 Gemini 会话增量续聊

实验日期：2026-11-25（Asia/Shanghai）。所有调用都是离线脚本直连上游 SDK，**没有走线上 relay、没有改动生产代码**。

## 1. 要回答的问题

1. 换提示词能不能让 `gemini-4-hydrogen-task` 在编码任务里连续干活，不再中途谎报「工具不可用」？
2. 同一个上游 Gemini 会话只发增量（而不是每轮重发全部历史），在真实工具循环里是否成立、省多少？

## 2. 方法

统一任务：仓库里给一份 SafeLedger 起始实现 + 验收契约 README，要求补齐实现、加并发/幂等回归测试、跑全量测试、检查 `git diff`。三组对照共享同一个起始 tree（`a03b23acf26e…`）。

- **真实工具**：`read_file` / `write_file` / `run_command`，跑在 `bwrap` 隔离命名空间里，只挂载该次实验的临时仓库和只读 Python；无网络。
- **独立验收**：`harness/test_acceptance.py` 是与模型输出无关的 oracle 套件（30 项：并发、幂等、类型校验、快照隔离）。`harness/verify_run.py` 在 agent 跑完后重新在沙箱里执行仓库自带测试 + oracle，并校验 README 未被改动。
- **不看关键词**：判定只看 oracle 通过数和上游请求的真实 metadata（`[cid, rid, rcid]`）。

## 3. 结果

### 3.1 提示词对照（全量回放传输）

| 组 | 模型实际行为 | 轮数 | 工具调用 | oracle |
|---|---|---|---|---|
| `brief` 简洁提示词 | 首轮直接回「I seem to be encountering an error」，未调工具 | 1 | 0 | 13/30 |
| `structured` 分步骤提示词 | 同上，未调工具 | 1 | 0 | 13/30 |
| `client_bridge` 短工具协议（客户端执行） | 真实读了 README、列了目录；回传结果后第二轮超时 | 2 | 2 | 13/30 |

13/30 等于未改动的起始仓库基线，即三组都没有交付。

### 3.2 全量回放 vs 同会话增量

Task 版本在首轮就被上游挡住（见 3.3），拿不到 `cid`，因此增量对照改用同族普通 `gemini-4-hydrogen` 完成：

| 组 | 第 1 轮 | 第 2 轮 | 结果 |
|---|---|---|---|
| `hydrogen_replay` | 200，发 1476 B | APIError | 传输中断 |
| `hydrogen_delta` | 200，发 1476 B | 200，**实发 1454 B**（全量本应 3018 B） | 同一 `cid`，模型随后报错退出，未写代码 |

- 第二轮请求带上首轮的完整 `[cid, rid, rcid]`，上游 `response_ids[0]` 与首轮一致 → 确认是同一条会话。
- 只发增量时第二轮正文 **−51.8%**；两轮合计对比全量回放 **−34.8%**。
- 这是**请求正文体积**的节省，不是端到端 token/耗时结论。两组都没跑完编码任务（13/30）。

### 3.3 Task 首轮被拒（同连接对照）

`evidence/round3_task_admission.jsonl`：同一个 HTTP 连接、同一个已配置账号，先发普通 Hydrogen 再发 Task。

```
init            : user_status RPC = 1016 (UNAUTHENTICATED)，无 access token
normal_seed     : 200，metadata 齐全，回复 ACK ✅
task_seed       : 200，响应体仅 185 B，status_codes=[7]，error_codes=[1061]
                  response_ids 全空，连接被关闭，无 cid
```

上游仍返回 HTTP 200，但正文明说权限拒绝。**所以「HTTP 200 + 有回复」不能证明 Task 跑通**，必须看请求 `feature==40` 且返回了可续聊的 `cid`。

### 3.4 已知误判来源：重试会丢 Task 标记

`evidence/retry_audit.jsonl`：一次带 `current_retry=1` 的 Task 发送——

```
frame 1: feature=40   ← 真正的 Task 请求
frame 2: feature=null ← SDK 内部 close()+init() 换连接后重发，标记丢失
```
第 2 帧拿到了 `ACK` 和 `cid`。只看「有没有成功回复」会把这条普通 Chat 结果误记成 Task 成功。`gemini_wire.install()` 是绑在实例上的，SDK 重建 session 后新连接不会被改写。

### 3.5 历史通过案例（有交付，但证据不足）

`artifacts/safeledger-23turn/` 是更早一次 23 轮、32 次工具调用的产物，重验 **30/30 全过**，说明模型确实有能力交付。但那次：客户端自身误拒了 8 次工具调用（绝对路径、git 命令白名单），且没有逐轮抓包，无法证明全程是 Task。

## 4. 结论

- **换提示词有效但不够**：短工具协议能让模型真的开始读仓库，但没跑通「读→改→测→交付」闭环。
- **同会话增量可行且省流量**：普通 Hydrogen 上已用随机码对照 + 真实编码链路双重确认。
- **Task 目前不可测**：当前账号 `UNAUTHENTICATED`（1016），Task 请求被上游以权限码 7/1061 拒绝，拿不到首轮 `cid`。这是账号授权问题，不是提示词或客户端问题。

## 5. 复现

```bash
cd /mnt/data/code/Gemi2Api-Server
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD:$PWD/experiments/vibe-ab/harness"
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1

# 有界同连接对照：普通 Hydrogen 必须过，Task 才有意义
.venv/bin/python experiments/vibe-ab/harness/task_admission.py /tmp/admission.jsonl

# 编码链路：提示词 style × 传输模式
VIBE_MODEL=gemini-4-hydrogen PROMPT_STYLE=client_bridge VIBE_TRANSPORT=delta \
  VIBE_OUT=/tmp/out-delta .venv/bin/python experiments/vibe-ab/harness/run_hydrogen_vibe.py
.venv/bin/python experiments/vibe-ab/harness/verify_run.py <case-dir-name>
```

`run_hydrogen_vibe.py` 会用 `tempfile.mkdtemp` 建独立工作区并做 git 基线提交，`verify_run.py` 只接受 `/tmp/hydrogen-vibe-ab-*` 形态的路径。

## 6. 相关外部实现

- [`anojndr/gemini.google.com-to-openai-api`](https://github.com/anojndr/gemini.google.com-to-openai-api) — 确实按 `[cid, rid, rcid]` 绑定同一账号、只发新消息；但显式会话路径拒绝以 `tool` 消息结尾，不能直接接这个工具循环。
- [`ymf2317-tech/gemini-seeker`](https://github.com/ymf2317-tech/gemini-seeker) — 复用 SDK `ChatSession`，但仍每次发完整 prompt，不是增量方案。
