# CPA Antigravity 接入共用账号池（共用池版）合并与开启指南

> 面向 `feat/cpa-antigravity-unified-pool` 分支的维护者。
> 主仓库侧已完成并上线：`exp/vibe-ab-hydrogen-task-3` 提交 `d3a16b6`。
> 本文件只是说明，**cpa 分支尚未被改动**。

---

## 1. 主仓库侧已做了什么

提交 `d3a16b6` —— `feat(keeper): 多网关共用账号池时共享 429 冷却与失效即时报修`

| 文件 | 改动 |
|------|------|
| `cookie_keeper.py` | `AccountRecord` 新增 `bucket_cooldowns`（按模型桶记 429 冷却截止时间，落盘、过期自动清）；新增 `POST /v1/cookies/{psid}/cooldown`、`POST /v1/cookies/{psid}/report_auth_failed`；`rotate_account` 拆出 `_rotate_account_locked` 供报修复用同一把账号锁 |
| `cookie_keeper_client.py` | 新增 `report_cooldown()`、`report_auth_failed()` |
| `cookie_pool.py` | 同步账号时一并拉取 `bucket_cooldowns` 写入本地冷却；本地 429 / auth_failed 异步上报 Keeper；报修后若 Keeper 已刷出新 Cookie 就地更新槽位并恢复可用 |
| `tests/test_cookie_pool_keeper.py` | 新增 2 个用例（冷却上报/落盘/报修节流、网关同步与上报链路） |

**Keeper 端已经在跑新代码**，cpa 侧不需要自己再起一个 keeper：

- `18089` Cookie Keeper：PID 23810，`{"ok":true,"total":7,"active":7,"cooldown":0,"auth_failed":0}`
- `18081` 网关：PID 23888，`Cookie 池已装载 7 个账号（模式=CookieKeeper(http://127.0.0.1:18089)）`

---

## 2. 怎么合并

### 2.1 一条命令

```bash
cd /mnt/data/code/Gemi2Api-Server-cpa
git fetch my
git cherry-pick d3a16b6
```

（`d3a16b6` 在 `my/exp/vibe-ab-hydrogen-task-3` 上；若本地没有，先 `git fetch my exp/vibe-ab-hydrogen-task-3`。）

### 2.2 冲突情况（已预演）

用 `git merge-tree --write-tree feat/cpa-antigravity-unified-pool d3a16b6` 预演过：

- **无冲突**，`cookie_pool.py` 自动合并成功（两侧改动落在不同位置）
- 合并后两侧逻辑都在：cpa 的 `slot_kind` / `cpa_antigravity` / `allow_cpa` 保留，主仓库新增的 `report_cooldown` / `_schedule_keeper_auth_report` / `bucket_cooldowns` 也在
- 合并结果整仓测试：**188 passed, 1 skipped**

> 预演只用了临时工作树，已删除；`feat/cpa-antigravity-unified-pool` 当前仍是 `2f14ee3`，零改动。

### 2.3 合并后必须确认的一点

`cookie_pool.py` 里上报冷却/失效时都要跳过 CPA 槽位，判据是：

```python
getattr(slot, "slot_kind", "gemini_web") == "gemini_web"
```

CPA 槽位的 `psid` 形如 `cpa:{auth_index}`，不会出现在 Keeper 返回的账号列表里，**不会被 Keeper 同步或上报影响**。合并后跑一遍确认：

```bash
/mnt/data/code/Gemi2Api-Server/.venv/bin/python -m pytest tests/test_cpa_antigravity.py tests/test_cookie_pool_keeper.py
```

---

## 3. 怎么开启（共用池版）

### 3.1 前置

- cpa 实例**不要**自己起 `cookie_keeper`，直接连主仓库的 `18089`
- `18089` 监听 `0.0.0.0:18089`；同机用 `127.0.0.1`，跨机用主仓库内网 IP
- cpa 工作树目前**没有 `.env`、没有 `.venv`**，需要先准备（可直接复用主仓库的 `.venv`）

### 3.2 必须配的环境变量

| 变量 | 值 | 说明 |
|------|-----|------|
| `COOKIE_SERVICE_URL` | `http://127.0.0.1:18089` | **不配就退化成「本地自管」，只会读 `.env` 里那 1 个 `SECURE_1PSID`，面板看起来像账号全没了** |
| `COOKIE_SERVICE_TOKEN` | 与主仓库 `.env` 的 `API_KEY` / `COOKIE_SERVICE_TOKEN` 一致 | keeper 侧 `load_dotenv(override=False)`，token 取 `COOKIE_SERVICE_TOKEN` 或 `API_KEY`；不一致会 401 |
| `GEMINI_COOKIE_PATH` | cpa 自己的目录（如 `secrets/cpa-pool/cache`） | 写 `.keeper_fallback.json` 和 SDK 缓存，**不能和 18081 共用** |
| `TASK_CATCHUP_DB` | cpa 自己的 sqlite（如 `secrets/cpa-pool/catchup.sqlite`） | 任务断点库，**不能和 18081 共用** |
| `CPA_BASE_URL` / `CPA_API_KEY` / `CPA_MANAGEMENT_KEY` | 原有 CPA 配置 | 与本次改动无关 |

可选：`COOKIE_ACTIVITY_INTERVAL`、`COOKIE_EAGER_INIT` 等沿用 18081 profile 的值即可。

### 3.3 启动

`scripts/run_task_catchup_service.py` 里的 profile 路径是**写死给 18081 的**，cpa 不能直接用。两种做法：

> **端口必须换：两套要并行，`18081` 已被主网关占用（PID 23888）。**
> 同一台机器上两个进程绑同一个端口会直接 `EADDRINUSE` 起不来。
> **`18082` 当前空闲**，cpa 用它即可（只有跨机部署才沿用 18081）。

```bash
# 做法 A：直接 uvicorn + 自带 env（推荐，最少改动）
cd /mnt/data/code/Gemi2Api-Server-cpa
set -a && . ./secrets/cpa-pool/service.env && set +a
setsid nohup /mnt/data/code/Gemi2Api-Server/.venv/bin/python -m uvicorn main:app \
  --host 0.0.0.0 --port 18082 --timeout-graceful-shutdown 5 \
  > /tmp/gemi2api_cpa.log 2>&1 < /dev/null &
```

```bash
# 做法 B：照 18081 的样子给 cpa 写一个独立 runner（校验 profile 路径后再 execve），端口写 18082
```

> 常驻服务必须 `setsid` 脱离会话，否则会被 DSH web 重启连带杀掉。

### 3.4 验证（不要打真实后端请求，读日志/查接口）

```bash
# 1. 启动日志必须出现「模式=CookieKeeper」，且账号数 = 7
grep -E 'Cookie 池|startup complete' /tmp/gemi2api_cpa.log

# 2. 端口落在 18082，且 18081 仍是主网关
ss -ltnp | grep -E ':(18081|18082)\b'

# 3. keeper 侧账号仍然健康
curl -s http://127.0.0.1:18089/health | head -c 200

# 4. 共享冷却是否生效：keeper 返回的账号里应带 bucket_cooldowns 字段
curl -s -H "Authorization: Bearer <token>" http://127.0.0.1:18089/v1/cookies | head -c 400
```

---

## 4. 共用后仍然存在的边界

1. **并发占槽各自内存**：`18089` 只同步 Cookie、冷却截止时间、账号元数据（standby / tier / label / email），**不管理并发租约**。两边同时高并发仍可能各自独立判断，但撞到 429 后冷却会立刻共享，不再重复撞墙。
2. **CPA 槽位完全独立**：`cpa_antigravity` 槽位不参与 Keeper 同步，也不受共享冷却影响。
3. **本地文件必须隔离**：`GEMINI_COOKIE_PATH`、`TASK_CATCHUP_DB` 各用各的目录，否则互相覆盖兜底缓存和任务数据库。
4. **`unparsed_tool_calls.jsonl` 走相对路径**（`secrets/`），两个工作区目录分开即天然隔离；若以后改成绝对路径要重新检查。
5. **Keeper 单点**：`18089` 挂了，两边都会回退到各自的 `.keeper_fallback.json` 快照（各自独立，所以要隔离目录）。
