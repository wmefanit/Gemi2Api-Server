# COOKIE-KEEPER-001：独立 Cookie 保鲜服务与网关解耦方案

- **状态：** 进行中（方案已确认，按 TDD 实施）
- **适用分支：** `exp/vibe-ab-hydrogen-task-2`
- **目标：** 把“保存最新 Cookie、后台轮换 `__Secure-1PSIDTS`、判活与持久化”拆成一个独立轻量服务（`cookie_keeper.py`），成为全实例唯一可信的 Cookie 真相源；网关侧只负责用最新 Cookie 建连、并发调度与闲置活跃心跳，不再让 `gemini-webapi` 各自做黑盒轮换。

---

## 一、历史方案反复失效的根因

1. **三套数据源分裂，重启必然回退**
   - `main.py` 读取 `GEMINI_COOKIE_PATH/.cached_1psidts_{psid}.txt`（`load_cached_1psidts`），但全仓没有任何代码写过这个文件；
   - `gemini-webapi` 把轮换结果写进 `.cached_cookies_{psid}.json`，且在 `get_access_token` 里**缓存优先于调用方传入的新 Cookie**；
   - `admin.py:_drop_cookie_cache` 写死清理 `secrets/` 目录，遇到 `service.env` 自定义 `GEMINI_COOKIE_PATH` 时清不掉旧缓存。
2. **`RotateCookies` 携带了多余 Cookie 触发 401**
   - `cookie_pool.py` 把 `GEMINI_EXTRA_COOKIES`（`OSID`、`SID`、`SAPISID` 等）塞进 `GeminiClient`，而 `gemini-webapi` 的 `start_auto_refresh()` 直接复用该 `AsyncSession` 调 `RotateCookies`，部分账号/场景下会直接 401（SDK 自身 `get_access_token.py` 注释也已说明轮换只应带 `1PSID + 1PSIDTS`）。
3. **SDK 轮换循环脆断且无 429 退避**
   - 网络抖动、429 或 `account_status` 异常都会使 `start_auto_refresh()` 退出或反复撞墙；且多进程/多端口部署（如 `18081`、`18082`）各自轮换同一账号会互相踩踏。
4. **关闭 SDK `auto_refresh` 的连带影响**
   - `gemini-webapi` 把 `start_activity_watchdog`（每 60~120s 调一次 `_sync_activity`）绑在 `auto_refresh=True` 开关下。如果简单关掉 `auto_refresh`，闲置一夜会掉线。

---

## 二、总体架构与职责边界

```
  [浏览器扩展 / Admin面板 / .env]
                │
                ▼  POST /v1/cookies 或 /v1/cookies/sync
  ┌──────────────────────────────────────────┐
  │   Cookie Keeper (cookie_keeper.py:18089) │ ◄── 唯一 Cookie 真相源 + 磁盘原子持久化
  │   - 纯净 RotateCookies (仅带 1PSID+TS)   │
  │   - 429 Retry-After / 指数退避           │
  │   - 401/403 经 /app 探针复核再判死号     │
  └──────────────────────────────────────────┘
                │  GET /v1/cookies
                ▼
  ┌──────────────────────────────────────────┐
  │   Gateway (main.py + cookie_pool.py)     │
  │   - 本地 .keeper_fallback.json 兜底      │
  │   - client.init(auto_refresh=False)      │
  │   - 清理 SDK .cached_cookies_*.json      │
  │   - 自管活跃心跳 (_sync_activity)        │
  └──────────────────────────────────────────┘
```

### 1. Cookie Keeper 服务（`cookie_keeper.py`）
- **状态存储（`CookieKeeperStore`）**：原子写入 `secrets/cookie_keeper_state.json`（临时文件 + `0600` + `os.replace`）。
- **防重启回退与人工覆盖兼顾（`seed_psidts` 机制）**：
  - 记录每个账号初次导入时的 `seed_psidts`。
  - 重启加载 env/`COOKIES_FILE` 时：若配置里的 `psidts == seed_psidts`，说明用户没改配置，保留磁盘上自动轮换出的最新 `psidts`；若配置里的 `psidts != seed_psidts`，说明用户手动更换了 Cookie，以新配置覆盖并激活。
- **纯净轮换（`CookieRotator`）**：
  - 每次 `POST https://accounts.google.com/RotateCookies` 仅携带 `__Secure-1PSID` 和 `__Secure-1PSIDTS`，绝不带 `extra_cookies`。
  - 请求体 `[000,"-0000000000000000000"]`，单账号加锁且限制最小间隔 `>= 60s`。
  - `200` 拿到新 `__Secure-1PSIDTS`：立即落盘、递增 `version`、清零退避。
  - `429`：优先按 `Retry-After` 退避，否则 `60s * 2^n`（上限 `960s`），不判死号。
  - `401 / 403`：带完整 Cookie（含 `extras`）探测 `GET https://gemini.google.com/app`；仅当重定向登录页或缺少 `SNlM0e` 时才标 `auth_failed`（若缺 `OSID` 附带提示）；若 `/app` 仍可拿 `SNlM0e`，仅暂停轮换、保留现有可用 Cookie。
  - 网络 / TLS / 5xx：瞬时退避，绝不误杀账号。
- **HTTP 接口**：
  - `GET /health`：脱敏健康概览（状态、轮换时间、冷却时间、最后错误）。
  - `GET /v1/cookies` / `GET /v1/cookies/{psid}`：供网关拉取最新凭据。
  - `POST /v1/cookies`：单条/批量新增或更新 Cookie（支持 `cookie_raw` 自动拆解 `extras`），可选立即探活。
  - `POST /v1/cookies/sync`：兼容浏览器扩展定时推送 Cookie JSON。
  - `POST /v1/cookies/{psid}/rotate`：手动触发单账号立即轮换。
  - `DELETE /v1/cookies/{psid}`：移除账号。
  - 鉴权：配置 `COOKIE_SERVICE_TOKEN`（未配则回退 `API_KEY`）时校验 Bearer 或 `X-Cookie-Token`。

### 2. 网关对接（`cookie_keeper_client.py`、`cookie_pool.py`、`main.py`、`admin.py`、`pa_task_client.py`）
- 通过 `COOKIE_SERVICE_URL` 启用（未配置时完全兼容旧本地模式，不影响存量单测与部署）。
- **本地兜底**：每次成功拉取后原子缓存到 `GEMINI_COOKIE_PATH/.keeper_fallback.json`；Keeper 短暂不可达时使用内存/本地最后一份快照，网关不跟着挂。
- **彻底隔离 SDK 轮换与缓存**：
  - `CookiePool` 在 `keeper_client` 模式下传 `auto_refresh=False`（`pa_task_client.py` 重连时同步继承 `client.auto_refresh`）；
  - `init()` 前清理该账号在 `GEMINI_COOKIE_PATH` 下的 `.cached_cookies_{psid}.json`，防止 SDK 旧缓存盖掉 Keeper 最新值。
- **自管活跃心跳**：`CookiePool.keepalive_once()` 同步 Keeper 最新凭据（新值原地注入 `client.cookies` 避免打断长连接，`auth_failed` 修复后自动解冻），并对空闲超过 `activity_interval`（默认 `90s`）的活跃客户端调用 `_sync_activity()`。
- **管理面板联动**：`/admin/api/cookies`、`/admin/api/cookies-save-reinit` 同步推送到 Cookie Keeper；`/admin/api/status` 返回 `cookie_keeper` 健康状态；修复 `_drop_cookie_cache` 路径硬编码问题。

---

## 三、测试与验收标准

1. `tests/test_cookie_keeper.py`：覆盖原子持久化与 `seed_psidts` 覆盖规则、`RotateCookies` 仅带双 Cookie、429 退避、401/403 经 `/app` 复核、瞬时错误不误杀、60s 节流、HTTP 接口与扩展 `/v1/cookies/sync`、鉴权。
2. `tests/test_cookie_pool_keeper.py`：覆盖网关 `auto_refresh=False`、SDK 缓存清理、Keeper 宕机本地文件兜底、Keeper 轮换后原地同步 `1PSIDTS`、`auth_failed` 恢复、空闲 `_sync_activity()` 活跃心跳、`pa_task_client` 重连继承 `auto_refresh`。
3. 整仓离线测试 `pytest tests/`、`ruff check`、`git diff --check` 全部通过。
