"""
Gemi2Api Server 管理面板后端
提供状态监控、配置管理、日志查看等功能
"""

import hashlib
import importlib.metadata
import os
import subprocess
import sys
import time
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from cookie_pool import drop_sdk_cookie_cache, load_extra_cookies, serialize_extra_cookies, split_cookie_bundle


def _get_version() -> str:
    try:
        return importlib.metadata.version("gemi2api-server")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


# 创建路由器
router = APIRouter(prefix="/admin", tags=["admin"])

# 全局状态跟踪
_start_time = time.time()
_request_log = deque(maxlen=100)  # 保留最近100条日志


def mask_cookie(value: str) -> str:
	"""对 Cookie 值进行脱敏显示：前4位 + *** + 后4位"""
	if not value or len(value) <= 8:
		return value or ""
	return value[:4] + "***" + value[-4:]


_stats = {
	"total_requests": 0,
	"error_count": 0,
	"total_response_time": 0.0,
}

# 管理面板会话存储 { token: expire_timestamp }
_admin_sessions = {}
SESSION_EXPIRE_HOURS = 12

# 环境变量路径
ENV_FILE = Path(__file__).parent / ".env"


class ConfigUpdate(BaseModel):
	"""配置更新请求"""

	host: Optional[str] = None
	port: Optional[int] = None
	api_key: Optional[str] = None
	gem_id: Optional[str] = None
	feature: Optional[str] = None
	enabled: Optional[bool] = None
	task_catchup_ttl_days: Optional[int] = None
	task_catchup_max_context_tokens: Optional[int] = None
	pool_scheduling_strategy: Optional[str] = None
	pool_5h_reserve_pct: Optional[float] = None


def log_request(method: str, path: str, status: int, response_time: float = 0):
	"""记录请求日志"""
	_stats["total_requests"] += 1
	_stats["total_response_time"] += response_time

	if status >= 400:
		_stats["error_count"] += 1

	_request_log.appendleft(
		{
			"time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
			"method": method,
			"path": path,
			"status": status,
			"response_time": round(response_time * 1000, 2),
		}
	)


def format_uptime(seconds: float) -> str:
	"""格式化运行时间"""
	days = int(seconds // 86400)
	hours = int((seconds % 86400) // 3600)
	minutes = int((seconds % 3600) // 60)

	if days > 0:
		return f"{days}天 {hours}小时"
	elif hours > 0:
		return f"{hours}小时 {minutes}分钟"
	else:
		return f"{minutes}分钟"


def read_env() -> dict:
	"""读取 .env 文件"""
	env_vars = {}
	if ENV_FILE.exists():
		with open(ENV_FILE, "r") as f:
			for line in f:
				line = line.strip()
				if line and not line.startswith("#") and "=" in line:
					key, _, value = line.partition("=")
					env_vars[key.strip()] = value.strip().strip('"').strip("'")
	return env_vars


def write_env(updates: dict):
	"""更新 .env 文件"""
	env_vars = read_env()
	env_vars.update(updates)

	with open(ENV_FILE, "w") as f:
		for key, value in env_vars.items():
			f.write(f'{key}="{value}"\n')


@router.get("/", response_class=HTMLResponse)
async def admin_page():
	"""返回管理面板页面"""
	html_path = Path(__file__).parent / "templates" / "admin.html"
	if html_path.exists():
		return HTMLResponse(content=html_path.read_text(encoding="utf-8"))
	return HTMLResponse(content="<h1>管理面板文件未找到</h1>", status_code=404)


class LoginRequest(BaseModel):
	"""登录请求"""

	api_key: str


def _generate_token(api_key: str) -> str:
	"""生成会话 token"""
	raw = f"{api_key}:{time.time()}:{os.urandom(16).hex()}"
	return hashlib.sha256(raw.encode()).hexdigest()


def _clean_expired_sessions():
	"""清理过期会话"""
	now = time.time()
	expired = [t for t, exp in _admin_sessions.items() if exp < now]
	for t in expired:
		del _admin_sessions[t]


@router.post("/api/login")
async def admin_login(req: LoginRequest):
	"""管理面板登录验证"""
	from main import API_KEY

	# 未配置 API_KEY 时不允许登录
	if not API_KEY:
		raise HTTPException(status_code=400, detail="未配置 API_KEY，管理面板不可用。请在 .env 中设置 API_KEY 后重启服务。")

	if req.api_key != API_KEY:
		raise HTTPException(status_code=401, detail="API_KEY 无效")

	# 生成 token，12小时有效
	_clean_expired_sessions()
	token = _generate_token(req.api_key)
	_admin_sessions[token] = time.time() + SESSION_EXPIRE_HOURS * 3600

	return {
		"success": True,
		"token": token,
		"expires_in": SESSION_EXPIRE_HOURS * 3600,
		"message": f"登录成功，会话有效期 {SESSION_EXPIRE_HOURS} 小时",
	}


@router.get("/api/check")
async def admin_check(token: str):
	"""检查会话是否有效"""
	_clean_expired_sessions()

	if token not in _admin_sessions:
		raise HTTPException(status_code=401, detail="会话无效或已过期")

	expire_at = _admin_sessions[token]
	remaining = int(expire_at - time.time())

	return {"valid": True, "remaining_seconds": remaining, "remaining_hours": round(remaining / 3600, 1)}


async def verify_admin_token(request: Request):
	"""验证管理面板 token 的依赖注入"""
	token = request.headers.get("X-Admin-Token") or request.query_params.get("token")
	if not token:
		raise HTTPException(status_code=401, detail="缺少管理面板 token")

	_clean_expired_sessions()
	if token not in _admin_sessions:
		raise HTTPException(status_code=401, detail="会话无效或已过期")

	return token


@router.get("/api/status")
async def get_status(token: str = Depends(verify_admin_token)):
	"""获取服务状态"""
	import main
	from main import (
		API_KEY,
		AUTO_DELETE_CHAT,
		DISABLE_BUILTIN_MODELS,
		ENABLE_THINKING,
		GEM_ID,
		HOST,
		HYDROGEN_FREE_ONLY,
		PORT,
		SECURE_1PSID,
		SECURE_1PSIDTS,
		TEMPORARY_CHAT,
	)

	# 检查 cookie 是否有效（简单检查是否存在）
	cookie_valid = bool(SECURE_1PSID and SECURE_1PSIDTS)

	# 多 Cookie 轮询池状态（没初始化就给空列表，不在这儿主动发请求）
	pool = getattr(main, "gemini_pool", None)
	pool_rows = pool.snapshot() if pool is not None else []
	if pool_rows:
		last_quota = getattr(main, "LAST_QUOTA", None)
		# 只有单账号时才把全局额度兜上去；多账号下每行额度必须各算各的，
		# 之前统一覆盖会把一个号的套餐贴到所有号上，面板显示全错。
		if last_quota and len(pool_rows) == 1 and not pool_rows[0].get("quota"):
			pool_rows[0]["quota"] = last_quota

	# 计算平均响应时间
	avg_response_time = 0
	if _stats["total_requests"] > 0:
		avg_response_time = round(_stats["total_response_time"] / _stats["total_requests"] * 1000, 2)

	# 计算错误率
	error_rate = 0
	if _stats["total_requests"] > 0:
		error_rate = round(_stats["error_count"] / _stats["total_requests"] * 100, 1)

	keeper_client = getattr(pool, "keeper_client", None) if pool is not None else None
	keeper_url = getattr(main, "COOKIE_SERVICE_URL", "")
	keeper_info = {
		"enabled": bool(keeper_url),
		"url": keeper_url,
		"reachable": getattr(keeper_client, "reachable", None) if keeper_client is not None else None,
		"last_sync_at": getattr(keeper_client, "last_sync_at", 0.0) if keeper_client is not None else 0.0,
		"last_error": getattr(keeper_client, "last_error", "") if keeper_client is not None else "",
	}

	return {
		"running": True,
		"uptime": format_uptime(time.time() - _start_time),
		"total_requests": _stats["total_requests"],
		"avg_response_time": avg_response_time,
		"error_rate": error_rate,
		"host": HOST,
		"port": PORT,
		"api_key_enabled": bool(API_KEY),
		"cookie_valid": cookie_valid,
		"cookie_count": len(pool_rows) or (1 if cookie_valid else 0),
		"cookie_accounts": pool_rows,
		"cookie_extra_names": sorted(load_extra_cookies().keys()),
		"cookie_keeper": keeper_info,
		"secure_1psid_masked": mask_cookie(SECURE_1PSID),
		"secure_1psidts_masked": mask_cookie(SECURE_1PSIDTS),
		"thinking_enabled": ENABLE_THINKING,
		"temporary_chat": TEMPORARY_CHAT,
		"auto_delete_chat": AUTO_DELETE_CHAT,
		"disable_builtin_models": DISABLE_BUILTIN_MODELS,
		"hydrogen_free_only": HYDROGEN_FREE_ONLY,
		"task_catchup_ttl_days": getattr(main, "TASK_CATCHUP_TTL_DAYS", 7),
		"task_catchup_max_context_tokens": getattr(main, "TASK_CATCHUP_MAX_CONTEXT_TOKENS", 0),
		"pool_scheduling_strategy": getattr(main, "POOL_SCHEDULING_STRATEGY", "expiry_first"),
		"pool_5h_reserve_pct": getattr(main, "POOL_5H_RESERVE_PCT", 3.0),
		"gem_id": GEM_ID,
		"version": _get_version(),
		"start_time": datetime.fromtimestamp(_start_time).strftime("%Y-%m-%d %H:%M:%S"),
	}


@router.post("/api/quota-refresh")
async def refresh_quota(token: str = Depends(verify_admin_token)):
	"""重新拉取每个账号的额度/套餐，并返回最新账号池快照。"""
	import main

	pool = getattr(main, "gemini_pool", None)
	if pool is None:
		return {"success": False, "message": "账号池尚未初始化（先发一次请求）", "cookie_accounts": []}

	updated = await main.fetch_all_slot_quotas(pool)
	rows = pool.snapshot()
	return {"success": updated > 0, "cookie_accounts": rows, "message": "" if updated > 0 else "额度获取失败（账号可能未登录或网络异常）"}


class AccountStandbyRequest(BaseModel):
	standby: bool


@router.post("/api/accounts/{account_index}/standby")
async def set_account_standby(account_index: int, body: AccountStandbyRequest, token: str = Depends(verify_admin_token)):
	"""在管理控制台一键切换账号的仅挂机（standby）状态，并立即同步回网关池。"""
	import main

	pool = getattr(main, "gemini_pool", None)
	if pool is None:
		return {"success": False, "message": "账号池尚未初始化", "cookie_accounts": []}
	keeper = getattr(pool, "keeper_client", None)
	if keeper is None:
		return {"success": False, "message": "未启用 Cookie Keeper（COOKIE_SERVICE_URL）", "cookie_accounts": pool.snapshot()}
	slots = getattr(pool, "slots", [])
	if account_index < 0 or account_index >= len(slots):
		raise HTTPException(status_code=404, detail="account not found")
	slot = slots[account_index]
	ok = await keeper.set_standby(slot.entry.psid, body.standby)
	if not ok:
		return {"success": False, "message": getattr(keeper, "last_error", "") or "切换仅挂机失败", "cookie_accounts": pool.snapshot()}
	await pool.sync_from_keeper()
	if not body.standby:
		slot.keeper_excluded = False
	return {"success": True, "standby": bool(body.standby), "cookie_accounts": pool.snapshot()}


class AccountLabelRequest(BaseModel):
	label: str = ""


@router.post("/api/accounts/{account_index}/label")
async def set_account_label(account_index: int, body: AccountLabelRequest, token: str = Depends(verify_admin_token)):
	"""在管理控制台修改账号备注名，并同步回 Cookie Keeper。"""
	import main
	from cookie_pool import CookieEntry

	pool = getattr(main, "gemini_pool", None)
	if pool is None:
		return {"success": False, "message": "账号池尚未初始化", "cookie_accounts": []}
	slots = getattr(pool, "slots", [])
	if account_index < 0 or account_index >= len(slots):
		raise HTTPException(status_code=404, detail="account not found")
	slot = slots[account_index]
	new_label = (body.label or "").strip()
	keeper = getattr(pool, "keeper_client", None)
	if keeper is not None:
		ok = await keeper.set_label(slot.entry.psid, new_label)
		if not ok:
			return {"success": False, "message": getattr(keeper, "last_error", "") or "修改备注失败", "cookie_accounts": pool.snapshot()}
	slot.entry = CookieEntry(slot.entry.psid, slot.entry.psidts, new_label)
	return {"success": True, "cookie_accounts": pool.snapshot()}


@router.get("/api/tasks")
async def get_tasks(limit: int = 60, token: str = Depends(verify_admin_token)):
	"""任务会话看板：正在生成的任务 + 已落库的会话断点，都标出承接账号。"""
	import main

	running = main.catchup_runtime_snapshot()
	sessions = main.catchup_sessions_snapshot(limit)
	return {
		"success": True,
		"running": running,
		"running_count": len(running),
		"sessions": sessions,
		"session_total": len(sessions),
	}


@router.get("/api/logs")
async def get_logs(token: str = Depends(verify_admin_token)):
	"""获取最近的日志"""
	return {"logs": list(_request_log)}


@router.post("/api/config")
async def update_config(config: ConfigUpdate, token: str = Depends(verify_admin_token)):
	"""更新配置"""

	# 更新功能开关
	if config.feature and config.enabled is not None:
		env_key = None
		if config.feature == "thinking":
			env_key = "ENABLE_THINKING"
		elif config.feature == "temporary":
			env_key = "TEMPORARY_CHAT"
		elif config.feature == "autoDelete":
			env_key = "AUTO_DELETE_CHAT"
		elif config.feature == "disableBuiltin":
			env_key = "DISABLE_BUILTIN_MODELS"
		elif config.feature == "hydrogenFreeOnly":
			env_key = "HYDROGEN_FREE_ONLY"

		if env_key:
			write_env({env_key: str(config.enabled).lower()})
			# 更新运行时变量
			if config.feature == "thinking":
				import main

				main.ENABLE_THINKING = config.enabled
			elif config.feature == "temporary":
				import main

				main.TEMPORARY_CHAT = config.enabled
			elif config.feature == "autoDelete":
				import main

				main.AUTO_DELETE_CHAT = config.enabled
			elif config.feature == "disableBuiltin":
				import main

				# /v1/models 每次请求读取模块全局，面板切换即时生效并持久化到 .env
				main.DISABLE_BUILTIN_MODELS = config.enabled
			elif config.feature == "hydrogenFreeOnly":
				import main

				main.HYDROGEN_FREE_ONLY = config.enabled
			return {"success": True, "message": f"功能 {config.feature} 已{'启用' if config.enabled else '禁用'}"}

	# 更新网络配置
	if config.host or config.port:
		updates = {}
		if config.host:
			updates["HOST"] = config.host
		if config.port:
			updates["PORT"] = str(config.port)
		if config.api_key is not None:
			updates["API_KEY"] = config.api_key
		write_env(updates)
		return {"success": True, "message": "配置已保存，重启服务后生效"}

	# 更新会话清理与上下文阈值配置（即时热生效）
	if config.task_catchup_ttl_days is not None or config.task_catchup_max_context_tokens is not None:
		import main

		updates = {}
		pruned = 0
		if config.task_catchup_ttl_days is not None:
			if config.task_catchup_ttl_days < 0:
				raise HTTPException(status_code=400, detail="历史会话保留天数不能为负数")
			updates["TASK_CATCHUP_TTL_DAYS"] = str(config.task_catchup_ttl_days)
			os.environ["TASK_CATCHUP_TTL_DAYS"] = str(config.task_catchup_ttl_days)
			main.TASK_CATCHUP_TTL_DAYS = config.task_catchup_ttl_days
		if config.task_catchup_max_context_tokens is not None:
			if config.task_catchup_max_context_tokens < 0:
				raise HTTPException(status_code=400, detail="单会话 Token 上限不能为负数")
			updates["TASK_CATCHUP_MAX_CONTEXT_TOKENS"] = str(config.task_catchup_max_context_tokens)
			os.environ["TASK_CATCHUP_MAX_CONTEXT_TOKENS"] = str(config.task_catchup_max_context_tokens)
			main.TASK_CATCHUP_MAX_CONTEXT_TOKENS = config.task_catchup_max_context_tokens
		write_env(updates)
		if config.task_catchup_ttl_days is not None and config.task_catchup_ttl_days > 0 and getattr(main, "TASK_CATCHUP_DB", ""):
			pruned = main.get_task_session_store(main.TASK_CATCHUP_DB).prune_expired(
				ttl_days=config.task_catchup_ttl_days,
				force=True,
			)
		suffix = f"（已清理 {pruned} 条过期会话）" if pruned else ""
		return {
			"success": True,
			"message": f"会话策略已保存并生效{suffix}",
			"task_catchup_ttl_days": main.TASK_CATCHUP_TTL_DAYS,
			"task_catchup_max_context_tokens": main.TASK_CATCHUP_MAX_CONTEXT_TOKENS,
		}

	# 更新账号池调度策略（即时热生效）
	if config.pool_scheduling_strategy is not None:
		import main
		from cookie_pool import normalize_scheduling_strategy
		raw_strat = config.pool_scheduling_strategy.strip().lower()
		if raw_strat not in ("expiry_first", "lru"):
			raise HTTPException(status_code=400, detail="调度策略只支持 expiry_first 或 lru")
		strategy = normalize_scheduling_strategy(raw_strat)
		write_env({"POOL_SCHEDULING_STRATEGY": strategy})
		os.environ["POOL_SCHEDULING_STRATEGY"] = strategy
		main.POOL_SCHEDULING_STRATEGY = strategy
		pool = getattr(main, "gemini_pool", None)
		if pool is not None:
			pool.scheduling_strategy = strategy
		label = "配额过期优先" if strategy == "expiry_first" else "传统均衡轮询 (LRU)"
		return {"success": True, "message": f"调度策略已切换为：{label}", "pool_scheduling_strategy": strategy}

	# 更新 5h 剩余额度保护阈值（即时热生效）
	if config.pool_5h_reserve_pct is not None:
		import math
		import main
		from cookie_pool import normalize_reserve_5h_pct
		raw_pct = config.pool_5h_reserve_pct
		if not math.isfinite(raw_pct) or raw_pct < 0 or raw_pct > 50:
			raise HTTPException(status_code=400, detail="5h 保护阈值必须在 0 到 50 之间")
		pct = normalize_reserve_5h_pct(raw_pct)
		formatted = str(int(pct)) if pct == int(pct) else str(pct)
		write_env({"POOL_5H_RESERVE_PCT": formatted})
		os.environ["POOL_5H_RESERVE_PCT"] = formatted
		main.POOL_5H_RESERVE_PCT = pct
		pool = getattr(main, "gemini_pool", None)
		if pool is not None:
			pct = pool.set_reserve_5h_pct(pct)
		msg = "已关闭 5h 提前换号保护" if pct <= 0 else f"5h 剩余保护阈值已设为 {formatted}%（命中即提前换号）"
		return {"success": True, "message": msg, "pool_5h_reserve_pct": pct}

	# 更新 API_KEY
	if config.api_key is not None:
		write_env({"API_KEY": config.api_key})
		return {"success": True, "message": "API_KEY 已更新"}

	raise HTTPException(status_code=400, detail="无效的配置请求")


@router.post("/api/config-save-restart")
async def save_config_and_restart(config: ConfigUpdate, token: str = Depends(verify_admin_token)):
	"""保存配置并重启服务（一步完成）"""
	env_updates = {}

	if config.host is not None:
		env_updates["HOST"] = config.host
	if config.port is not None:
		env_updates["PORT"] = str(config.port)
	if config.api_key is not None:
		env_updates["API_KEY"] = config.api_key
	if config.gem_id is not None:
		env_updates["GEM_ID"] = config.gem_id

	if env_updates:
		write_env(env_updates)

	# 重启服务
	try:
		python_path = sys.executable
		script_path = os.path.abspath(__file__).replace("admin.py", "main.py")

		subprocess.Popen(
			[python_path, script_path],
			cwd=os.path.dirname(script_path),
			stdout=subprocess.DEVNULL,
			stderr=subprocess.DEVNULL,
		)

		import main

		main.os._exit(0)
	except Exception as e:
		raise HTTPException(status_code=500, detail=f"重启失败: {str(e)}")


@router.post("/api/restart")
async def restart_service(token: str = Depends(verify_admin_token)):
	"""重启服务"""
	try:
		# 获取当前进程的命令行参数
		python_path = sys.executable
		script_path = os.path.abspath(__file__).replace("admin.py", "main.py")

		# 启动新进程
		subprocess.Popen(
			[python_path, script_path],
			cwd=os.path.dirname(script_path),
			stdout=subprocess.DEVNULL,
			stderr=subprocess.DEVNULL,
		)

		# 终止当前进程
		os._exit(0)
	except Exception as e:
		raise HTTPException(status_code=500, detail=f"重启失败: {str(e)}")


def _drop_cookie_cache(psid: str) -> None:
	"""删掉该账号留下的 cookie 缓存（含自定义 GEMINI_COOKIE_PATH / secrets / /tmp）。"""
	drop_sdk_cookie_cache(psid)


class CookieUpdate(BaseModel):
	"""Cookie 更新请求"""

	secure_1psid: str
	secure_1psidts: str
	cookie_raw: str = ""


@router.post("/api/cookies")
async def update_cookies(cookies: CookieUpdate, token: str = Depends(verify_admin_token)):
	"""更新 Gemini Cookie"""
	psid, psidts, extras = split_cookie_bundle(cookies.cookie_raw, cookies.secure_1psid, cookies.secure_1psidts)
	if not psid or not psidts:
		raise HTTPException(status_code=400, detail="Cookie 值不能为空：需要 __Secure-1PSID 和 __Secure-1PSIDTS")

	# 保存到 .env 文件
	updates = {
		"SECURE_1PSID": psid,
		"SECURE_1PSIDTS": psidts,
		"GEMINI_EXTRA_COOKIES": serialize_extra_cookies(extras),
	}
	write_env(updates)
	for _key, _val in updates.items():
		os.environ[_key] = _val
	_drop_cookie_cache(psid)

	# 更新运行时变量
	import main

	main.SECURE_1PSID = psid
	main.SECURE_1PSIDTS = psidts
	# 同步进进程环境：池子/图片代理都有读 os.environ 的路径，只改模块变量会拿到旧值


	# 同步推送到独立 Cookie Keeper（如已启用）
	keeper_ok = await main.push_cookie_to_keeper(psid=psid, psidts=psidts, extras=extras)

	# 仅增量新增/更新该账号槽位，不影响池中其它在线账号
	await main.upsert_pool_cookie(psid=psid, psidts=psidts, extras=extras, initialize=False)

	suffix = ""
	if keeper_ok is True:
		suffix = "（已同步 Cookie Keeper）"
	elif keeper_ok is False:
		suffix = "（注意：同步 Cookie Keeper 失败）"
	return {"success": True, "message": f"Cookie 已保存并生效{suffix}"}


@router.post("/api/cookies-save-reinit")
async def save_cookies_and_reinit(cookies: CookieUpdate, token: str = Depends(verify_admin_token)):
	"""保存 Cookie 并重新连接 Gemini（一步完成）"""
	psid, psidts, extras = split_cookie_bundle(cookies.cookie_raw, cookies.secure_1psid, cookies.secure_1psidts)
	if not psid or not psidts:
		raise HTTPException(status_code=400, detail="Cookie 值不能为空：需要 __Secure-1PSID 和 __Secure-1PSIDTS")

	# 保存到 .env 文件
	updates = {
		"SECURE_1PSID": psid,
		"SECURE_1PSIDTS": psidts,
		"GEMINI_EXTRA_COOKIES": serialize_extra_cookies(extras),
	}
	write_env(updates)
	for _key, _val in updates.items():
		os.environ[_key] = _val
	_drop_cookie_cache(psid)

	# 更新运行时变量
	import main

	main.SECURE_1PSID = psid
	main.SECURE_1PSIDTS = psidts
	# 同上：环境变量也要跟着改，否则重置后的池子还会读到旧 Cookie

	keeper_ok = await main.push_cookie_to_keeper(psid=psid, psidts=psidts, extras=extras, validate_login=True)

	suffix = ""
	if keeper_ok is True:
		suffix = "（已同步 Cookie Keeper）"
	elif keeper_ok is False:
		suffix = "（注意：同步 Cookie Keeper 失败）"

	try:
		# 仅增量新增/更新并初始化当前这 1 个账号，不动其它已在线账号
		slot = await main.upsert_pool_cookie(psid=psid, psidts=psidts, extras=extras, initialize=True)
		if slot and slot.client:
			return {"success": True, "message": f"Cookie 已保存，Gemini 重新连接成功{suffix}"}
		else:
			return {"success": False, "message": f"Cookie 已保存，但 Gemini 连接失败{suffix}"}
	except Exception as e:
		return {"success": False, "message": f"Cookie 已保存，但 Gemini 重连失败: {str(e)}{suffix}"}


@router.post("/api/reinit")
async def reinit_client(token: str = Depends(verify_admin_token)):
	"""重新初始化 Gemini 客户端"""
	import main

	# 关掉池里全部客户端，再按当前配置重建
	await main.reset_gemini_pool()

	# 尝试重新初始化（get_gemini_client 内部也会获取锁）
	try:
		client = await main.get_gemini_client()
		if client:
			return {"success": True, "message": "Gemini 客户端重新连接成功"}
		else:
			raise HTTPException(status_code=500, detail="客户端初始化返回空值")
	except Exception as e:
		raise HTTPException(status_code=500, detail=f"重新连接失败: {str(e)}")


# ===== Gemini Gems 管理 =====


class GemCreate(BaseModel):
	"""创建 Gem 请求"""

	name: str
	prompt: str
	description: str = ""


class GemUpdate(BaseModel):
	"""更新 Gem 请求（全量更新）"""

	name: str
	prompt: str
	description: str = ""


def _gem_to_dict(gem) -> dict:
	"""把 gemini_webapi.Gem 转成可序列化的 dict"""
	return {
		"id": getattr(gem, "id", ""),
		"name": getattr(gem, "name", ""),
		"description": getattr(gem, "description", None),
		"prompt": getattr(gem, "prompt", None),
		"predefined": getattr(gem, "predefined", False),
	}


@router.get("/api/gems")
async def list_gems(token: str = Depends(verify_admin_token)):
	"""列出所有 Gemini Gem（预置 + 自建）"""
	import main

	try:
		client = await main.get_gemini_client()
		if client is None:
			return {"success": False, "message": "Gemini 客户端未初始化", "gems": []}
		# include_hidden=True 拿到完整列表（含隐藏预置 gem）
		gem_jar = await client.fetch_gems(include_hidden=True)
		gems = [_gem_to_dict(g) for g in gem_jar]
		return {"success": True, "gems": gems, "current_gem_id": main.GEM_ID}
	except Exception as e:
		return {"success": False, "message": f"获取 Gem 列表失败: {str(e)}", "gems": [], "current_gem_id": getattr(main, "GEM_ID", "")}


@router.post("/api/gems")
async def create_gem(gem: GemCreate, token: str = Depends(verify_admin_token)):
	"""创建新的自定义 Gem"""
	import main

	if not gem.name or not gem.prompt:
		return {"success": False, "message": "name 和 prompt 不能为空"}

	try:
		client = await main.get_gemini_client()
		if client is None:
			return {"success": False, "message": "Gemini 客户端未初始化"}
		new_gem = await client.create_gem(name=gem.name, prompt=gem.prompt, description=gem.description or "")
		# 刷新缓存
		await client.fetch_gems(include_hidden=True)
		return {"success": True, "message": f"Gem '{gem.name}' 创建成功", "gem": _gem_to_dict(new_gem)}
	except Exception as e:
		return {"success": False, "message": f"创建 Gem 失败: {str(e)}"}


@router.put("/api/gems/{gem_id}")
async def update_gem(gem_id: str, gem: GemUpdate, token: str = Depends(verify_admin_token)):
	"""更新现有的自定义 Gem（全量更新）"""
	import main

	if not gem.name or not gem.prompt:
		return {"success": False, "message": "name 和 prompt 不能为空"}

	try:
		client = await main.get_gemini_client()
		if client is None:
			return {"success": False, "message": "Gemini 客户端未初始化"}
		updated = await client.update_gem(gem=gem_id, name=gem.name, prompt=gem.prompt, description=gem.description or "")
		# 刷新缓存（update_gem 不校验响应，靠重新 fetch 确认）
		await client.fetch_gems(include_hidden=True)
		return {"success": True, "message": f"Gem '{gem.name}' 更新成功", "gem": _gem_to_dict(updated)}
	except Exception as e:
		return {"success": False, "message": f"更新 Gem 失败: {str(e)}"}


@router.delete("/api/gems/{gem_id}")
async def delete_gem(gem_id: str, token: str = Depends(verify_admin_token)):
	"""删除自定义 Gem"""
	import main

	try:
		client = await main.get_gemini_client()
		if client is None:
			return {"success": False, "message": "Gemini 客户端未初始化"}
		await client.delete_gem(gem=gem_id)
		# 刷新缓存（delete_gem 不校验响应，靠重新 fetch 确认）
		await client.fetch_gems(include_hidden=True)
		# 如果删除的是当前激活的 Gem，清空 GEM_ID
		if getattr(main, "GEM_ID", "") == gem_id:
			write_env({"GEM_ID": ""})
			main.GEM_ID = ""
		return {"success": True, "message": "Gem 已删除"}
	except Exception as e:
		return {"success": False, "message": f"删除 Gem 失败: {str(e)}"}


@router.post("/api/gems/{gem_id}/activate")
async def activate_gem(gem_id: str, token: str = Depends(verify_admin_token)):
	"""激活指定 Gem 作为全局 system prompt（写 .env + 改运行时）"""
	import main

	# 空字符串表示取消激活
	target = gem_id if gem_id and gem_id.lower() not in ("none", "null", "0") else ""
	try:
		write_env({"GEM_ID": target})
		main.GEM_ID = target
		if target:
			return {"success": True, "message": f"已激活 Gem: {target}", "gem_id": target}
		else:
			return {"success": True, "message": "已取消 Gem 激活（使用默认行为）", "gem_id": ""}
	except Exception as e:
		return {"success": False, "message": f"激活 Gem 失败: {str(e)}"}


@router.post("/api/gems/deactivate")
async def deactivate_gem(token: str = Depends(verify_admin_token)):
	"""取消激活当前 Gem（清空 GEM_ID）"""
	import main

	try:
		write_env({"GEM_ID": ""})
		main.GEM_ID = ""
		return {"success": True, "message": "已取消 Gem 激活（使用默认行为）", "gem_id": ""}
	except Exception as e:
		return {"success": False, "message": f"取消激活失败: {str(e)}"}


def setup_middleware(app):
	"""设置请求日志中间件"""
	from starlette.middleware.base import BaseHTTPMiddleware
	from starlette.requests import Request

	class RequestLoggingMiddleware(BaseHTTPMiddleware):
		async def dispatch(self, request: Request, call_next):
			start = time.time()

			# 跳过静态资源和管理面板的请求
			path = request.url.path
			if path.startswith("/admin") or path.startswith("/static"):
				return await call_next(request)

			response = await call_next(request)

			# 记录 API 请求
			if path.startswith("/v1/"):
				duration = time.time() - start
				log_request(request.method, path, response.status_code, duration)

			return response

	app.add_middleware(RequestLoggingMiddleware)
