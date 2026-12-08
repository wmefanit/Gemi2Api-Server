"""独立 Cookie 保鲜服务（Cookie Keeper）。

把“保存最新 Cookie、后台轮换 ``__Secure-1PSIDTS``、判活与持久化”从各个网关实例拆出来，
作为单一真相源运行，解决多实例踩踏、SDK 缓存覆盖新配置、以及带多余 Cookie 调
``RotateCookies`` 触发 401 的老问题。

核心原则：
1. 调 ``accounts.google.com/RotateCookies`` 时 **只带** ``__Secure-1PSID`` 和
   ``__Secure-1PSIDTS``，绝不混入 ``OSID`` / ``SID`` 等额外 Cookie。
2. 429 只按 ``Retry-After`` / 指数退避冷却，绝不误判死号。
3. 401/403 不直接判死刑，带完整 Cookie 调一次 ``gemini.google.com/app`` 探针复核；
   确认跳登录页或无 ``SNlM0e`` 才标 ``auth_failed``。
4. 通过 ``seed_psidts`` 区分“配置未改重启（保留磁盘轮换出来的新值）”与“用户手动换了配置
   Cookie（用新配置覆盖）”。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import re
import tempfile
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol

import httpx
import uvicorn
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from cookie_pool import (
	CookieEntry,
	extract_email_from_html,
	load_cookie_entries,
	load_extra_cookies,
	mask_email,
	mask_secret,
	split_cookie_bundle,
)
from google_session import (
	build_chrome_session,
	build_google_cookie_jar,
	is_restriction_url,
	probe_gemini_app,
)

load_dotenv(override=False)

logger = logging.getLogger("cookie_keeper")
if not logger.handlers:
	logging.basicConfig(
		level=os.environ.get("LOG_LEVEL", "INFO").upper(),
		format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
	)

ROTATE_COOKIES_URL = "https://accounts.google.com/RotateCookies"
GEMINI_APP_URL = "https://gemini.google.com/app"
ROTATE_BODY = '[000,"-0000000000000000000"]'
TS_COOKIE_NAMES = ("__Secure-1PSIDTS", "__Secure-3PSIDTS", "__Secure-1PSIDRTS", "__Secure-3PSIDRTS")


def sync_ts_cookies(rec: "AccountRecord", psidts: str) -> None:
	"""把轮换出的新值同步到同族的 1PSIDTS / 3PSIDTS / 1PSIDRTS / 3PSIDRTS。

	Google 对这四个 Cookie 下发的都是同一串；只更新 1PSIDTS 会让 RTS 一直是旧值，
	RTS 一过期上游就只回 200、不再下发新值，随后整个会话被判失效。
	"""
	if not psidts:
		return
	for key in TS_COOKIE_NAMES:
		if key in rec.extras:
			rec.extras[key] = psidts


def normalize_tier(raw: Any) -> str:
	"""把各处不同的档位写法归一成 free / paid / unknown。

	只记录事实，不做取号策略：免费号能不能跑某个模型，由取号方按请求判断。
	"""
	text = str(raw or "").strip().lower()
	if not text:
		return "unknown"
	if "ultra" in text or "pro" in text or text in ("paid", "plus", "advanced"):
		return "paid"
	if "free" in text or text in ("basic", "anonymous", "guest"):
		return "free"
	return "unknown"


ROTATE_HEADERS = {
	"Content-Type": "application/json",
	"Origin": "https://accounts.google.com",
}
_SNLM0E_RE = re.compile(r'"SNlM0e":\s*"([^"]+)"')
_ALLOWED_GOOGLE_DOMAINS = ("google.com", "gemini.google.com", "accounts.google.com")

STATUS_ACTIVE = "active"
STATUS_COOLDOWN = "cooldown"
STATUS_AUTH_FAILED = "auth_failed"
STATUS_RESTRICTED = "restricted"
UNUSABLE_STATUSES = frozenset({STATUS_AUTH_FAILED, STATUS_RESTRICTED})


def _clone_record(rec: "AccountRecord") -> "AccountRecord":
	return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras), "bucket_cooldowns": dict(rec.bucket_cooldowns)})


def _env_float(name: str, default: float) -> float:
	raw = (os.environ.get(name) or "").strip()
	if not raw:
		return default
	try:
		return float(raw)
	except ValueError:
		return default


def default_state_file() -> str:
	explicit = (os.environ.get("COOKIE_KEEPER_STATE_FILE") or "").strip()
	if explicit:
		return explicit
	base = (os.environ.get("GEMINI_COOKIE_PATH") or "").strip() or os.path.join(
		os.path.dirname(os.path.abspath(__file__)),
		"secrets",
	)
	return os.path.join(base, "cookie_keeper_state.json")


@dataclass
class AccountRecord:
	"""单个账号在 Cookie Keeper 中的持久化状态。"""

	psid: str
	psidts: str
	seed_psidts: str = ""
	extras: Dict[str, str] = field(default_factory=dict)
	label: str = ""
	email: str = ""
	tier: str = "unknown"  # free | paid | unknown，只记事实，不做取号策略
	tier_label: str = ""
	standby: bool = False  # True 时仅后台保鲜，不向网关出号
	status: str = "active"  # active | cooldown | auth_failed | restricted（Google 侧限制/停用，需人工解锁后启用）
	version: int = 1
	consecutive_429: int = 0
	consecutive_errors: int = 0
	unchanged_streak: int = 0
	last_alert_at: float = 0.0
	cooldown_until: float = 0.0
	bucket_cooldowns: Dict[str, float] = field(default_factory=dict)
	last_rotated_at: float = 0.0
	last_checked_at: float = 0.0
	updated_at: float = field(default_factory=time.time)
	last_error: str = ""

	@property
	def name(self) -> str:
		return self.label or mask_secret(self.psid)

	def is_restricted(self) -> bool:
		return self.status == STATUS_RESTRICTED

	def is_unusable(self) -> bool:
		return self.status in UNUSABLE_STATUSES

	def to_public_dict(self, include_secrets: bool = True) -> Dict[str, Any]:
		now = time.time()
		active_buckets = {
			str(k): round(float(v), 3)
			for k, v in (self.bucket_cooldowns or {}).items()
			if k and isinstance(v, (int, float)) and float(v) > now
		}
		data: Dict[str, Any] = {
			"label": self.name,
			"email_masked": mask_email(self.email) if self.email else "",
			"psid_masked": mask_secret(self.psid),
			"psidts_masked": mask_secret(self.psidts),
			"has_osid": bool(self.extras.get("OSID") or self.extras.get("__Secure-OSID")),
			"extra_cookie_names": sorted(self.extras.keys()),
			"tier": self.tier,
			"tier_label": self.tier_label,
			"standby": bool(self.standby),
			"status": self.status,
			"version": self.version,
			"consecutive_429": self.consecutive_429,
			"consecutive_errors": self.consecutive_errors,
			"unchanged_streak": self.unchanged_streak,
			"last_alert_at": self.last_alert_at,
			"cooldown_until": self.cooldown_until,
			"cooldown_remaining": round(max(0.0, self.cooldown_until - time.time()), 1),
			"bucket_cooldowns": active_buckets,
			"last_rotated_at": self.last_rotated_at,
			"last_checked_at": self.last_checked_at,
			"updated_at": self.updated_at,
			"last_error": self.last_error,
		}
		if include_secrets:
			data["email"] = self.email
			data["psid"] = self.psid
			data["psidts"] = self.psidts
			data["extras"] = dict(self.extras)
		return data


@dataclass
class RotateHttpResult:
	status_code: int = 0
	new_psidts: str = ""
	retry_after: Optional[float] = None
	error: Optional[BaseException] = None


@dataclass
class ProbeResult:
	status_code: int = 0
	authenticated: bool = False
	has_snlm0e: bool = False
	redirected_login: bool = False
	detail: str = ""
	email: str = ""
	final_url: str = ""
	error: Optional[BaseException] = None


class KeeperTransport(Protocol):
	async def post_rotate(self, psid: str, psidts: str) -> RotateHttpResult: ...

	async def probe_app(self, psid: str, psidts: str, extras: Dict[str, str]) -> ProbeResult: ...

	async def close(self) -> None: ...


class CurlCffiKeeperTransport:
	"""基于 curl_cffi 的默认真实传输层，走 Chrome TLS 指纹与可选代理。"""

	def __init__(self, proxy: Optional[str] = None, timeout: float = 30.0):
		self.proxy = (proxy or "").strip() or None
		self.timeout = float(timeout)

	def _build_session(self):
		return build_chrome_session(proxy=self.proxy, timeout=self.timeout)

	async def post_rotate(self, psid: str, psidts: str) -> RotateHttpResult:
		# 关键：RotateCookies 只能携带 1PSID + 1PSIDTS，混入其它 Cookie 容易 401
		jar = build_google_cookie_jar(psid, psidts)
		try:
			async with self._build_session() as session:
				session.cookies.update(jar)
				response = await session.post(
					ROTATE_COOKIES_URL,
					headers=ROTATE_HEADERS,
					data=ROTATE_BODY,
				)
				retry_after = _parse_retry_after(response.headers.get("Retry-After"))
				new_psidts = ""
				for cookie in session.cookies.jar:
					if cookie.name == "__Secure-1PSIDTS" and cookie.value:
						new_psidts = cookie.value
						break
				if not new_psidts and hasattr(response, "cookies") and response.cookies:
					new_psidts = response.cookies.get("__Secure-1PSIDTS") or ""
				return RotateHttpResult(
					status_code=int(response.status_code),
					new_psidts=str(new_psidts or "").strip(),
					retry_after=retry_after,
				)
		except Exception as exc:
			return RotateHttpResult(error=exc)

	async def probe_app(self, psid: str, psidts: str, extras: Dict[str, str]) -> ProbeResult:
		res = await probe_gemini_app(psid, psidts, extras, proxy=self.proxy, timeout=self.timeout)
		if res.error is not None:
			return ProbeResult(error=res.error)
		email = extract_email_from_html(res.html) if res.authenticated or not res.redirected_login else ""
		return ProbeResult(
			status_code=res.status_code,
			authenticated=res.authenticated,
			has_snlm0e=res.has_snlm0e,
			redirected_login=res.redirected_login,
			email=email,
			detail=res.detail,
			final_url=res.final_url,
		)

	async def close(self) -> None:
		return None


def _parse_retry_after(raw: Optional[str]) -> Optional[float]:
	if not raw:
		return None
	text = raw.strip()
	if not text:
		return None
	try:
		seconds = float(text)
		return max(1.0, seconds)
	except ValueError:
		return None


class CookieKeeperStore:
	"""带磁盘原子持久化的账号状态存储。"""

	def __init__(self, state_file: Optional[str] = None):
		self.state_file = Path(state_file or default_state_file())
		self._lock = threading.RLock()
		self._accounts: Dict[str, AccountRecord] = {}
		self._load()

	def _load(self) -> None:
		if not self.state_file.is_file():
			return
		try:
			payload = json.loads(self.state_file.read_text(encoding="utf-8"))
		except Exception as exc:
			logger.warning("读取 Cookie Keeper 状态文件失败（%s）：%s", self.state_file, exc)
			return
		items = payload.get("accounts") if isinstance(payload, dict) else None
		if not isinstance(items, list):
			return
		with self._lock:
			for raw in items:
				if not isinstance(raw, dict):
					continue
				psid = str(raw.get("psid") or "").strip()
				psidts = str(raw.get("psidts") or "").strip()
				if not psid or not psidts:
					continue
				extras = {
					str(k): str(v)
					for k, v in (raw.get("extras") or {}).items()
					if isinstance(k, str) and isinstance(v, str) and k and v
				}
				raw_buckets = raw.get("bucket_cooldowns") or {}
				now_ts = time.time()
				bucket_cooldowns = (
					{
						str(k): float(v)
						for k, v in raw_buckets.items()
						if isinstance(k, str) and k and isinstance(v, (int, float)) and float(v) > now_ts
					}
					if isinstance(raw_buckets, dict)
					else {}
				)
				self._accounts[psid] = AccountRecord(
					psid=psid,
					psidts=psidts,
					seed_psidts=str(raw.get("seed_psidts") or ""),
					extras=extras,
					label=str(raw.get("label") or ""),
					email=str(raw.get("email") or ""),
					tier=normalize_tier(raw.get("tier") or raw.get("tier_label")),
					tier_label=str(raw.get("tier_label") or ""),
					standby=bool(raw.get("standby") or False),
					status=str(raw.get("status") or "active"),
					version=int(raw.get("version") or 1),
					consecutive_429=int(raw.get("consecutive_429") or 0),
					consecutive_errors=int(raw.get("consecutive_errors") or 0),
					cooldown_until=float(raw.get("cooldown_until") or 0.0),
					bucket_cooldowns=bucket_cooldowns,
					last_rotated_at=float(raw.get("last_rotated_at") or 0.0),
					last_checked_at=float(raw.get("last_checked_at") or 0.0),
					updated_at=float(raw.get("updated_at") or time.time()),
					last_error=str(raw.get("last_error") or ""),
				)

	def _save_locked(self) -> None:
		self.state_file.parent.mkdir(parents=True, exist_ok=True)
		payload = {
			"schema": 1,
			"updated_at": time.time(),
			"accounts": [asdict(rec) for rec in self._accounts.values()],
		}
		data = json.dumps(payload, ensure_ascii=False, indent=2)
		fd, tmp_name = tempfile.mkstemp(
			prefix=".cookie_keeper_",
			suffix=".tmp",
			dir=str(self.state_file.parent),
		)
		try:
			with os.fdopen(fd, "w", encoding="utf-8") as fh:
				fh.write(data)
			os.chmod(tmp_name, 0o600)
			os.replace(tmp_name, self.state_file)
		except Exception:
			try:
				os.unlink(tmp_name)
			except OSError:
				pass
			raise

	def list_accounts(self, include_unhealthy: bool = True, include_standby: bool = True) -> List[AccountRecord]:
		with self._lock:
			# 用 asdict 复制：手写字段列表漏掉过 tier，导致 /health 显示档位永远是 unknown
			records = [
				_clone_record(rec)
				for rec in self._accounts.values()
				if (include_unhealthy or not rec.is_unusable()) and (include_standby or not rec.standby)
			]
		return records

	def get(self, psid: str) -> Optional[AccountRecord]:
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			return _clone_record(rec)

	def seed_entry(
		self,
		entry: CookieEntry,
		*,
		extras: Optional[Dict[str, str]] = None,
		tier: str = "",
		tier_label: str = "",
	) -> AccountRecord:
		"""启动种子导入：保留已轮换新值，但若配置显式换了新 Cookie 则覆盖。"""
		now = time.time()
		clean_extras = {
			k: v
			for k, v in (extras or {}).items()
			if k and v and k not in ("__Secure-1PSID", "__Secure-1PSIDTS")
		}
		with self._lock:
			existing = self._accounts.get(entry.psid)
			if existing is None:
				rec = AccountRecord(
					psid=entry.psid,
					psidts=entry.psidts,
					seed_psidts=entry.psidts,
					extras=clean_extras,
					label=entry.label,
					tier=normalize_tier(tier or tier_label),
					tier_label=tier_label,
					status="active",
					version=1,
					updated_at=now,
				)
				self._accounts[entry.psid] = rec
				self._save_locked()
				return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

			changed = False
			if entry.label and entry.label != existing.label and not existing.label:
				existing.label = entry.label
				changed = True
			# 档位也是配置事实：显式给了就以配置为准（人工可纠正自动探测的误判）
			new_tier = normalize_tier(tier or tier_label)
			if new_tier != "unknown" and new_tier != existing.tier:
				existing.tier = new_tier
				existing.tier_label = tier_label or existing.tier_label
				changed = True
			elif tier_label and tier_label != existing.tier_label:
				existing.tier_label = tier_label
				changed = True
			if clean_extras and clean_extras != existing.extras:
				merged = dict(existing.extras)
				merged.update(clean_extras)
				if merged != existing.extras:
					existing.extras = merged
					changed = True

			# 只有配置中的 1PSIDTS 相比上次 seed 发生真实变化时才覆盖磁盘值；
			# 否则保留服务运行期自动轮换出的更新 1PSIDTS。
			if entry.psidts and entry.psidts != existing.seed_psidts:
				existing.seed_psidts = entry.psidts
				if entry.psidts != existing.psidts:
					existing.psidts = entry.psidts
					existing.status = "active"
					existing.consecutive_429 = 0
					existing.consecutive_errors = 0
					existing.cooldown_until = 0.0
					existing.last_error = ""
					existing.version += 1
					existing.updated_at = now
				changed = True

			if changed:
				self._save_locked()
			return AccountRecord(**{**asdict(existing), "extras": dict(existing.extras)})

	def upsert(
		self,
		*,
		psid: str,
		psidts: str,
		extras: Optional[Dict[str, str]] = None,
		label: str = "",
		replace_extras: bool = False,
		tier: str = "",
		tier_label: str = "",
		standby: Optional[bool] = None,
	) -> AccountRecord:
		"""人工/扩展/面板提交新 Cookie：立即激活并持久化。"""
		now = time.time()
		clean_extras = {
			k: v
			for k, v in (extras or {}).items()
			if k and v and k not in ("__Secure-1PSID", "__Secure-1PSIDTS")
		}
		with self._lock:
			existing = self._accounts.get(psid)
			if existing is None:
				rec = AccountRecord(
					psid=psid,
					psidts=psidts,
					seed_psidts=psidts,
					extras=clean_extras,
					label=label,
					tier=normalize_tier(tier or tier_label),
					tier_label=tier_label,
					standby=bool(standby) if standby is not None else False,
					status="active",
					version=1,
					updated_at=now,
				)
				self._accounts[psid] = rec
				self._save_locked()
				return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

			if replace_extras:
				merged_extras = clean_extras
			else:
				merged_extras = dict(existing.extras)
				merged_extras.update(clean_extras)

			cred_changed = psidts != existing.psidts or merged_extras != existing.extras
			existing.psidts = psidts
			existing.extras = merged_extras
			if label:
				existing.label = label
			new_tier = normalize_tier(tier or tier_label)
			if new_tier != "unknown":
				existing.tier = new_tier
			if tier_label:
				existing.tier_label = tier_label
			if standby is not None:
				existing.standby = bool(standby)
			status_changed = existing.status != STATUS_ACTIVE
			existing.status = STATUS_ACTIVE
			existing.consecutive_429 = 0
			existing.consecutive_errors = 0
			existing.cooldown_until = 0.0
			existing.last_error = ""
			if cred_changed or status_changed:
				existing.version += 1
				existing.updated_at = now
			self._save_locked()
			return AccountRecord(**{**asdict(existing), "extras": dict(existing.extras)})

	def update_extras_only(self, psid: str, extras: Dict[str, str]) -> Optional[AccountRecord]:
		clean_extras = {
			k: v
			for k, v in (extras or {}).items()
			if k and v and k not in ("__Secure-1PSID", "__Secure-1PSIDTS")
		}
		if not clean_extras:
			return self.get(psid)
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			merged = dict(rec.extras)
			merged.update(clean_extras)
			if merged != rec.extras:
				rec.extras = merged
				rec.version += 1
				rec.updated_at = time.time()
				self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def record_rotation_success(self, psid: str, new_psidts: str, now: Optional[float] = None) -> Optional[AccountRecord]:
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if rec.is_restricted():
				# 存储层硬守卫：restricted 运维态禁止被任何轮换路径洗白成 active
				return _clone_record(rec)
			rec.last_checked_at = ts
			rec.last_rotated_at = ts
			rec.status = STATUS_ACTIVE
			rec.consecutive_429 = 0
			rec.consecutive_errors = 0
			rec.cooldown_until = 0.0
			rec.last_error = ""
			if new_psidts and new_psidts != rec.psidts:
				rec.psidts = new_psidts
				sync_ts_cookies(rec, new_psidts)
				rec.version += 1
				rec.updated_at = ts
			rec.unchanged_streak = 0
			self._save_locked()
			return _clone_record(rec)

	def record_rotation_unchanged(self, psid: str, note: str, now: Optional[float] = None) -> Optional[AccountRecord]:
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if rec.is_restricted():
				return _clone_record(rec)
			rec.last_checked_at = ts
			rec.last_rotated_at = ts
			rec.last_error = note
			rec.unchanged_streak += 1
			# 上游连续不给新值，通常是 __Secure-1PSIDRTS 已过期：会话还没死，但已经无法续期
			if rec.unchanged_streak == 2:
				logger.warning(
					"账号 %s 连续 %s 次未拿到新 1PSIDTS：__Secure-1PSIDRTS 可能已过期，建议尽快重新导出 Cookie",
					rec.name, rec.unchanged_streak,
				)
			self._save_locked()
			return _clone_record(rec)

	def record_cooldown(
		self,
		psid: str,
		*,
		delay: float,
		reason: str,
		is_429: bool = False,
		now: Optional[float] = None,
	) -> Optional[AccountRecord]:
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if rec.is_restricted():
				return _clone_record(rec)
			rec.last_checked_at = ts
			if is_429:
				rec.consecutive_429 += 1
			else:
				rec.consecutive_errors += 1
			rec.status = STATUS_COOLDOWN
			rec.cooldown_until = ts + max(1.0, delay)
			rec.last_error = reason[:300]
			self._save_locked()
			return _clone_record(rec)

	def record_recovered(
		self,
		psid: str,
		note: str = "",
		now: Optional[float] = None,
		*,
		allow_from_restricted: bool = False,
	) -> Optional[AccountRecord]:
		"""判活通过后把账号放回 active。

		之前 auth_failed 是单向状态：一旦误判就再也不会被巡检到，只能人工重导。
		restricted 必须由人工解锁后通过 allow_from_restricted=True 显式放行，禁止自动恢复。
		"""
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if rec.is_restricted() and not allow_from_restricted:
				return _clone_record(rec)
			status_changed = rec.status != STATUS_ACTIVE
			rec.status = STATUS_ACTIVE
			rec.cooldown_until = 0.0
			rec.consecutive_429 = 0
			rec.consecutive_errors = 0
			rec.unchanged_streak = 0
			rec.last_checked_at = ts
			rec.last_error = note[:300]
			if status_changed:
				rec.version += 1
			rec.updated_at = ts
			self._save_locked()
			return _clone_record(rec)

	def record_auth_failed(self, psid: str, reason: str, now: Optional[float] = None) -> Optional[AccountRecord]:
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if rec.is_restricted():
				return _clone_record(rec)
			rec.last_checked_at = ts
			rec.status = STATUS_AUTH_FAILED
			rec.cooldown_until = 0.0
			rec.last_error = reason[:300]
			rec.version += 1
			rec.updated_at = ts
			self._save_locked()
			return _clone_record(rec)

	def record_restricted(self, psid: str, reason: str, now: Optional[float] = None) -> Optional[AccountRecord]:
		"""账号被 Google 限制/停用：转入运维态，停止出号，等人工解锁后再启用。"""
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			rec.last_checked_at = ts
			rec.status = STATUS_RESTRICTED
			rec.cooldown_until = 0.0
			rec.last_error = reason[:300]
			rec.version += 1
			rec.updated_at = ts
			self._save_locked()
			return _clone_record(rec)

	def record_recheck_inconclusive(self, psid: str, now: Optional[float] = None) -> Optional[AccountRecord]:
		ts = time.time() if now is None else now
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			rec.last_checked_at = ts
			self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def set_tier(self, psid: str, tier_label: str) -> Optional[AccountRecord]:
		"""记录探测到的账号档位事实（不改变可用状态）。"""
		normalized = normalize_tier(tier_label)
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if normalized == "unknown" and not tier_label:
				return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})
			if normalized != rec.tier or (tier_label and tier_label != rec.tier_label):
				rec.tier = normalized
				rec.tier_label = tier_label or rec.tier_label
				rec.updated_at = time.time()
				self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def set_email(self, psid: str, email: str) -> Optional[AccountRecord]:
		cleaned = (email or "").strip()
		if not cleaned or "@" not in cleaned:
			return self.get(psid)
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if cleaned != rec.email:
				rec.email = cleaned
				rec.updated_at = time.time()
				self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def set_label(self, psid: str, label: str) -> Optional[AccountRecord]:
		cleaned = (label or "").strip()
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			if cleaned != rec.label:
				rec.label = cleaned
				rec.updated_at = time.time()
				self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def set_standby(self, psid: str, standby: bool) -> Optional[AccountRecord]:
		"""切换账号的仅保鲜不出号（standby）标记。"""
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			rec.standby = bool(standby)
			self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras)})

	def record_bucket_cooldown(
		self,
		psid: str,
		bucket: str,
		cooldown_until: float,
		*,
		reason: str = "",
		now: Optional[float] = None,
	) -> Optional[AccountRecord]:
		"""记录网关上报的分桶 429 冷却截止时间，供多网关共享避让。"""
		ts = time.time() if now is None else float(now)
		clean_bucket = (bucket or "all").strip() or "all"
		target_until = float(cooldown_until or 0.0)
		with self._lock:
			rec = self._accounts.get(psid)
			if rec is None:
				return None
			cleaned = {
				str(k): float(v)
				for k, v in (rec.bucket_cooldowns or {}).items()
				if k and float(v) > ts
			}
			changed = len(cleaned) != len(rec.bucket_cooldowns)
			if target_until > ts:
				prev = cleaned.get(clean_bucket, 0.0)
				if target_until > prev:
					cleaned[clean_bucket] = target_until
					changed = True
			rec.bucket_cooldowns = cleaned
			if changed:
				if reason and not rec.last_error:
					rec.last_error = reason[:300]
				rec.updated_at = ts
				self._save_locked()
			return AccountRecord(**{**asdict(rec), "extras": dict(rec.extras), "bucket_cooldowns": dict(rec.bucket_cooldowns)})

	def delete(self, psid: str) -> bool:
		with self._lock:
			removed = self._accounts.pop(psid, None)
			if removed is not None:
				self._save_locked()
				return True
			return False


class CookieKeeperService:
	"""Cookie 保鲜调度器：单账号加锁、节流、退避与复核。"""

	def __init__(
		self,
		store: CookieKeeperStore,
		transport: KeeperTransport,
		*,
		rotate_interval: float = 570.0,
		min_rotate_interval: float = 60.0,
		jitter_seconds: float = 90.0,
		recheck_interval: float = 1800.0,
		app_probe_interval: float = 900.0,
		confirm_probe_attempts: int = 3,
		confirm_probe_delay: float = 3.0,
		time_fn=time.time,
		sleep_fn=asyncio.sleep,
	):
		self.store = store
		self.transport = transport
		self.recheck_interval = max(60.0, recheck_interval)
		self.app_probe_interval = max(60.0, float(app_probe_interval))
		self.rotate_interval = max(60.0, float(rotate_interval))
		self.min_rotate_interval = max(1.0, float(min_rotate_interval))
		self.jitter_seconds = max(0.0, float(jitter_seconds))
		self.confirm_probe_attempts = max(1, int(confirm_probe_attempts))
		self.confirm_probe_delay = max(0.0, float(confirm_probe_delay))
		self._time_fn = time_fn
		self._sleep_fn = sleep_fn
		self._account_locks: Dict[str, asyncio.Lock] = {}
		self._next_rotate_at: Dict[str, float] = {}
		self._recheck_failures: Dict[str, int] = {}
		self._last_app_probe: Dict[str, float] = {}
		self._bg_task: Optional[asyncio.Task] = None
		self._stop_event = asyncio.Event()

	def _recheck_interval_for(self, psid: str) -> float:
		steps = (120.0, 300.0, 900.0, self.recheck_interval)
		idx = min(self._recheck_failures.get(psid, 0), len(steps) - 1)
		return min(self.recheck_interval, steps[idx])

	async def _confirm_auth_failed_probe(self, rec: AccountRecord, psidts: str) -> ProbeResult:
		"""判死前连续探活确认，避免单次网络/页面抖动误杀账号。"""
		probe = ProbeResult()
		for attempt in range(self.confirm_probe_attempts):
			probe = await self.transport.probe_app(rec.psid, psidts, rec.extras)
			if probe.authenticated:
				return probe
			if probe.error is not None or probe.status_code >= 500 or probe.status_code == 429:
				return probe
			if attempt + 1 < self.confirm_probe_attempts and self.confirm_probe_delay > 0:
				await self._sleep_fn(self.confirm_probe_delay)
		return probe

	def _sample_interval(self) -> float:
		jitter = random.uniform(-self.jitter_seconds, self.jitter_seconds) if self.jitter_seconds else 0.0
		return max(self.min_rotate_interval, self.rotate_interval + jitter)

	def _phase_stagger(self, psid: str, window: float) -> float:
		if self.jitter_seconds <= 0 or window <= 0:
			return 0.0
		digest = hashlib.sha256(psid.encode("utf-8")).digest()
		ratio = int.from_bytes(digest[:4], "big") / 0xFFFFFFFF
		return ratio * window

	def _ensure_due_at(self, rec: AccountRecord, now: float) -> float:
		due_at = self._next_rotate_at.get(rec.psid)
		if due_at is not None:
			return due_at
		if rec.last_rotated_at > 0:
			due_at = rec.last_rotated_at + self._sample_interval()
			if due_at <= now:
				# 重启时多个账号同时到期，按账号哈希错峰打散，避免同秒齐发
				due_at = now + self._phase_stagger(rec.psid, min(90.0, self.rotate_interval * 0.15))
		else:
			# 首次加入巡检的账号按独立相位错开，避免批量导入后同秒打上游
			due_at = now + self._phase_stagger(rec.psid, min(300.0, self.rotate_interval * 0.5))
		self._next_rotate_at[rec.psid] = due_at
		return due_at

	def _lock_for(self, psid: str) -> asyncio.Lock:
		lock = self._account_locks.get(psid)
		if lock is None:
			lock = asyncio.Lock()
			self._account_locks[psid] = lock
		return lock

	def seed_from_env(self) -> List[AccountRecord]:
		"""从现有环境变量 / COOKIES_FILE 导入种子账号。"""
		single_psid = (os.environ.get("SECURE_1PSID") or "").strip()
		single_psidts = (os.environ.get("SECURE_1PSIDTS") or "").strip()
		extras = load_extra_cookies()
		entries = load_cookie_entries(single=(single_psid, single_psidts) if (single_psid or single_psidts) else None)
		seeded: List[AccountRecord] = []
		for idx, entry in enumerate(entries):
			entry_extras: Dict[str, str] = {}
			if extras and ((single_psid and entry.psid == single_psid) or (len(entries) == 1 and idx == 0)):
				entry_extras = extras
			seeded.append(self.store.seed_entry(entry, extras=entry_extras))
		return seeded

	async def rotate_account(self, psid: str, *, force: bool = False) -> Dict[str, Any]:
		async with self._lock_for(psid):
			return await self._rotate_account_locked(psid, force=force)

	async def _rotate_account_locked(self, psid: str, *, force: bool = False) -> Dict[str, Any]:
		rec = self.store.get(psid)
		if rec is None:
			raise KeyError(f"账号不存在：{mask_secret(psid)}")

		now = self._time_fn()
		if rec.status == "restricted":
			# 被 Google 限制/停用的账号严禁通过轮换洗白回 active，必须人工解锁后调 /enable
			return {"psid_masked": mask_secret(psid), "action": "restricted", "reason": rec.last_error or "restricted", "account": rec}
		if not force:
			if rec.status == "auth_failed":
				return {"psid_masked": mask_secret(psid), "action": "skipped", "reason": "auth_failed", "account": rec}
			if rec.cooldown_until > now:
				return {"psid_masked": mask_secret(psid), "action": "skipped", "reason": "cooldown", "account": rec}
			if rec.last_rotated_at > 0 and (now - rec.last_rotated_at) < self.min_rotate_interval:
				return {"psid_masked": mask_secret(psid), "action": "skipped", "reason": "too_frequent", "account": rec}

		self._next_rotate_at[psid] = now + self._sample_interval()
		res = await self.transport.post_rotate(rec.psid, rec.psidts)
		if res.error is not None:
			delay = self._error_backoff(rec.consecutive_errors)
			updated = self.store.record_cooldown(
				psid,
				delay=delay,
				reason=f"轮换网络异常（{res.error}）",
				is_429=False,
				now=now,
			)
			logger.warning("账号 %s 轮换网络异常，冷却 %.0fs：%s", rec.name, delay, res.error)
			return {"psid_masked": mask_secret(psid), "action": "cooldown", "reason": str(res.error), "account": updated}

		if res.status_code == 200:
			if res.new_psidts and res.new_psidts != rec.psidts:
				updated = self.store.record_rotation_success(psid, res.new_psidts, now=now)
				logger.info("账号 %s 1PSIDTS 轮换成功（version=%s）", rec.name, updated.version if updated else "?")
				restricted = await self._detect_restriction(updated or rec, now=now)
				if restricted is not None:
					return {"psid_masked": mask_secret(psid), "action": "restricted",
							"reason": restricted.last_error, "account": restricted}
				return {"psid_masked": mask_secret(psid), "action": "rotated", "changed": True, "account": updated}
			# 200 但没下发新值：会话可能已经死了（上游对失效会话也照回 200）。
			# 必须探活复核，不能当成"轮换正常"，否则面板一直显示正常、网关却全是 401。
			probe = await self._confirm_auth_failed_probe(rec, res.new_psidts or rec.psidts)
			if probe.email:
				self.store.set_email(psid, probe.email)
			if probe.authenticated:
				note = "RotateCookies 返回 200，1PSIDTS 未变化（会话仍有效）"
				if rec.unchanged_streak >= 1:
					# 连续两次拿不到新值：会话还活着但已经续不动了，面板要直接提示重导
					note = f"上游连续拒绝轮换（1PSIDTS 未变化 {rec.unchanged_streak + 1} 次），Cookie 已无法续期，请重新导出"
				updated = self.store.record_rotation_unchanged(psid, note, now=now)
				logger.info("账号 %s 轮换返回 200 但 1PSIDTS 未变化，/app 复核登录态有效", rec.name)
				return {"psid_masked": mask_secret(psid), "action": "unchanged", "account": updated}
			if probe.error is not None or probe.status_code >= 500 or probe.status_code == 429:
				delay = self._error_backoff(rec.consecutive_errors)
				reason = f"1PSIDTS 未变化且 /app 复核异常：{probe.error or probe.status_code}"
				updated = self.store.record_cooldown(psid, delay=delay, reason=reason, is_429=(probe.status_code == 429), now=now)
				logger.warning("账号 %s %s，暂不判死号，冷却 %.0fs", rec.name, reason, delay)
				return {"psid_masked": mask_secret(psid), "action": "cooldown", "reason": reason, "account": updated}
			has_osid = bool(rec.extras.get("OSID") or rec.extras.get("__Secure-OSID"))
			osid_hint = "" if has_osid else "（缺少 OSID，请导出完整 Cookie）"
			# 只有明确的登录跳转/401/403 才算死号。单纯"页面里没有 SNlM0e"不可靠：
			# 实测同一份 Cookie 在网关侧生成请求是正常的，误判会把好号直接停用。
			hard_failure = probe.redirected_login or probe.status_code in (401, 403)
			if not hard_failure:
				# /app 没拿到令牌不等于会话坏了：实测这类账号照样能正常对话。
				# 只记一笔说明，不改状态、不进冷却——否则会把好号挡在轮询之外。
				reason = f"1PSIDTS 未变化且 /app 复核未取到会话令牌（{probe.detail}），维持可用{osid_hint}"
				updated = self.store.record_rotation_unchanged(psid, reason, now=now)
				logger.warning("账号 %s %s", rec.name, reason)
				return {"psid_masked": mask_secret(psid), "action": "unchanged", "reason": reason, "account": updated}
			reason = f"1PSIDTS 未变化且 /app 确认未登录：{probe.detail}{osid_hint}"
			updated = self._record_unusable(psid, probe, reason, now=now)
			self._recheck_failures[psid] = 0
			await self._alert(f"账号 {rec.name} 已停用", reason)
			logger.error("账号 %s 登录已失效：%s", rec.name, reason)
			return {"psid_masked": mask_secret(psid), "action": "auth_failed", "reason": reason, "account": updated}

		if res.status_code == 429:
			delay = res.retry_after if res.retry_after is not None else self._rate_limit_backoff(rec.consecutive_429)
			updated = self.store.record_cooldown(
				psid,
				delay=delay,
				reason=f"RotateCookies 触发 429 限流，退避 {delay:.0f}s",
				is_429=True,
				now=now,
			)
			logger.warning("账号 %s 轮换触发 429，退避 %.0fs", rec.name, delay)
			return {"psid_masked": mask_secret(psid), "action": "rate_limited", "delay": delay, "account": updated}

		if res.status_code in (401, 403):
			probe = await self._confirm_auth_failed_probe(rec, rec.psidts)
			if probe.email:
				self.store.set_email(psid, probe.email)
			if probe.error is not None or (probe.status_code >= 500 or probe.status_code == 429):
				delay = self._error_backoff(rec.consecutive_errors)
				reason = f"RotateCookies 返回 {res.status_code}，/app 复核异常：{probe.error or probe.status_code}"
				updated = self.store.record_cooldown(psid, delay=delay, reason=reason, is_429=(probe.status_code == 429), now=now)
				logger.warning("账号 %s %s，暂不判死号，冷却 %.0fs", rec.name, reason, delay)
				return {"psid_masked": mask_secret(psid), "action": "cooldown", "reason": reason, "account": updated}

			if probe.authenticated:
				delay = self.rotate_interval
				reason = f"RotateCookies 返回 {res.status_code}，但 /app 登录态仍有效，保留现有 Cookie 并暂停轮换"
				updated = self.store.record_cooldown(psid, delay=delay, reason=reason, is_429=False, now=now)
				logger.warning("账号 %s %s", rec.name, reason)
				return {"psid_masked": mask_secret(psid), "action": "rotate_rejected_session_alive", "account": updated}

			has_osid = bool(rec.extras.get("OSID") or rec.extras.get("__Secure-OSID"))
			osid_hint = "" if has_osid else "（缺少 OSID，请导出完整 Cookie）"
			reason = f"RotateCookies {res.status_code} 且 /app 确认未登录：{probe.detail}{osid_hint}"
			updated = self._record_unusable(psid, probe, reason, now=now)
			self._recheck_failures[psid] = 0
			await self._alert(f"账号 {rec.name} 已停用", reason)
			return {"psid_masked": mask_secret(psid), "action": "auth_failed", "reason": reason, "account": updated}

		delay = self._error_backoff(rec.consecutive_errors)
		reason = f"RotateCookies 返回 HTTP {res.status_code}"
		updated = self.store.record_cooldown(psid, delay=delay, reason=reason, is_429=False, now=now)
		logger.warning("账号 %s %s，冷却 %.0fs", rec.name, reason, delay)
		return {"psid_masked": mask_secret(psid), "action": "cooldown", "reason": reason, "account": updated}

	def _record_unusable(self, psid: str, probe: ProbeResult, reason: str, *, now: float) -> AccountRecord:
		# 同样是「用不了」，被 Google 限制/停用和 Cookie 过期要分开：前者必须人工解锁
		if is_restriction_url(probe.final_url):
			return self.store.record_restricted(psid, f"Google 账号受限/停用：{reason}", now=now)
		return self.store.record_auth_failed(psid, reason, now=now)

	async def _detect_restriction(self, rec: AccountRecord, *, now: float) -> Optional[AccountRecord]:
		# 轮换成功不代表账号可用：Google 停用/限制后 RotateCookies 照样回 200。
		# 所以按间隔补一次 /app 探活，命中限制页就把账号转成运维态，停止出号。
		last = self._last_app_probe.get(rec.psid, 0.0)
		if now - last < self.app_probe_interval:
			return None
		self._last_app_probe[rec.psid] = now
		probe = await self.transport.probe_app(rec.psid, rec.psidts, rec.extras)
		if probe.email:
			self.store.set_email(rec.psid, probe.email)
		if probe.error is not None:
			return None
		if not is_restriction_url(probe.final_url):
			return None
		reason = f"Google 账号受限/停用：{probe.detail}"
		updated = self.store.record_restricted(rec.psid, reason, now=now)
		await self._alert(f"账号 {rec.name} 已转入运维态", reason)
		logger.error("账号 %s %s，已停止出号，解锁后需手动启用", rec.name, reason)
		return updated

	async def enable_account(self, psid: str) -> Dict[str, Any]:
		# 人工解锁后调用：只探活一次，通过就放回 active，否则保持运维态
		async with self._lock_for(psid):
			rec = self.store.get(psid)
			if rec is None:
				raise KeyError(f"账号不存在：{mask_secret(psid)}")
			probe = await self.transport.probe_app(rec.psid, rec.psidts, rec.extras)
			if probe.email:
				self.store.set_email(psid, probe.email)
			now = self._time_fn()
			self._last_app_probe[psid] = now
			if probe.authenticated:
				updated = self.store.record_recovered(psid, "人工启用：探活通过", now=now, allow_from_restricted=True)
				self._recheck_failures.pop(psid, None)
				await self._alert(f"账号 {rec.name} 已启用", "人工启用探活通过，重新参与轮换")
				return {"psid_masked": mask_secret(psid), "action": "enabled", "account": updated}
			reason = f"人工启用失败：{probe.detail or probe.error}"
			updated = self.store.record_restricted(psid, reason, now=now)
			return {"psid_masked": mask_secret(psid), "action": "restricted", "reason": reason, "account": updated}

	async def probe_account(self, psid: str) -> ProbeResult:
		rec = self.store.get(psid)
		if rec is None:
			raise KeyError(f"账号不存在：{mask_secret(psid)}")
		return await self.transport.probe_app(rec.psid, rec.psidts, rec.extras)

	async def tick_once(self) -> List[Dict[str, Any]]:
		"""巡检一次：正常账号到期轮换，被判失效的账号定期复核并自动恢复。"""
		now = self._time_fn()
		results: List[Dict[str, Any]] = []
		for rec in self.store.list_accounts(include_unhealthy=True):
			if rec.status == "restricted":
				# 被 Google 限制/停用的账号：不轮换、不自动恢复，等人工解锁后调 /enable
				continue
			if rec.status == "auth_failed":
				# 单向状态会让一次误判永久废掉账号，所以失效号也要按间隔复查
				if now - max(rec.last_checked_at, rec.last_alert_at) < self._recheck_interval_for(rec.psid):
					continue
				results.append(await self.recheck_account(rec.psid))
				continue
			if rec.cooldown_until > now:
				continue
			due_at = self._ensure_due_at(rec, now)
			if now < due_at:
				continue
			try:
				results.append(await self.rotate_account(rec.psid))
			except Exception as exc:
				logger.exception("轮换账号 %s 时发生未预期异常：%s", rec.name, exc)
		return results

	async def recheck_account(self, psid: str) -> Dict[str, Any]:
		"""复核一个被判失效的账号：探活通过就恢复，不再需要人工重导。"""
		async with self._lock_for(psid):
			rec = self.store.get(psid)
			if rec is None:
				raise KeyError(f"账号不存在：{mask_secret(psid)}")
			probe = await self.transport.probe_app(rec.psid, rec.psidts, rec.extras)
			if probe.email:
				self.store.set_email(psid, probe.email)
			now = self._time_fn()
			if probe.authenticated:
				updated = self.store.record_recovered(psid, "定期复核已恢复登录态", now=now)
				self._recheck_failures.pop(psid, None)
				await self._alert(f"账号 {rec.name} 已恢复", "定期复核通过，重新参与轮换")
				return {"psid_masked": mask_secret(psid), "action": "recovered", "account": updated}
			if probe.error is None and (probe.redirected_login or probe.status_code in (401, 403)):
				self._record_unusable(psid, probe, f"复核仍未登录：{probe.detail}", now=now)
				self._recheck_failures[psid] = self._recheck_failures.get(psid, 0) + 1
				return {"psid_masked": mask_secret(psid), "action": "auth_failed", "reason": probe.detail}
			# 探活本身不可靠（网络/风控页）：保留原状态，等下一轮
			self.store.record_recheck_inconclusive(psid, now=now)
			self._recheck_failures[psid] = self._recheck_failures.get(psid, 0) + 1
			logger.info("账号 %s 复核未能确认状态（%s），保持现状", rec.name, probe.detail)
			return {"psid_masked": mask_secret(psid), "action": "unknown", "reason": probe.detail}

	async def report_auth_failed(self, psid: str, reason: str = "") -> Dict[str, Any]:
		"""网关发现账号疑似失效时即时报修：节流后立即强刷/探活，避免多网关干等下轮巡检。"""
		async with self._lock_for(psid):
			rec = self.store.get(psid)
			if rec is None:
				raise KeyError(f"账号不存在：{mask_secret(psid)}")
			now = self._time_fn()
			if rec.status == "restricted":
				return {"psid_masked": mask_secret(psid), "action": "restricted", "reason": rec.last_error, "account": rec}
			if rec.status == "auth_failed":
				return {"psid_masked": mask_secret(psid), "action": "auth_failed", "reason": rec.last_error, "account": rec}
			if rec.last_rotated_at > 0 and (now - rec.last_rotated_at) < 15.0:
				return {"psid_masked": mask_secret(psid), "action": "recent_rotation", "account": rec}
			return await self._rotate_account_locked(psid, force=True)

	async def report_restricted(self, psid: str, reason: str = "") -> Dict[str, Any]:
		"""网关检测到账号被 Google 限制/停用时即时上报，立即转入运维态停止出号。"""
		async with self._lock_for(psid):
			rec = self.store.get(psid)
			if rec is None:
				raise KeyError(f"账号不存在：{mask_secret(psid)}")
			if rec.status == "restricted":
				return {"psid_masked": mask_secret(psid), "action": "restricted", "reason": rec.last_error, "account": rec}
			now = self._time_fn()
			text = (reason or "").strip() or "网关检测到 Google 账号受限/停用"
			if not text.startswith("Google 账号受限/停用"):
				text = f"Google 账号受限/停用：{text}"
			updated = self.store.record_restricted(psid, text, now=now)
			await self._alert(f"账号 {rec.name} 已转入运维态", text)
			logger.error("账号 %s %s，已停止出号，解锁后需手动启用", rec.name, text)
			return {"psid_masked": mask_secret(psid), "action": "restricted", "reason": text, "account": updated}

	async def _alert(self, title: str, text: str) -> None:
		"""账号状态变化告警一次：写日志 + 落文件 + 可选 webhook。"""
		logger.error("%s：%s", title, text)
		line = f"{time.strftime('%F %T')} {title} {text}"
		try:
			path = Path(os.environ.get("COOKIE_ALERT_LOG") or "secrets/cookie_alerts.log")
			path.parent.mkdir(parents=True, exist_ok=True)
			with path.open("a", encoding="utf-8") as fh:
				fh.write(line + "\n")
		except Exception as exc:
			logger.warning("写告警文件失败：%s", exc)
		hook = (os.environ.get("COOKIE_ALERT_WEBHOOK") or "").strip()
		if not hook:
			return
		try:
			async with httpx.AsyncClient(timeout=8.0) as client:
				await client.post(hook, json={"title": title, "text": text})
		except Exception as exc:
			logger.warning("推送告警 webhook 失败：%s", exc)

	async def start_background(self, poll_interval: float = 15.0) -> None:
		if self._bg_task is not None and not self._bg_task.done():
			return
		self._stop_event.clear()

		async def _loop():
			while not self._stop_event.is_set():
				try:
					await self.tick_once()
				except Exception as exc:
					logger.warning("Cookie Keeper 后台巡检异常：%s", exc)
				try:
					await asyncio.wait_for(self._stop_event.wait(), timeout=max(1.0, poll_interval))
				except asyncio.TimeoutError:
					continue

		self._bg_task = asyncio.create_task(_loop())

	async def stop_background(self) -> None:
		self._stop_event.set()
		if self._bg_task is not None and not self._bg_task.done():
			self._bg_task.cancel()
			try:
				await self._bg_task
			except asyncio.CancelledError:
				pass
		self._bg_task = None
		await self.transport.close()

	@staticmethod
	def _rate_limit_backoff(consecutive_429: int) -> float:
		return float(min(960, 60 * (2 ** min(consecutive_429, 4))))

	@staticmethod
	def _error_backoff(consecutive_errors: int) -> float:
		return float(min(300, 15 * (2 ** min(consecutive_errors, 4))))


# ---------------------------------------------------------------------------
# FastAPI 应用
# ---------------------------------------------------------------------------
class CookieTierRequest(BaseModel):
	tier_label: str = ""


class CookieStandbyRequest(BaseModel):
	standby: bool


class CookieEmailRequest(BaseModel):
	email: str = ""


class CookieLabelRequest(BaseModel):
	label: str = ""


class CookieCooldownRequest(BaseModel):
	bucket: str = "all"
	cooldown_until: float = 0.0
	reason: str = ""


class CookieAuthFailedRequest(BaseModel):
	reason: str = ""


class CookieUpsertItem(BaseModel):
	psid: str = ""
	psidts: str = ""
	cookie_raw: str = ""
	extras: Dict[str, str] = Field(default_factory=dict)
	label: str = ""
	replace_extras: bool = False
	tier: str = ""
	tier_label: str = ""
	standby: Optional[bool] = None


class CookieUpsertRequest(BaseModel):
	psid: str = ""
	psidts: str = ""
	cookie_raw: str = ""
	extras: Dict[str, str] = Field(default_factory=dict)
	label: str = ""
	replace_extras: bool = False
	tier: str = ""
	tier_label: str = ""
	standby: Optional[bool] = None
	validate_login: bool = False
	accounts: List[CookieUpsertItem] = Field(default_factory=list)


def _extract_extension_cookies(payload: Any) -> tuple[str, str, Dict[str, str], str]:
	"""解析浏览器扩展推送的 Cookie JSON（兼容列表或 {cookies: [...], label: ...}）。"""
	label = ""
	items: Any = payload
	if isinstance(payload, dict):
		label = str(payload.get("label") or payload.get("email") or "").strip()
		if isinstance(payload.get("cookie_raw"), str):
			psid, psidts, extras = split_cookie_bundle(payload["cookie_raw"])
			return psid, psidts, extras, label
		items = payload.get("cookies") if isinstance(payload.get("cookies"), list) else []

	if not isinstance(items, list):
		return "", "", {}, label

	psid = ""
	psidts = ""
	extras: Dict[str, str] = {}
	for item in items:
		if not isinstance(item, dict):
			continue
		domain = str(item.get("domain") or "").lstrip(".").lower()
		if domain and not any(domain == d or domain.endswith("." + d) for d in _ALLOWED_GOOGLE_DOMAINS):
			continue
		name = str(item.get("name") or "").strip()
		value = str(item.get("value") or "").strip()
		if not name or not value:
			continue
		if name == "__Secure-1PSID":
			psid = value
		elif name == "__Secure-1PSIDTS":
			psidts = value
		else:
			extras[name] = value
	return psid, psidts, extras, label


def create_app(
	service: Optional[CookieKeeperService] = None,
	*,
	enable_background: bool = True,
	seed_on_startup: Optional[bool] = None,
) -> FastAPI:
	should_seed = (service is None) if seed_on_startup is None else seed_on_startup
	if service is None:
		proxy = (os.environ.get("COOKIE_PROXY") or os.environ.get("GEMINI_PROXY") or "").strip() or None
		rotate_interval = _env_float("COOKIE_ROTATE_INTERVAL", 570.0)
		min_rotate = _env_float("COOKIE_MIN_ROTATE_INTERVAL", 60.0)
		jitter_seconds = _env_float("COOKIE_ROTATE_JITTER", min(90.0, rotate_interval * 0.16))
		app_probe_interval = _env_float("COOKIE_APP_PROBE_INTERVAL", 900.0)
		store = CookieKeeperStore(default_state_file())
		transport = CurlCffiKeeperTransport(proxy=proxy)
		service = CookieKeeperService(
			store,
			transport,
			rotate_interval=rotate_interval,
			min_rotate_interval=min_rotate,
			jitter_seconds=jitter_seconds,
			app_probe_interval=app_probe_interval,
		)

	@asynccontextmanager
	async def lifespan(_app: FastAPI):
		if should_seed:
			service.seed_from_env()
		if enable_background:
			poll = _env_float("COOKIE_KEEPER_POLL_INTERVAL", 15.0)
			await service.start_background(poll_interval=poll)
		try:
			yield
		finally:
			await service.stop_background()

	app = FastAPI(title="Gemini Cookie Keeper Service", lifespan=lifespan)
	app.state.keeper_service = service

	def _expected_token() -> str:
		return (os.environ.get("COOKIE_SERVICE_TOKEN") or os.environ.get("API_KEY") or "").strip()

	def _verify_token(
		authorization: Optional[str] = Header(None),
		x_cookie_token: Optional[str] = Header(None),
	) -> None:
		expected = _expected_token()
		if not expected:
			return
		token = ""
		if authorization and authorization.startswith("Bearer "):
			token = authorization[7:].strip()
		elif x_cookie_token:
			token = x_cookie_token.strip()
		if token != expected:
			raise HTTPException(status_code=401, detail="invalid cookie keeper token")

	def _serialize_account(a: AccountRecord, include_secrets: bool) -> Dict[str, Any]:
		data = a.to_public_dict(include_secrets=include_secrets)
		data["next_rotate_at"] = service._next_rotate_at.get(a.psid, 0.0)
		return data

	_KEEPER_DASHBOARD_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Cookie Keeper 账号状态面板</title>
<style>
:root{--bg:#0b111b;--card:#131c2b;--line:#223047;--text:#e6edf7;--muted:#8b9bb4;--ok:#3ad29f;--warn:#f5b94c;--err:#ff6b78;--blue:#5aa9ff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;padding:20px}
.wrap{max-width:1100px;margin:0 auto;display:grid;gap:16px}
.top{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px}
.h1{font-size:20px;font-weight:700;margin:0}
.bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
input,textarea,select,button{font:inherit;border-radius:8px;border:1px solid var(--line);background:#0d1522;color:var(--text);padding:7px 10px}
button{cursor:pointer;background:#1a2940;border-color:#2a3e5f}button:hover{background:#223654}
button.primary{background:#1f4e8c;border-color:#2f6fc0}button.danger{background:#471d24;border-color:#742d38;color:#ffb4bc}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px}
.stat{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px}
.stat b{display:block;font-size:22px;margin-top:4px}.muted{color:var(--muted);font-size:12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:14px}
table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:10px 8px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--muted);font-weight:600;font-size:12px}
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:600}
.b-active{background:rgba(58,210,159,.15);color:var(--ok)}.b-cooldown{background:rgba(245,185,76,.15);color:var(--warn)}.b-auth_failed{background:rgba(255,107,120,.15);color:var(--err)}.b-restricted{background:rgba(190,120,255,.18);color:#c79bff}.b-standby{background:rgba(90,169,255,.15);color:var(--blue)}
.actions{display:flex;gap:6px;flex-wrap:wrap}.actions button{padding:4px 8px;font-size:12px}
.msg{padding:8px 12px;border-radius:8px;display:none}.msg.show{display:block}.msg.ok{background:rgba(58,210,159,.15);color:var(--ok)}.msg.err{background:rgba(255,107,120,.15);color:var(--err)}
.form-grid{display:grid;grid-template-columns:1fr 180px 150px;gap:8px;margin-top:8px}@media(max-width:720px){.form-grid{grid-template-columns:1fr}}
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <h1 class="h1">Cookie Keeper 账号状态面板</h1>
    <div class="bar">
      <input id="tok" type="password" placeholder="管理 Token（填 API_KEY / COOKIE_SERVICE_TOKEN）" style="width:270px">
      <button onclick="saveToken()">保存 Token</button>
      <button class="primary" onclick="refreshAll()">刷新</button>
    </div>
  </div>
  <div id="msg" class="msg"></div>
  <div class="stats" id="stats"></div>
  <div class="card">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">
      <strong>账号列表</strong><span class="muted" id="syncAt">--</span>
    </div>
    <div style="overflow-x:auto">
      <table>
        <thead><tr><th>账号</th><th>状态 / 档位</th><th>上次轮换</th><th>下次轮换</th><th>错误 / 说明</th><th>操作</th></tr></thead>
        <tbody id="rows"><tr><td colspan="6" class="muted">加载中...</td></tr></tbody>
      </table>
    </div>
  </div>
  <div class="card">
    <strong>导入 / 更新 Cookie</strong>
    <textarea id="rawCookie" rows="3" placeholder="整段粘贴 Cookie（支持 k=v; ...、Netscape cookies.txt、JSON，需含 __Secure-1PSID 与 __Secure-1PSIDTS）" style="width:100%;margin-top:8px;font-family:monospace;font-size:12px"></textarea>
    <div class="form-grid">
      <input id="impLabel" placeholder="备注名（可选）">
      <input id="impTier" placeholder="档位（如 Google AI Pro / Free）">
      <label style="display:flex;align-items:center;gap:6px"><input id="impStandby" type="checkbox"> 仅挂机(standby)</label>
    </div>
    <div style="margin-top:10px;display:flex;gap:10px;align-items:center">
      <button class="primary" onclick="importCookie()">导入并激活</button>
      <label class="muted" style="display:flex;align-items:center;gap:6px"><input id="impValidate" type="checkbox" checked> 导入时顺便探活</label>
    </div>
  </div>
</div>
<script>
const tokEl = document.getElementById('tok');
tokEl.value = localStorage.getItem('ck_token') || '';
function saveToken(){ localStorage.setItem('ck_token', tokEl.value.trim()); refreshAll(); }
function hdrs(){ const t = (tokEl.value || '').trim(); return t ? {'Authorization':'Bearer '+t, 'Content-Type':'application/json'} : {'Content-Type':'application/json'}; }
function showMsg(txt, ok=true){ const m=document.getElementById('msg'); m.textContent=txt; m.className='msg show '+(ok?'ok':'err'); setTimeout(()=>m.classList.remove('show'), 4500); }
function fmtTs(ts){ if(!ts) return '--'; return new Date(ts*1000).toLocaleString('zh-CN',{hour12:false}); }
function fmtLeft(ts){ if(!ts) return '--'; const s=Math.round(ts - Date.now()/1000); if(s<=0) return '即将触发'; const m=Math.floor(s/60), r=s%60; return m+'分'+r+'秒'; }
function esc(s){ return String(s||'').replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
async function act(psid, path, body=null){
  if(!psid){ showMsg('请先填写管理 Token 再操作', false); return; }
  const r = await fetch('/v1/cookies/'+encodeURIComponent(psid)+path, {method: path===''?'DELETE':'POST', headers: hdrs(), body: body?JSON.stringify(body):undefined});
  const d = await r.json().catch(()=>({}));
  if(!r.ok){ showMsg(d.detail || ('操作失败 HTTP '+r.status), false); return; }
  showMsg('操作成功：'+(d.action || (d.standby!==undefined ? ('standby='+d.standby) : '完成'))); refreshAll();
}
async function importCookie(){
  const cookie_raw = document.getElementById('rawCookie').value.trim();
  if(!cookie_raw){ showMsg('请先粘贴 Cookie', false); return; }
  const body = {cookie_raw, label: document.getElementById('impLabel').value.trim(), tier_label: document.getElementById('impTier').value.trim(), standby: document.getElementById('impStandby').checked, validate_login: document.getElementById('impValidate').checked};
  const r = await fetch('/v1/cookies', {method:'POST', headers: hdrs(), body: JSON.stringify(body)});
  const d = await r.json().catch(()=>({}));
  if(!r.ok){ showMsg(d.detail || ('导入失败 HTTP '+r.status), false); return; }
  document.getElementById('rawCookie').value=''; showMsg('已导入 '+((d.accounts||[]).length)+' 个账号'); refreshAll();
}
async function refreshAll(){
  const h = await fetch('/health').then(r=>r.json()).catch(()=>null);
  if(!h){ showMsg('无法连接 /health', false); return; }
  document.getElementById('stats').innerHTML = [
    ['总账号', h.total], ['正常 active', h.active], ['冷却 cooldown', h.cooldown], ['已失效 auth_failed', h.auth_failed], ['运维中 restricted', h.restricted||0], ['纯挂机 standby', h.standby||0]
  ].map(([k,v])=>'<div class="stat"><span class="muted">'+k+'</span><b>'+v+'</b></div>').join('');
  let list = h.accounts || [];
  const full = await fetch('/v1/cookies?include_unhealthy=true&include_standby=true', {headers: hdrs()}).then(r=>r.ok?r.json():null).catch(()=>null);
  if(full && Array.isArray(full.accounts)) list = full.accounts;
  document.getElementById('syncAt').textContent = '更新于 '+new Date().toLocaleTimeString('zh-CN',{hour12:false}) + (full?'':'（只读模式，填 Token 可操作）');
  const tbody = document.getElementById('rows');
  if(!list.length){ tbody.innerHTML='<tr><td colspan="6" class="muted">暂无账号</td></tr>'; return; }
  tbody.innerHTML = list.map(a=>{
    const st = a.status || 'unknown';
    const ps = a.psid || '';
    const stBadge = '<span class="badge b-'+esc(st)+'">'+esc(st)+'</span>';
    const sbBadge = a.standby ? ' <span class="badge b-standby">纯挂机</span>' : '';
    const cd = a.cooldown_remaining>0 ? '<div class="muted">冷却剩余 '+a.cooldown_remaining+'s</div>' : '';
    const emailText = a.email || a.email_masked || '';
    const showSubEmail = emailText && emailText !== a.label;
    const btns = ps ? (
      '<div class="actions">'
      +'<button onclick="act(\''+esc(ps)+'\',\'/rotate?force=true\')">立即轮换</button>'
      +'<button onclick="act(\''+esc(ps)+'\',\'/recheck\')">重新探活</button>'
      +'<button onclick="act(\''+esc(ps)+'\',\'/enable\')">启用</button>'
      +'<button onclick="act(\''+esc(ps)+'\',\'/standby\',{standby:'+(a.standby?'false':'true')+'})">'+(a.standby?'恢复出号':'设纯挂机')+'</button>'
      +'<button onclick="renameLabel(\''+esc(ps)+'\',\''+esc(a.label)+'\')">改备注</button>'
      +'<button class="danger" onclick="if(confirm(\'确定删除？\'))act(\''+esc(ps)+'\',\'\')">删除</button>'
      +'</div>'
    ) : '<span class="muted">需 Token 操作</span>';
    return '<tr>'
      +'<td><strong>'+esc(a.label)+'</strong>'+(showSubEmail?'<div class="muted">'+esc(emailText)+'</div>':'')+'<div class="muted">'+esc(a.psid_masked)+'</div></td>'
      +'<td>'+stBadge+sbBadge+'<div class="muted">'+esc(a.tier_label||a.tier)+'</div>'+cd+'</td>'
      +'<td>'+esc(fmtTs(a.last_rotated_at))+'<div class="muted">v'+esc(a.version)+'</div></td>'
      +'<td>'+esc(fmtLeft(a.next_rotate_at))+'<div class="muted">'+esc(fmtTs(a.next_rotate_at))+'</div></td>'
      +'<td class="muted" style="max-width:260px;word-break:break-word">'+esc(a.last_error||'--')+'</td>'
      +'<td>'+btns+'</td></tr>';
  }).join('');
}
function renameLabel(psid, cur){
  const v = prompt('输入新的账号备注名（如邮箱或别名）：', cur || '');
  if(v === null) return;
  act(psid, '/label', {label: v.trim()});
}
refreshAll(); setInterval(refreshAll, 15000);
</script>
</body>
</html>
"""


	@app.get("/", response_class=HTMLResponse)
	async def dashboard():
		return HTMLResponse(_KEEPER_DASHBOARD_HTML)

	@app.get("/health")
	async def health():
		accounts = service.store.list_accounts(include_unhealthy=True)
		return {
			"ok": True,
			"total": len(accounts),
			"active": sum(1 for a in accounts if a.status == "active"),
			"cooldown": sum(1 for a in accounts if a.status == "cooldown"),
			"auth_failed": sum(1 for a in accounts if a.status == "auth_failed"),
			"restricted": sum(1 for a in accounts if a.status == "restricted"),
			"standby": sum(1 for a in accounts if a.standby),
			"state_file": str(service.store.state_file),
			"accounts": [_serialize_account(a, include_secrets=False) for a in accounts],
		}

	@app.get("/v1/cookies", dependencies=[Depends(_verify_token)])
	async def list_cookies(include_unhealthy: bool = Query(True), include_standby: bool = Query(False)):
		accounts = service.store.list_accounts(include_unhealthy=include_unhealthy, include_standby=include_standby)
		return {
			"accounts": [_serialize_account(a, include_secrets=True) for a in accounts],
			"fetched_at": time.time(),
		}

	@app.get("/v1/cookies/{psid}", dependencies=[Depends(_verify_token)])
	async def get_cookie(psid: str):
		rec = service.store.get(psid)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=True)

	@app.post("/v1/cookies/{psid}/tier", dependencies=[Depends(_verify_token)])
	async def set_cookie_tier(psid: str, body: CookieTierRequest):
		rec = service.store.set_tier(psid, body.tier_label)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=False)

	@app.post("/v1/cookies/{psid}/standby", dependencies=[Depends(_verify_token)])
	async def set_cookie_standby(psid: str, body: CookieStandbyRequest):
		rec = service.store.set_standby(psid, body.standby)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=False)

	@app.post("/v1/cookies/{psid}/email", dependencies=[Depends(_verify_token)])
	async def set_cookie_email(psid: str, body: CookieEmailRequest):
		rec = service.store.set_email(psid, body.email)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=False)

	@app.post("/v1/cookies/{psid}/label", dependencies=[Depends(_verify_token)])
	async def set_cookie_label(psid: str, body: CookieLabelRequest):
		rec = service.store.set_label(psid, body.label)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=False)

	@app.post("/v1/cookies/{psid}/cooldown", dependencies=[Depends(_verify_token)])
	async def report_cookie_cooldown(psid: str, body: CookieCooldownRequest):
		rec = service.store.record_bucket_cooldown(psid, body.bucket, body.cooldown_until, reason=body.reason)
		if rec is None:
			raise HTTPException(status_code=404, detail="account not found")
		return rec.to_public_dict(include_secrets=False)

	@app.post("/v1/cookies/{psid}/report_auth_failed", dependencies=[Depends(_verify_token)])
	async def report_cookie_auth_failed(psid: str, body: CookieAuthFailedRequest):
		try:
			result = await service.report_auth_failed(psid, reason=body.reason)
		except KeyError as exc:
			raise HTTPException(status_code=404, detail=str(exc)) from exc
		account = result.pop("account", None)
		if account is not None:
			result["account"] = account.to_public_dict(include_secrets=True)
		return result

	@app.post("/v1/cookies/{psid}/report_restricted", dependencies=[Depends(_verify_token)])
	async def report_cookie_restricted(psid: str, body: CookieAuthFailedRequest):
		try:
			result = await service.report_restricted(psid, reason=body.reason)
		except KeyError as exc:
			raise HTTPException(status_code=404, detail=str(exc)) from exc
		account = result.pop("account", None)
		if account is not None:
			result["account"] = account.to_public_dict(include_secrets=True)
		return result

	@app.post("/v1/cookies", dependencies=[Depends(_verify_token)])
	async def upsert_cookies(body: CookieUpsertRequest):
		items = body.accounts or [
			CookieUpsertItem(
				psid=body.psid,
				psidts=body.psidts,
				cookie_raw=body.cookie_raw,
				extras=body.extras,
				label=body.label,
				replace_extras=body.replace_extras,
				tier=body.tier,
				tier_label=body.tier_label,
				standby=body.standby,
			)
		]
		saved: List[Dict[str, Any]] = []
		for item in items:
			psid, psidts, raw_extras = split_cookie_bundle(item.cookie_raw, item.psid, item.psidts)
			if not psid or not psidts:
				raise HTTPException(status_code=400, detail="需要有效的 __Secure-1PSID 和 __Secure-1PSIDTS")
			merged_extras = dict(raw_extras)
			merged_extras.update(item.extras or {})
			rec = service.store.upsert(
				psid=psid,
				psidts=psidts,
				extras=merged_extras,
				label=item.label,
				replace_extras=item.replace_extras,
				tier=item.tier,
				tier_label=item.tier_label,
				standby=item.standby,
			)
			if body.validate_login:
				probe = await service.probe_account(psid)
				if probe.email:
					rec = service.store.set_email(psid, probe.email) or rec
				# 与自动判定同一套标准：只有明确登录跳转/401/403 才算导入失败，
				# 否则网络抖动或风控页会把刚导入的好 Cookie 直接判死。
				if probe.error is None and (probe.redirected_login or probe.status_code in (401, 403)):
					rec = service.store.record_auth_failed(psid, f"手动导入探活失败：{probe.detail}") or rec
			saved.append(rec.to_public_dict(include_secrets=False))
		return {"success": True, "accounts": saved}

	@app.post("/v1/cookies/sync", dependencies=[Depends(_verify_token)])
	async def sync_from_extension(request: Request):
		payload = await request.json()
		psid, psidts, extras, label = _extract_extension_cookies(payload)
		if not psid:
			raise HTTPException(status_code=400, detail="未在同步数据中找到 __Secure-1PSID")
		if not psidts:
			existing = service.store.update_extras_only(psid, extras)
			if existing is None:
				raise HTTPException(status_code=400, detail="新账号同步需要 __Secure-1PSIDTS")
			return {"success": True, "updated": "extras_only", "account": existing.to_public_dict(include_secrets=False)}
		rec = service.store.upsert(psid=psid, psidts=psidts, extras=extras, label=label)
		return {"success": True, "updated": "full", "account": rec.to_public_dict(include_secrets=False)}

	@app.post("/v1/cookies/{psid}/rotate", dependencies=[Depends(_verify_token)])
	async def trigger_rotate(psid: str, force: bool = Query(False)):
		try:
			result = await service.rotate_account(psid, force=force)
		except KeyError as exc:
			raise HTTPException(status_code=404, detail=str(exc)) from exc
		account = result.pop("account", None)
		if account is not None:
			result["account"] = account.to_public_dict(include_secrets=False)
		return result

	@app.post("/v1/cookies/{psid}/enable", dependencies=[Depends(_verify_token)])
	async def enable_cookie(psid: str):
		# 人工解锁后启用：探活通过就恢复出号，否则继续保持运维态
		try:
			result = await service.enable_account(psid)
		except KeyError as exc:
			raise HTTPException(status_code=404, detail=str(exc)) from exc
		account = result.pop("account", None)
		if account is not None:
			result["account"] = account.to_public_dict(include_secrets=True)
		return result

	@app.post("/v1/cookies/{psid}/recheck", dependencies=[Depends(_verify_token)])
	async def trigger_recheck(psid: str):
		try:
			result = await service.recheck_account(psid)
		except KeyError as exc:
			raise HTTPException(status_code=404, detail=str(exc)) from exc
		account = result.pop("account", None)
		if account is not None:
			result["account"] = account.to_public_dict(include_secrets=False)
		return result

	@app.delete("/v1/cookies/{psid}", dependencies=[Depends(_verify_token)])
	async def delete_cookie(psid: str):
		if not service.store.delete(psid):
			raise HTTPException(status_code=404, detail="account not found")
		return {"success": True}

	return app


app = create_app()


def main() -> None:
	host = os.environ.get("COOKIE_KEEPER_HOST", "0.0.0.0")
	port = int(os.environ.get("COOKIE_KEEPER_PORT", "18089"))
	uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
	main()
