"""网关侧访问独立 Cookie Keeper 服务的轻量客户端（带本地兜底缓存）。"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import quote

import httpx

logger = logging.getLogger(__name__)


@dataclass
class KeeperAccount:
	psid: str
	psidts: str
	extras: Dict[str, str] = field(default_factory=dict)
	label: str = ""
	email: str = ""
	tier: str = "unknown"
	tier_label: str = ""
	standby: bool = False
	status: str = "active"
	version: int = 1
	last_rotated_at: float = 0.0
	updated_at: float = 0.0
	last_error: str = ""
	cooldown_remaining: float = 0.0
	bucket_cooldowns: Dict[str, float] = field(default_factory=dict)

	@classmethod
	def from_dict(cls, raw: Dict[str, Any]) -> Optional["KeeperAccount"]:
		psid = str(raw.get("psid") or "").strip()
		psidts = str(raw.get("psidts") or "").strip()
		if not psid or not psidts:
			return None
		extras = {
			str(k): str(v)
			for k, v in (raw.get("extras") or {}).items()
			if isinstance(k, str) and isinstance(v, str) and k and v
		}
		raw_buckets = raw.get("bucket_cooldowns") or {}
		bucket_cooldowns = (
			{
				str(k): float(v)
				for k, v in raw_buckets.items()
				if isinstance(k, str) and k and isinstance(v, (int, float))
			}
			if isinstance(raw_buckets, dict)
			else {}
		)
		return cls(
			psid=psid,
			psidts=psidts,
			extras=extras,
			label=str(raw.get("label") or ""),
			email=str(raw.get("email") or ""),
			tier=str(raw.get("tier") or "unknown"),
			tier_label=str(raw.get("tier_label") or ""),
			standby=bool(raw.get("standby") or False),
			status=str(raw.get("status") or "active"),
			version=int(raw.get("version") or 1),
			last_rotated_at=float(raw.get("last_rotated_at") or 0.0),
			updated_at=float(raw.get("updated_at") or 0.0),
			last_error=str(raw.get("last_error") or ""),
			cooldown_remaining=float(raw.get("cooldown_remaining") or 0.0),
			bucket_cooldowns=bucket_cooldowns,
		)


class CookieKeeperClient:
	"""从 Cookie Keeper 拉取/推送账号，并在 Keeper 短暂不可达时回退最后一份本地快照。"""

	def __init__(
		self,
		base_url: str,
		*,
		token: str = "",
		fallback_file: Optional[str] = None,
		timeout: float = 5.0,
		http_client_factory: Optional[Callable[[], Any]] = None,
	):
		self.base_url = base_url.strip().rstrip("/")
		self.token = (token or "").strip()
		self.fallback_file = Path(fallback_file) if fallback_file else None
		self.timeout = float(timeout)
		self._http_client_factory = http_client_factory
		self._last_snapshot: List[KeeperAccount] = []
		self.reachable: Optional[bool] = None
		self.last_sync_at: float = 0.0
		self.last_error: str = ""

	def _headers(self) -> Dict[str, str]:
		headers: Dict[str, str] = {}
		if self.token:
			headers["Authorization"] = f"Bearer {self.token}"
		return headers

	def _make_http_client(self):
		if self._http_client_factory is not None:
			return self._http_client_factory()
		return httpx.AsyncClient(timeout=self.timeout, trust_env=False)

	def _save_fallback(self, accounts: List[KeeperAccount]) -> None:
		if self.fallback_file is None or not accounts:
			return
		try:
			self.fallback_file.parent.mkdir(parents=True, exist_ok=True)
			payload = {
				"saved_at": time.time(),
				"accounts": [asdict(acc) for acc in accounts],
			}
			data = json.dumps(payload, ensure_ascii=False, indent=2)
			fd, tmp_name = tempfile.mkstemp(
				prefix=".keeper_fallback_",
				suffix=".tmp",
				dir=str(self.fallback_file.parent),
			)
			try:
				with os.fdopen(fd, "w", encoding="utf-8") as fh:
					fh.write(data)
				os.chmod(tmp_name, 0o600)
				os.replace(tmp_name, self.fallback_file)
			except Exception:
				try:
					os.unlink(tmp_name)
				except OSError:
					pass
				raise
		except Exception as exc:
			logger.warning("写入本地 Cookie 兜底文件失败（%s）：%s", self.fallback_file, exc)

	def _load_fallback(self) -> List[KeeperAccount]:
		if self._last_snapshot:
			return list(self._last_snapshot)
		if self.fallback_file is None or not self.fallback_file.is_file():
			return []
		try:
			payload = json.loads(self.fallback_file.read_text(encoding="utf-8"))
		except Exception as exc:
			logger.warning("读取本地 Cookie 兜底文件失败（%s）：%s", self.fallback_file, exc)
			return []
		items = payload.get("accounts") if isinstance(payload, dict) else None
		if not isinstance(items, list):
			return []
		loaded: List[KeeperAccount] = []
		for item in items:
			if isinstance(item, dict):
				acc = KeeperAccount.from_dict(item)
				if acc is not None:
					loaded.append(acc)
		if loaded:
			self._last_snapshot = loaded
		return loaded

	async def fetch_accounts(self, *, include_standby: bool = False) -> List[KeeperAccount]:
		try:
			params = {"include_unhealthy": "true"}
			if include_standby:
				params["include_standby"] = "true"
			async with self._make_http_client() as client:
				resp = await client.get(
					f"{self.base_url}/v1/cookies",
					params=params,
					headers=self._headers(),
				)
				resp.raise_for_status()
				data = resp.json()
			raw_accounts = data.get("accounts") if isinstance(data, dict) else None
			if not isinstance(raw_accounts, list):
				raise ValueError("Cookie Keeper 返回格式缺少 accounts 列表")
			accounts: List[KeeperAccount] = []
			for item in raw_accounts:
				if isinstance(item, dict):
					acc = KeeperAccount.from_dict(item)
					if acc is not None:
						accounts.append(acc)
			self._last_snapshot = accounts
			self.reachable = True
			self.last_sync_at = time.time()
			self.last_error = ""
			self._save_fallback(accounts)
			return list(accounts)
		except Exception as exc:
			self.reachable = False
			self.last_error = str(exc)[:300]
			fallback = self._load_fallback()
			logger.warning(
				"拉取 Cookie Keeper 失败（%s），%s",
				exc,
				f"使用本地最后一份快照（{len(fallback)} 个账号）" if fallback else "暂无本地快照",
			)
			return fallback

	async def push_cookie(
		self,
		*,
		psid: str,
		psidts: str,
		extras: Optional[Dict[str, str]] = None,
		label: str = "",
		validate_login: bool = False,
	) -> bool:
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies",
					headers=self._headers(),
					json={
						"psid": psid,
						"psidts": psidts,
						"extras": dict(extras or {}),
						"label": label,
						"replace_extras": True,
						"validate_login": validate_login,
					},
				)
				resp.raise_for_status()
			self.reachable = True
			self.last_error = ""
			return True
		except Exception as exc:
			self.reachable = False
			self.last_error = str(exc)[:300]
			logger.warning("推送 Cookie 到 Cookie Keeper 失败：%s", exc)
			return False

	async def fetch_health(self) -> Optional[Dict[str, Any]]:
		try:
			async with self._make_http_client() as client:
				resp = await client.get(f"{self.base_url}/health", headers=self._headers())
				resp.raise_for_status()
				data = resp.json()
			self.reachable = True
			self.last_error = ""
			return data if isinstance(data, dict) else None
		except Exception as exc:
			self.reachable = False
			self.last_error = str(exc)[:300]
			return None

	async def set_tier(self, psid: str, tier_label: str) -> bool:
		"""回写账号档位（探测结果），只更新档位事实，不改登录状态。"""
		if not tier_label:
			return False
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/tier",
					headers=self._headers(),
					json={"tier_label": tier_label},
				)
				resp.raise_for_status()
			self.reachable = True
			return True
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return False

	async def set_standby(self, psid: str, standby: bool) -> bool:
		"""切换账号在 Cookie Keeper 中的仅挂机（standby）状态。"""
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/standby",
					headers=self._headers(),
					json={"standby": bool(standby)},
				)
				resp.raise_for_status()
			self.reachable = True
			return True
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return False

	async def set_email(self, psid: str, email: str) -> bool:
		"""回写账号真实邮箱给 Cookie Keeper 持久化。"""
		if not email or "@" not in email:
			return False
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/email",
					headers=self._headers(),
					json={"email": email},
				)
				resp.raise_for_status()
			self.reachable = True
			return True
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return False

	async def set_label(self, psid: str, label: str) -> bool:
		"""更新账号在 Cookie Keeper 中的备注名。"""
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/label",
					headers=self._headers(),
					json={"label": label},
				)
				resp.raise_for_status()
			self.reachable = True
			return True
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return False

	async def report_cooldown(self, psid: str, bucket: str, cooldown_until: float, reason: str = "") -> bool:
		"""把网关侧打到的 429 分桶冷却上报给 Cookie Keeper 共享。"""
		if not psid or float(cooldown_until or 0.0) <= 0:
			return False
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/cooldown",
					headers=self._headers(),
					json={
						"bucket": (bucket or "all").strip() or "all",
						"cooldown_until": float(cooldown_until),
						"reason": (reason or "")[:300],
					},
				)
				resp.raise_for_status()
			self.reachable = True
			return True
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return False

	async def report_auth_failed(self, psid: str, reason: str = "") -> Optional[KeeperAccount]:
		"""通知 Cookie Keeper 账号疑似失效并触发即时轮换/探活，返回最新账号快照。"""
		if not psid:
			return None
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/report_auth_failed",
					headers=self._headers(),
					json={"reason": (reason or "")[:300]},
				)
				resp.raise_for_status()
				data = resp.json()
			self.reachable = True
			raw_acc = data.get("account") if isinstance(data, dict) else None
			return KeeperAccount.from_dict(raw_acc) if isinstance(raw_acc, dict) else None
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return None

	async def report_restricted(self, psid: str, reason: str = "") -> Optional[KeeperAccount]:
		"""通知 Cookie Keeper 账号被 Google 限制/停用，立即转入运维态。"""
		if not psid:
			return None
		try:
			async with self._make_http_client() as client:
				resp = await client.post(
					f"{self.base_url}/v1/cookies/{quote(psid, safe='')}/report_restricted",
					headers=self._headers(),
					json={"reason": (reason or "")[:300]},
				)
				resp.raise_for_status()
				data = resp.json()
			self.reachable = True
			raw_acc = data.get("account") if isinstance(data, dict) else None
			return KeeperAccount.from_dict(raw_acc) if isinstance(raw_acc, dict) else None
		except Exception as exc:
			self.last_error = str(exc)[:300]
			return None
