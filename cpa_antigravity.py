"""CLIProxyAPI (CPA) Antigravity 账号发现、额度拉取与单号转发适配。"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from typing import Any, AsyncIterator, Dict, List, Optional

import httpx

from gemini_models import HEX_HYDROGEN_4, THINK_EXTENDED, THINK_MEDIUM

logger = logging.getLogger(__name__)

ANTIGRAVITY_USER_AGENT = "antigravity/hub/2.23.0 darwin/arm64"
LOAD_CODE_ASSIST_URL = "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist"
QUOTA_SUMMARY_URLS = (
	"https://daily-cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
	"https://daily-cloudcode-pa.sandbox.googleapis.com/v1internal:retrieveUserQuotaSummary",
	"https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary",
)

# 与 Gemini Web 池保持同量纲的周/5h 容量权重，用于 slot_priority_score 统一排序
CPA_PRO_WEEKLY_CAP = 36825.0
CPA_FREE_WEEKLY_CAP = 12096.0
CPA_PRO_5H_CAP = 600.0
CPA_FREE_5H_CAP = 600.0


@dataclass
class CpaConfig:
	base_url: str = ""
	api_key: str = ""
	management_key: str = ""
	auth_dir: str = ""
	timeout: float = 180.0
	enabled: bool = True

	@classmethod
	def from_env(cls) -> "CpaConfig":
		base_url = os.environ.get("CPA_BASE_URL", "").strip().rstrip("/")
		api_key = os.environ.get("CPA_API_KEY", "").strip()
		mgmt_key = os.environ.get("CPA_MANAGEMENT_KEY", "").strip()
		auth_dir = os.environ.get("CPA_AUTH_DIR", "").strip()
		timeout = float(os.environ.get("CPA_TIMEOUT", "180") or 180)
		flag = os.environ.get("CPA_ANTIGRAVITY_ENABLED", "true").strip().lower() == "true"
		return cls(
			base_url=base_url,
			api_key=api_key,
			management_key=mgmt_key,
			auth_dir=auth_dir,
			timeout=timeout,
			enabled=flag and bool(base_url and api_key and mgmt_key),
		)

	@property
	def is_configured(self) -> bool:
		return self.enabled and bool(self.base_url and self.api_key and self.management_key)


@dataclass
class CpaAccount:
	auth_index: str
	email: str
	prefix: str
	project_id: str = ""
	disabled: bool = False
	status: str = "active"


def _read_prefix_from_file(path: str) -> str:
	if not path or not os.path.isfile(path):
		return ""
	try:
		with open(path, "r", encoding="utf-8") as f:
			data = json.load(f)
		return str(data.get("prefix") or "").strip()
	except Exception:
		return ""


async def discover_accounts(
	config: CpaConfig,
	client: Optional[httpx.AsyncClient] = None,
) -> List[CpaAccount]:
	"""从 CPA /v0/management/auth-files 发现启用中的 Antigravity 账号及其唯一 prefix。"""
	if not config.is_configured:
		return []

	own_client = client is None
	http = client or httpx.AsyncClient(timeout=15.0)
	try:
		resp = await http.get(
			f"{config.base_url}/v0/management/auth-files",
			headers={"X-Management-Key": config.management_key},
		)
		resp.raise_for_status()
		payload = resp.json()
	finally:
		if own_client:
			await http.aclose()

	files = payload.get("files") if isinstance(payload, dict) else []
	accounts: List[CpaAccount] = []
	for item in files or []:
		if not isinstance(item, dict):
			continue
		provider = str(item.get("provider") or item.get("type") or "").strip().lower()
		item_id = str(item.get("id") or item.get("name") or "")
		if provider != "antigravity" and not item_id.startswith("antigravity-"):
			continue
		if item.get("disabled") or item.get("unavailable"):
			continue
		auth_index = str(item.get("auth_index") or item.get("authIndex") or "").strip()
		email = str(item.get("email") or item.get("account") or item_id).strip()
		prefix = str(item.get("prefix") or "").strip()
		if not prefix:
			file_path = str(item.get("path") or "").strip()
			if not file_path and config.auth_dir and item_id:
				file_path = os.path.join(config.auth_dir, item_id)
			prefix = _read_prefix_from_file(file_path)
		if not auth_index or not prefix:
			continue
		accounts.append(
			CpaAccount(
				auth_index=auth_index,
				email=email,
				prefix=prefix,
				project_id=str(item.get("project_id") or "").strip(),
				disabled=bool(item.get("disabled")),
				status=str(item.get("status") or "active"),
			)
		)
	return accounts


def _parse_api_call_body(resp_json: Dict[str, Any]) -> Optional[Dict[str, Any]]:
	body = resp_json.get("body")
	if body is None:
		body = resp_json.get("bodyText")
	if isinstance(body, dict):
		return body
	if isinstance(body, str) and body.strip():
		try:
			loaded = json.loads(body)
			return loaded if isinstance(loaded, dict) else None
		except Exception:
			return None
	return None


async def _cpa_api_call(
	http: httpx.AsyncClient,
	config: CpaConfig,
	auth_index: str,
	url: str,
	data: Dict[str, Any],
) -> tuple[int, Optional[Dict[str, Any]]]:
	resp = await http.post(
		f"{config.base_url}/v0/management/api-call",
		headers={
			"X-Management-Key": config.management_key,
			"Content-Type": "application/json",
		},
		json={
			"auth_index": auth_index,
			"method": "POST",
			"url": url,
			"header": {
				"Authorization": "Bearer $TOKEN$",
				"Content-Type": "application/json",
				"User-Agent": ANTIGRAVITY_USER_AGENT,
			},
			"data": json.dumps(data),
		},
	)
	resp.raise_for_status()
	outer = resp.json()
	status_code = int(outer.get("status_code") or outer.get("statusCode") or 0)
	return status_code, _parse_api_call_body(outer)


def parse_quota_summary(
	summary: Dict[str, Any],
	*,
	is_pro: bool,
	email: str,
) -> Optional[Dict[str, Any]]:
	"""把 Antigravity retrieveUserQuotaSummary 返回转成与 quota_view 一致的结构。"""
	groups = summary.get("groups") if isinstance(summary, dict) else None
	if not isinstance(groups, list):
		return None

	windows: List[Dict[str, Any]] = []
	seen_windows = set()
	for group in groups:
		if not isinstance(group, dict):
			continue
		buckets = group.get("buckets")
		if not isinstance(buckets, list):
			continue
		for bucket in buckets:
			if not isinstance(bucket, dict):
				continue
			raw_frac = bucket.get("remainingFraction")
			if raw_frac is None:
				raw_frac = bucket.get("remaining_fraction")
			if raw_frac is None:
				continue
			try:
				rem_frac = max(0.0, min(1.0, float(raw_frac)))
			except (TypeError, ValueError):
				continue
			marker = " ".join(
				str(bucket.get(k) or "").lower()
				for k in ("window", "displayName", "display_name", "bucketId", "bucket_id")
			)
			if "weekly" in marker or "7d" in marker:
				win_name = "weekly"
				cap = CPA_PRO_WEEKLY_CAP if is_pro else CPA_FREE_WEEKLY_CAP
			elif "five" in marker or "5h" in marker:
				win_name = "5h"
				cap = CPA_PRO_5H_CAP if is_pro else CPA_FREE_5H_CAP
			else:
				continue
			if win_name in seen_windows:
				continue
			seen_windows.add(win_name)
			reset_at = bucket.get("resetTime") or bucket.get("reset_time")
			windows.append(
				{
					"window": win_name,
					"remaining": round(rem_frac * cap, 1),
					"usage_percentage": round((1.0 - rem_frac) * 100.0, 2),
					"reset_at": reset_at,
				}
			)

	if not windows:
		return None

	return {
		"tier": "CPA PRO" if is_pro else "CPA FREE",
		"tier_kind": "paid" if is_pro else "free",
		"email": email,
		"subscription": is_pro,
		"ai_credits_remaining": None,
		"windows": windows,
		"buckets": [],
		"source": "cpa_antigravity",
	}


async def fetch_account_quota(
	config: CpaConfig,
	account: CpaAccount,
	client: Optional[httpx.AsyncClient] = None,
) -> Optional[Dict[str, Any]]:
	"""通过 CPA /v0/management/api-call 代理拉取单个 Antigravity 账号的 Pro/Free 档位与剩余额度。"""
	if not config.is_configured:
		return None

	own_client = client is None
	http = client or httpx.AsyncClient(timeout=20.0)
	try:
		is_pro = False
		project_id = account.project_id
		status, assist = await _cpa_api_call(
			http,
			config,
			account.auth_index,
			LOAD_CODE_ASSIST_URL,
			{"metadata": {"ideType": "ANTIGRAVITY", "platform": "PLATFORM_UNSPECIFIED", "pluginType": "GEMINI"}},
		)
		if 200 <= status < 300 and isinstance(assist, dict):
			paid_tier = assist.get("paidTier") if isinstance(assist.get("paidTier"), dict) else {}
			cur_tier = assist.get("currentTier") if isinstance(assist.get("currentTier"), dict) else {}
			tier_id = str(paid_tier.get("id") or cur_tier.get("id") or "").lower()
			is_pro = "pro" in tier_id or "ultra" in tier_id
			if not project_id:
				project_id = str(assist.get("cloudaicompanionProject") or "").strip()

		body_req = {"project": project_id} if project_id else {}
		for url in QUOTA_SUMMARY_URLS:
			q_status, summary = await _cpa_api_call(http, config, account.auth_index, url, body_req)
			if 200 <= q_status < 300 and isinstance(summary, dict):
				parsed = parse_quota_summary(summary, is_pro=is_pro, email=account.email)
				if parsed is not None:
					return parsed
		return None
	finally:
		if own_client:
			await http.aclose()


def _load_model_map() -> Dict[str, str]:
	"""读取 CPA_MODEL_MAP（支持 JSON 对象或 k=v,k2=v2 覆盖），用于自定义模型映射。"""
	raw = os.environ.get("CPA_MODEL_MAP", "").strip()
	if not raw:
		return {}
	mapping: Dict[str, str] = {}
	if raw.startswith("{"):
		try:
			parsed = json.loads(raw)
			if isinstance(parsed, dict):
				for k, v in parsed.items():
					key = str(k or "").strip().lower()
					val = str(v or "").strip()
					if key and val:
						mapping[key] = val
				return mapping
		except Exception:
			return {}
	for item in raw.split(","):
		if "=" not in item:
			continue
		k, v = item.split("=", 1)
		key = k.strip().lower()
		val = v.strip()
		if key and val:
			mapping[key] = val
	return mapping


def cpa_model_for_spec(model_spec: Any, requested_model: str = "") -> Optional[str]:
	"""判断该模型请求能否由 CPA Antigravity 承接，并返回对应的 CPA 模型名。"""
	if model_spec is None:
		return None
	if getattr(model_spec, "feature", 0):
		return None
	if getattr(model_spec, "mode", None) in (3, 8):
		return None

	name = str(getattr(model_spec, "name", "") or "").lower()
	req = str(requested_model or "").strip().lower()
	overrides = _load_model_map()
	if req and req in overrides:
		return overrides[req]
	if name and name in overrides:
		return overrides[name]

	hex_id = getattr(model_spec, "hex_id", None)
	if name.startswith("gemini-4-hydrogen") or hex_id == HEX_HYDROGEN_4 or name in ("gemini-3.8-flash", "gemini-3.6-flash"):
		if req.endswith("-sonar"):
			return "gemini-4-hydrogen-sonar"
		if req.endswith("-xhigh"):
			return "gemini-4-hydrogen-xhigh"
		if req.endswith("-high") or "-thinking-high" in req:
			return "gemini-4-hydrogen-high"
		if req.endswith("-medium") or "-thinking-medium" in req:
			return "gemini-4-hydrogen-medium"
		if req.endswith("-low") or "-thinking-low" in req:
			return "gemini-4-hydrogen-low"
		think = getattr(model_spec, "think", None)
		if think == THINK_EXTENDED:
			return "gemini-4-hydrogen-high"
		if think == THINK_MEDIUM:
			return "gemini-4-hydrogen-medium"
		default_hydrogen = os.environ.get("CPA_HYDROGEN_DEFAULT_MODEL", "").strip() or "gemini-4-hydrogen-xhigh"
		return default_hydrogen
	if name in ("gemini-3.5-flash-lite", "gemini-2.5-flash"):
		return name
	return None


def _prepare_cpa_payload(prefix: str, cpa_model: str, payload: Dict[str, Any], *, stream: bool) -> Dict[str, Any]:
	out_payload = dict(payload)
	out_payload.pop("thinking_effort", None)
	out_payload.pop("think_effort", None)
	out_payload["model"] = f"{prefix}/{cpa_model}"
	out_payload["stream"] = stream
	return out_payload


async def forward_chat_completion(
	config: CpaConfig,
	prefix: str,
	cpa_model: str,
	payload: Dict[str, Any],
	requested_model: str,
) -> Dict[str, Any]:
	"""向 CPA 指定 prefix 账号发起非流式 OpenAI ChatCompletion 请求。"""
	out_payload = _prepare_cpa_payload(prefix, cpa_model, payload, stream=False)
	async with httpx.AsyncClient(timeout=config.timeout) as http:
		resp = await http.post(
			f"{config.base_url}/v1/chat/completions",
			headers={
				"Authorization": f"Bearer {config.api_key}",
				"Content-Type": "application/json",
			},
			json=out_payload,
		)
		resp.raise_for_status()
		data = resp.json()
	if isinstance(data, dict) and requested_model:
		data["model"] = requested_model
	return data


async def stream_chat_completion(
	config: CpaConfig,
	prefix: str,
	cpa_model: str,
	payload: Dict[str, Any],
	requested_model: str,
) -> AsyncIterator[str]:
	"""向 CPA 指定 prefix 账号发起流式 OpenAI ChatCompletion 请求，按 SSE 行透传。"""
	out_payload = _prepare_cpa_payload(prefix, cpa_model, payload, stream=True)
	async with httpx.AsyncClient(timeout=config.timeout) as http:
		async with http.stream(
			"POST",
			f"{config.base_url}/v1/chat/completions",
			headers={
				"Authorization": f"Bearer {config.api_key}",
				"Content-Type": "application/json",
			},
			json=out_payload,
		) as resp:
			resp.raise_for_status()
			async for line in resp.aiter_lines():
				if not line:
					continue
				if line.startswith("data: ") and requested_model and line != "data: [DONE]":
					raw_json = line[6:]
					try:
						chunk = json.loads(raw_json)
						if isinstance(chunk, dict):
							chunk["model"] = requested_model
							yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
							continue
					except Exception:
						pass
				yield f"{line}\n\n"
