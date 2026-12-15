"""多 Gemini Cookie 轮询池。

一份服务同时挂多个 Gemini 账号：请求按「在途请求少的优先」分配到某个账号，
某个账号失败就进冷却（指数退避）并自动换下一个号重试，冷却结束后自动放回池子。

配置来源（按顺序合并，按 1PSID 去重，先出现的优先）：

1. ``SECURE_1PSID`` / ``SECURE_1PSIDTS`` —— 单账号，兼容旧部署，永远排第一位
2. ``GEMINI_COOKIES`` —— JSON 数组，或每行 ``psid,psidts[,label]``
3. ``COOKIES_FILE`` 指向的文件（默认 ``secrets/cookies.txt``，存在才读），格式同 2

最小可用配置示例::

	# 老配置继续可用（单账号）
	SECURE_1PSID = xxx
	SECURE_1PSIDTS = yyy

	# 再多挂两个号
	GEMINI_COOKIES=[{"label":"号2","psid":"xxx","psidts":"yyy"},{"label":"号3","psid":"xxx","psidts":"yyy"}]

	# 或者用文件（每行 psid,psidts[,label]，支持 # 注释）
	COOKIES_FILE=secrets/cookies.txt
"""

from __future__ import annotations

import asyncio
import errno
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime
from enum import Enum
import hashlib
import json
import logging
import math
import os
import re
import socket
import ssl
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set

from gemini_webapi import GeminiClient
from gemini_webapi.constants import AccountStatus
from gemini_webapi.exceptions import AuthError, TemporarilyBlockedError, UsageLimitExceededError
from google_session import (
	cookie_domain_for_name,
	is_restriction_url,
	probe_gemini_app,
)

try:
	from curl_cffi.curl import CurlError as CurlError
	from curl_cffi.requests.exceptions import SSLError as CurlSSLError
except ImportError:  # pragma: no cover - curl_cffi is a runtime dependency
	CurlError = ()
	CurlSSLError = ()

logger = logging.getLogger(__name__)

SCHEDULING_EXPIRY_FIRST = "expiry_first"
SCHEDULING_LRU = "lru"
DEFAULT_RESERVE_5H_PCT = 3.0


def normalize_scheduling_strategy(value: Optional[str]) -> str:
	raw = (value or "").strip().lower()
	if raw in ("lru", "round_robin", "legacy"):
		return SCHEDULING_LRU
	return SCHEDULING_EXPIRY_FIRST


def normalize_reserve_5h_pct(value: Any) -> float:
	"""规范化 5h 剩余额度保护阈值（%）：0 表示关闭，最大允许 50%。"""
	if value is None or value == "":
		return DEFAULT_RESERVE_5H_PCT
	try:
		num = float(value)
	except (TypeError, ValueError):
		return DEFAULT_RESERVE_5H_PCT
	if not math.isfinite(num):
		return DEFAULT_RESERVE_5H_PCT
	return max(0.0, min(50.0, round(num, 2)))


def _extract_5h_window_status(quota: Optional[Dict[str, Any]]) -> tuple[Optional[float], Optional[float]]:
	"""从 quota_view 提取 5h 窗口的 (剩余百分比, reset_ts)。"""
	windows = (quota or {}).get("windows") or []
	for w in windows:
		if not isinstance(w, dict):
			continue
		name = str(w.get("window") or "").strip().lower()
		if name not in ("5h", "current_5h"):
			continue
		reset_ts = _parse_reset_timestamp(w.get("reset_at"))
		raw_pct = w.get("usage_percentage")
		raw_rem = w.get("remaining")
		rem_pct: Optional[float] = None
		if raw_pct is not None:
			try:
				rem_pct = max(0.0, min(100.0, 100.0 - float(raw_pct)))
			except (TypeError, ValueError):
				rem_pct = None
		if rem_pct is None and raw_rem is not None:
			try:
				if float(raw_rem) <= 0:
					rem_pct = 0.0
			except (TypeError, ValueError):
				pass
		return rem_pct, reset_ts
	return None, None


def _parse_reset_ts(raw: Any) -> Optional[float]:
	if not raw:
		return None
	if isinstance(raw, (int, float)):
		return float(raw)
	try:
		return datetime.fromisoformat(str(raw).strip()).timestamp()
	except Exception:
		return None

_PSID_SAFE = re.compile(r"^[\w\-.]+$")
_DELIMITERS = re.compile(r"[,;\t|]")
_COOKIE_PAIR = re.compile(r"([^=;\s]+)=([^;\r\n]*)")
_NETSCAPE_COOKIE_LINE = re.compile(
	r"^(?:#HttpOnly_)?([^\s#]+)\s+(TRUE|FALSE)\s+(\S+)\s+(TRUE|FALSE)\s+(\d+)\s+([^\s=]+)\s*(.*)$",
	re.IGNORECASE,
)
_TSV_NAME_RE = re.compile(r"^[\w.\-]+$")
_ALLOWED_COOKIE_DOMAINS = ("google.com", "gemini.google.com", "accounts.google.com")
_PSID_KEYS = ("__Secure-1PSID", "__Secure-3PSID")
_PSIDTS_KEYS = ("__Secure-1PSIDTS", "__Secure-3PSIDTS")


def _is_allowed_cookie_domain(domain: str) -> bool:
	cleaned = (domain or "").strip().lstrip(".").lower()
	if not cleaned:
		return True
	return any(cleaned == d or cleaned.endswith("." + d) for d in _ALLOWED_COOKIE_DOMAINS)


def _iter_structured_cookie_pairs(text: str) -> Optional[List[tuple[str, str]]]:
	"""识别 JSON / Netscape cookies.txt / DevTools 制表符复制格式；不命中则返回 None。"""
	stripped = text.strip()
	if stripped.startswith("[") or stripped.startswith("{"):
		try:
			payload = json.loads(stripped)
			items = None
			if isinstance(payload, list):
				items = payload
			elif isinstance(payload, dict):
				if isinstance(payload.get("cookies"), list):
					items = payload["cookies"]
				elif all(isinstance(k, str) and isinstance(v, (str, int, float)) for k, v in payload.items()):
					return [(k.strip(), str(v).strip()) for k, v in payload.items() if k.strip() and str(v).strip()]
			if isinstance(items, list):
				pairs: List[tuple[str, str]] = []
				for item in items:
					if not isinstance(item, dict):
						continue
					if not _is_allowed_cookie_domain(str(item.get("domain") or "")):
						continue
					name = str(item.get("name") or "").strip()
					value = str(item.get("value") or "").strip()
					if name and value:
						pairs.append((name, value))
				return pairs
		except Exception:
			pass

	lines = [line.strip("\r") for line in text.splitlines() if line.strip()]
	if not lines:
		return None

	has_netscape_header = any(line.lstrip().startswith("# Netscape HTTP Cookie File") for line in lines)
	pairs = []
	structured_hits = 0
	for raw_line in lines:
		line = raw_line.strip()
		if not line:
			continue
		m = _NETSCAPE_COOKIE_LINE.match(line)
		if m:
			structured_hits += 1
			domain, _flag, _path, _secure, _exp, name, value = m.groups()
			value = value.strip()
			if name and value and _is_allowed_cookie_domain(domain):
				pairs.append((name.strip(), value))
			continue
		if line.startswith("#"):
			continue
		if "\t" in raw_line:
			cols = raw_line.split("\t")
			name = cols[0].strip()
			value = cols[1].strip() if len(cols) >= 2 else ""
			if name and _TSV_NAME_RE.match(name):
				structured_hits += 1
				domain = cols[2].strip() if len(cols) >= 3 else ""
				if domain and "." in domain and not _is_allowed_cookie_domain(domain):
					continue
				if value:
					pairs.append((name, value))

	if structured_hits > 0 or has_netscape_header:
		return pairs
	return None


def split_cookie_bundle(*values: str) -> tuple:
	"""把「浏览器里复制的一整段 Cookie」或分开的 1PSID/1PSIDTS 归一成 (psid, psidts, extras)。

	支持 HTTP 请求头 ``k=v; k2=v2``、Netscape ``cookies.txt``、Cookie-Editor JSON 数组
	以及 DevTools Cookies 表格制表符文本。
	Google 多账号会话除了 1PSID/1PSIDTS，还要 OSID / __Secure-OSID / SID / SAPISID 这些
	cookie 才能选中正确的登录态；只发前两个会被重定向到 accounts.google.com 登录页，
	表现为「Cookie 保存成功但请求一直挂」。这里把整段都收下来，额外的放进 extras。
	"""
	psid_1 = psid_3 = ""
	psidts_1 = psidts_3 = ""
	extras: dict = {}

	def _record(name: str, value: str) -> None:
		nonlocal psid_1, psid_3, psidts_1, psidts_3
		if not name or not value:
			return
		if name == "__Secure-1PSID":
			psid_1 = psid_1 or value
		elif name == "__Secure-3PSID":
			psid_3 = psid_3 or value
			extras[name] = value
		elif name == "__Secure-1PSIDTS":
			psidts_1 = psidts_1 or value
		elif name == "__Secure-3PSIDTS":
			psidts_3 = psidts_3 or value
			extras[name] = value
		else:
			extras[name] = value

	for raw in values:
		text = (raw or "").strip()
		if not text:
			continue
		structured = _iter_structured_cookie_pairs(text)
		if structured is not None:
			for name, value in structured:
				_record(name, value)
			continue
		header_text = re.sub(r"^cookie\s*:\s*", "", text, flags=re.IGNORECASE)
		if "=" in header_text:
			for name, value in _COOKIE_PAIR.findall(header_text):
				_record(name.strip(), value.strip())
		elif not psid_1:
			psid_1 = text
		elif not psidts_1:
			psidts_1 = text

	psid = psid_1 or psid_3
	psidts = psidts_1 or psidts_3
	if not psid_1 and psid_3:
		extras.pop("__Secure-3PSID", None)
	if not psidts_1 and psidts_3:
		extras.pop("__Secure-3PSIDTS", None)
	return psid, psidts, extras


def serialize_extra_cookies(extras: dict) -> str:
	"""把额外 cookie 拼回 ``k=v; k=v`` 存进 .env。"""
	return "; ".join(f"{k}={v}" for k, v in extras.items() if k and v)


def load_extra_cookies() -> dict:
	"""从 ``GEMINI_EXTRA_COOKIES`` 读额外 cookie（整段 Cookie 里除 1PSID/1PSIDTS 之外的部分）。"""
	raw = (os.environ.get("GEMINI_EXTRA_COOKIES") or "").strip()
	if not raw:
		return {}
	extras = {}
	for name, value in _COOKIE_PAIR.findall(raw):
		name, value = name.strip(), value.strip()
		if name and name not in _PSID_KEYS and name not in _PSIDTS_KEYS:
			extras[name] = value
	return extras


KEEPER_UNUSABLE_STATUSES = frozenset({"auth_failed", "restricted"})


def apply_extra_cookies(client: Any, extras: Optional[Dict[str, str]]) -> None:
	"""按正确作用域把额外 cookie 写入 GeminiClient（兼容真实 Cookies jar 与测试假对象）。"""
	cleaned = {str(k): str(v) for k, v in (extras or {}).items() if k and v}
	if not cleaned:
		return
	jar = getattr(client, "cookies", None)
	setter = getattr(jar, "set", None)
	if callable(setter):
		try:
			for name, value in cleaned.items():
				setter(name, value, domain=cookie_domain_for_name(name), path="/", secure=True)
			return
		except TypeError:
			pass
	client.cookies = cleaned


# 老口径额度桶（x/y credits）属于哪个 usage_info 窗口，只认这两个键。
USAGE_WINDOW_KEYS = ("current_5h", "weekly")
# 桶容量与 usage_info 反推容量的允许相对误差
BUCKET_CAPACITY_TOLERANCE = 0.01
# 桶 reset 与窗口 reset 的允许偏差（两次 RPC 生成时间不同）
BUCKET_RESET_TOLERANCE = 60.0
# 桶 remaining 与窗口 remaining_credits 视为同一窗口的容差（credits）
BUCKET_REMAINING_TOLERANCE = 1.0
# 桶反推 usage_level 与窗口 usage_level 视为同一窗口的容差
USAGE_LEVEL_TOLERANCE = 0.002
# 窗口已耗尽却拿不到 reset 时的保守回退：宁可晚放号，不可提前放号
WINDOW_FALLBACK_COOLDOWN = {"current_5h": 5 * 3600.0, "weekly": 7 * 86400.0}
# 冷却上限 sanity cap：脏 reset（30 天后之类）不能把账号关死
MAX_COOLDOWN_SANITY = 30 * 86400.0
QUOTA_RESET_REFRESH_GRACE_SECONDS = 2.0


def _usage_windows(info: Any) -> Dict[str, Dict[str, Any]]:
	"""取出 usage_info 里实际存在的窗口条目（current_5h / weekly）。"""
	if not isinstance(info, dict):
		return {}
	return {key: info[key] for key in USAGE_WINDOW_KEYS if isinstance(info.get(key), dict)}


def _usage_window_capacity(metric: Any) -> Optional[float]:
	"""用精确 usage_level 与剩余额度反推窗口总容量。

	``usage_level`` 是上游给的未取整浮点（0~1）；``usage_percentage`` 是四舍五入到
	整数的展示值，小额度窗口（如 599/600）反推出来会差出几十倍，所以这里只认
	usage_level。用满（>=1）时剩余额度已经归零，反推不出容量，交给 reset 兜底。
	"""
	if not isinstance(metric, dict):
		return None
	remaining = metric.get("remaining_credits")
	level = metric.get("usage_level")
	if not isinstance(remaining, (int, float)) or isinstance(remaining, bool):
		return None
	if not isinstance(level, (int, float)) or isinstance(level, bool):
		return None
	remaining = float(remaining)
	level = float(level)
	if not math.isfinite(remaining) or not math.isfinite(level):
		return None
	if remaining < 0 or level < 0 or level >= 1:
		return None
	if level == 0:
		return remaining if remaining > 0 else None
	capacity = remaining / (1.0 - level)
	return capacity if capacity > 0 else None


def _window_by_capacity(item: Dict[str, Any], windows: Dict[str, Dict[str, Any]]) -> tuple[Optional[str], bool]:
	"""按桶的 total 比对窗口容量。

	返回 ``(窗口, 是否有多个候选)``：唯一命中才返回窗口名；两个窗口容量相同或落进
	同一个 1% 区间时无法区分，第二个元素为 True，调用方不应再猜。
	"""
	total = item.get("total")
	if not isinstance(total, (int, float)) or isinstance(total, bool):
		return None, False
	total = float(total)
	if not math.isfinite(total) or total <= 0:
		return None, False
	capacities = {key: _usage_window_capacity(windows.get(key)) for key in USAGE_WINDOW_KEYS}
	known = {key: value for key, value in capacities.items() if value is not None}
	if len(known) == 2:
		left, right = known.values()
		if abs(left - right) <= max(left, right) * BUCKET_CAPACITY_TOLERANCE:
			# 两个窗口容量一样，桶的 total 再准也分不出来
			return None, True
	matches = []
	for key in USAGE_WINDOW_KEYS:
		capacity = capacities.get(key)
		if capacity is None:
			continue
		if abs(total - capacity) <= capacity * BUCKET_CAPACITY_TOLERANCE:
			matches.append(key)
	if len(matches) > 1:
		return None, True
	return (matches[0] if matches else None), False


def _window_by_reset(item: Dict[str, Any], windows: Dict[str, Dict[str, Any]]) -> Optional[str]:
	"""按 reset 时间匹配窗口；同时命中两个窗口时返回 None，不按顺序猜。"""
	reset_ts = _parse_reset_timestamp(item.get("reset_time"))
	if reset_ts is None:
		return None
	matches = []
	for key in USAGE_WINDOW_KEYS:
		metric_reset = _parse_reset_timestamp(windows.get(key, {}).get("reset_at"))
		if metric_reset is not None and abs(metric_reset - reset_ts) <= BUCKET_RESET_TOLERANCE:
			matches.append(key)
	return matches[0] if len(matches) == 1 else None


def _window_by_remaining(item: Dict[str, Any], windows: Dict[str, Dict[str, Any]]) -> Optional[str]:
	"""用「是否已用尽」排除窗口：桶已归零就不可能属于还有剩余的窗口，反之亦然。

	窗口用尽时 usage_level 顶到 1，容量反推失效，这条是唯一的数值证据。
	"""
	remaining = item.get("remaining")
	if not isinstance(remaining, (int, float)) or isinstance(remaining, bool):
		return None
	remaining = float(remaining)
	if not math.isfinite(remaining):
		return None
	survivors = []
	for key in USAGE_WINDOW_KEYS:
		window_remaining = windows.get(key, {}).get("remaining_credits")
		if not isinstance(window_remaining, (int, float)) or isinstance(window_remaining, bool):
			continue
		if (remaining <= 0) != (float(window_remaining) <= 0):
			continue
		survivors.append(key)
	return survivors[0] if len(survivors) == 1 else None


def _window_by_exact_remaining(item: Dict[str, Any], windows: Dict[str, Dict[str, Any]]) -> Optional[str]:
	"""桶 remaining 与窗口 remaining_credits 精确对上（容差 1 credit）时唯一判定。

	老口径桶和 usage_info 是同一时刻的两份快照，剩余量对得上就是同一窗口；这条在
	桶没有 total（反推不出容量）时仍然有效。
	"""
	remaining = item.get("remaining")
	if not isinstance(remaining, (int, float)) or isinstance(remaining, bool):
		return None
	remaining = float(remaining)
	if not math.isfinite(remaining):
		return None
	matches = []
	for key in USAGE_WINDOW_KEYS:
		window_remaining = windows.get(key, {}).get("remaining_credits")
		if not isinstance(window_remaining, (int, float)) or isinstance(window_remaining, bool):
			continue
		if abs(remaining - float(window_remaining)) <= BUCKET_REMAINING_TOLERANCE:
			matches.append(key)
	return matches[0] if len(matches) == 1 else None


def _window_by_usage_level(item: Dict[str, Any], windows: Dict[str, Dict[str, Any]]) -> Optional[str]:
	"""用桶的 remaining/total 反推 usage_level，与窗口 usage_level 比对。

	容量反推在窗口用尽（usage_level 顶到 1）时失效，但桶自己的用量比例还能算：
	1 - remaining/total 与窗口 usage_level 一致时就是同一窗口。
	"""
	remaining = item.get("remaining")
	total = item.get("total")
	if not isinstance(remaining, (int, float)) or isinstance(remaining, bool):
		return None
	if not isinstance(total, (int, float)) or isinstance(total, bool):
		return None
	remaining = float(remaining)
	total = float(total)
	if not math.isfinite(remaining) or not math.isfinite(total) or total <= 0:
		return None
	if remaining < 0 or remaining > total:
		return None
	bucket_level = 1.0 - remaining / total
	if bucket_level >= 1.0 - USAGE_LEVEL_TOLERANCE:
		# 已耗尽的桶 level 恒为 1，对“哪个窗口耗尽”没有区分力
		return None
	matches = []
	for key in USAGE_WINDOW_KEYS:
		level = windows.get(key, {}).get("usage_level")
		if not isinstance(level, (int, float)) or isinstance(level, bool):
			continue
		if not math.isfinite(float(level)):
			continue
		if abs(bucket_level - float(level)) <= USAGE_LEVEL_TOLERANCE:
			matches.append(key)
	return matches[0] if len(matches) == 1 else None


def _has_numeric_window_evidence(windows: Dict[str, Dict[str, Any]]) -> bool:
	"""usage_info 是否给出了可用于判定的数值（remaining_credits / usage_level）。

	只有 usage_percentage（四舍五入到整数的展示值）不算数值证据。
	"""
	return any(_window_has_numeric_evidence(windows.get(key)) for key in USAGE_WINDOW_KEYS)


def _window_has_numeric_evidence(metric: Any) -> bool:
	"""单个窗口是否带 remaining_credits / usage_level 这类精确数值。"""
	if not isinstance(metric, dict):
		return False
	for field in ("remaining_credits", "usage_level"):
		value = metric.get(field)
		if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)):
			return True
	return False


def _bucket_reset_matches_window(item: Dict[str, Any], key: str, windows: Dict[str, Dict[str, Any]]) -> bool:
	"""桶的 reset 是否对得上某个窗口的 reset（两者都有值且足够接近）。"""
	bucket_reset = _parse_reset_timestamp(item.get("reset_time"))
	window_reset = _parse_reset_timestamp(windows.get(key, {}).get("reset_at"))
	if bucket_reset is None or window_reset is None:
		return False
	return abs(bucket_reset - window_reset) <= BUCKET_RESET_TOLERANCE


def _missing_window_hint(
	item: Dict[str, Any],
	windows: Dict[str, Dict[str, Any]],
	missing_windows: Sequence[str],
) -> Optional[str]:
	"""单窗口缺失时，判断这个归不到窗口的桶能不能算缺失窗口的证据。

	先看上游自带的 ``window``，再拿桶的 reset 与缺失窗口的 reset 比对；都对不上就
	返回 None，由调用方把它的 reset 当保守候选。
	"""
	declared = item.get("window")
	if declared in missing_windows:
		return declared
	matches = [key for key in missing_windows if _bucket_reset_matches_window(item, key, windows)]
	return matches[0] if len(matches) == 1 else None


def _bucket_reset_collides_with_known(
	item: Dict[str, Any],
	windows: Dict[str, Dict[str, Any]],
	known_windows: Sequence[str],
) -> bool:
	"""桶的 reset 是否撞上了某个已知窗口的 reset。

	上游返回的常是「当前生效窗口」的重置点，所以撞车时这个 reset 不能当成缺失窗口
	自己的重置时间，得退回保守回退。
	"""
	return any(_bucket_reset_matches_window(item, key, windows) for key in known_windows)


def _window_is_exhausted(metric: Any) -> bool:
	"""窗口是否已用尽（剩余 0 / 百分比 100 / usage_level 顶到 1）。"""
	if not isinstance(metric, dict):
		return False
	remaining = metric.get("remaining_credits")
	if isinstance(remaining, (int, float)) and not isinstance(remaining, bool) and float(remaining) <= 0:
		return True
	level = metric.get("usage_level")
	if isinstance(level, (int, float)) and not isinstance(level, bool) and math.isfinite(float(level)):
		# usage_level 是精确值；usage_percentage 会四舍五入到 100，0.996 会误判成用尽
		return float(level) >= 1
	usage_pct = metric.get("usage_percentage")
	if isinstance(usage_pct, (int, float)) and not isinstance(usage_pct, bool) and float(usage_pct) >= 100:
		return True
	return False


def _bucket_is_exhausted(item: Dict[str, Any]) -> bool:
	"""老口径桶是否已用尽（剩余 0 或百分比 100）。"""
	remaining = item.get("remaining")
	if isinstance(remaining, (int, float)) and not isinstance(remaining, bool) and float(remaining) <= 0:
		return True
	usage_pct = item.get("usage_percentage")
	if isinstance(usage_pct, (int, float)) and not isinstance(usage_pct, bool) and float(usage_pct) >= 100:
		return True
	return False


def resolve_quota_bucket_window(item: Any, usage_info: Any, *, now: Optional[float] = None) -> Optional[str]:
	"""判定老口径额度桶（x/y credits）属于 usage_info 的哪个窗口。

	优先用数值证据：桶的 ``total`` 对比两个窗口的容量（remaining/(1-usage_level)），
	只有唯一窗口落在 1% 误差内才算数；窗口用尽导致容量反推失效时，用桶的
	``1 - remaining/total`` 与窗口 ``usage_level`` 比对（已耗尽的桶不参与，level=1
	对窗口没有区分力）；随后若桶声明的窗口在 usage_info 里缺失（没有数值证据），
	采信这个声明；再其次比对桶 ``remaining`` 与窗口 ``remaining_credits``（容差 1
	credit），最后用「是否已用尽」排除窗口。上游周桶的 ``reset_time`` 有时正好等于
	5 小时窗口的 reset（RPC 返回的是当前生效窗口的重置点），只按时间匹配会把周额度
	标成「当前5小时窗口」，所以 reset 只在两个窗口都没有任何数值证据时才兜底。

	恰好一个窗口缺失、桶又已耗尽时按「宁晚放不早放」处理：容量匹配到已知窗口才算
	已知窗口，否则只认声明或「reset 明显超出已知窗口长度」，再否则返回 None（面板
	显示窗口未知，冷却按缺失窗口的保守回退），绝不因为 remaining 撞车提前放号。

	返回 None 表示无法确定：面板显示「窗口未知」，冷却也不据此截断。
	"""
	if not isinstance(item, dict):
		return None
	ts = time.time() if now is None else float(now)
	windows = _usage_windows(usage_info)
	numeric_windows = [key for key in USAGE_WINDOW_KEYS if _window_has_numeric_evidence(windows.get(key))]
	missing_windows = [key for key in USAGE_WINDOW_KEYS if key not in numeric_windows]
	window, ambiguous = _window_by_capacity(item, windows)
	if window is not None:
		return window
	if ambiguous:
		# 容量相同/相近时 reset 往往也同时命中，再猜就是复现旧 bug
		return None
	window = _window_by_usage_level(item, windows)
	if window is not None:
		return window
	declared = item.get("window")
	if len(missing_windows) == 1 and _bucket_is_exhausted(item):
		missing = missing_windows[0]
		if declared == missing:
			return missing
		reset_ts = _parse_reset_timestamp(item.get("reset_time"))
		known = numeric_windows[0]
		if reset_ts is not None and reset_ts > ts + WINDOW_FALLBACK_COOLDOWN[known]:
			# reset 明显超出已知窗口的长度，只可能是缺失窗口的桶
			return missing
		return None
	if declared in USAGE_WINDOW_KEYS and not _window_has_numeric_evidence(windows.get(declared)):
		# 桶声明的窗口在 usage_info 里没有数值证据：声明比 remaining 碰撞更可信
		return declared
	window = _window_by_exact_remaining(item, windows)
	if window is not None:
		return window
	window = _window_by_remaining(item, windows)
	if window is not None:
		return window
	if not _has_numeric_window_evidence(windows):
		# 两个窗口都没有数值证据时才允许按 reset 兜底（旧行为）
		window = _window_by_reset(item, windows)
		if window is not None:
			return window
		if declared in USAGE_WINDOW_KEYS:
			return declared
	# 有数值证据却对不上任何窗口：不猜
	return None


def quota_view(client: Any) -> Optional[Dict[str, Any]]:
	"""把 gemini-webapi 客户端的额度/套餐信息压成管理面板能直接渲染的结构。

	``usage_info`` 是新的算力用量口径：tier(FREE/PRO/ULTRA) + 5 小时/每周窗口 +
	AI credits；``quotas`` 是老口径的按模型桶（x/y credits）。两者都收，前端择优显示。
	"""
	if client is None:
		return None

	info = getattr(client, "usage_info", None)
	info = info if isinstance(info, dict) else {}
	tier = info.get("tier") if isinstance(info.get("tier"), dict) else {}

	view: Dict[str, Any] = {
		"tier": tier.get("label"),
		"subscription": info.get("use_overage_ai_credits"),
		"ai_credits_remaining": info.get("ai_credits_remaining"),
		"windows": [],
		"buckets": [],
	}

	for key in ("current_5h", "weekly"):
		window = info.get(key)
		if isinstance(window, dict):
			view["windows"].append(
				{
					"window": window.get("window") or key,
					"remaining": window.get("remaining_credits"),
					"usage_percentage": window.get("usage_percentage"),
					"reset_at": window.get("reset_at"),
				}
			)

	quotas = getattr(client, "quotas", None)
	quotas = quotas if isinstance(quotas, dict) else {}
	for quota_id, item in quotas.items():
		if quota_id == "usage_info" or not isinstance(item, dict):
			continue
		if item.get("remaining") is None and item.get("total") is None:
			continue
		# 老口径的 quota RPC 不带窗口名，按数值证据判定（周桶的 reset 常与 5 小时
		# 窗口重合，只按时间匹配会把周额度标成 5 小时窗口）。
		window = resolve_quota_bucket_window(item, info)
		view["buckets"].append(
			{
				"label": item.get("label") or quota_id,
				"remaining": item.get("remaining"),
				"total": item.get("total"),
				"usage_percentage": item.get("usage_percentage"),
				"window": window,
			}
		)

	if not view["tier"] and not view["windows"] and not view["buckets"]:
		return None
	return view


def _next_quota_reset_at(view: Any, now: Optional[float] = None) -> Optional[float]:
	if not isinstance(view, dict) or not isinstance(view.get("windows"), list):
		return None
	ts = time.time() if now is None else float(now)
	resets = []
	for window in view["windows"]:
		if not isinstance(window, dict):
			continue
		name = str(window.get("window") or "").strip().lower()
		if name not in {"5h", "current_5h", "weekly", "week", "7d"}:
			continue
		reset_at = _parse_reset_timestamp(window.get("reset_at"))
		if reset_at is not None and ts < reset_at <= ts + MAX_COOLDOWN_SANITY:
			resets.append(reset_at)
	return min(resets) if resets else None

# 命中这些字样就认为会话本身失效了，得丢掉客户端重建（而不是只冷却一下）
AUTH_FAILURE_HINTS = (
	"401",
	"403",
	"unauthorized",
	"forbidden",
	"are you signed in",
	"signed in",
	"log in",
	"logged in",
	"login required",
	"session expired",
	"invalid cookie",
	# Gemini 网页端实际会返回 Permission denied (UNAUTHENTICATED)：这条以前没在表里，
	# 于是真失效的会话既没被丢弃、也没进长冷却，下一轮还拿它去撞。
	"unauthenticated",
	"could not authenticate",
	"authentication failed",
)


class CookiePoolUnavailable(RuntimeError):
	"""池里没有任何账号可借（配置为空、全部冷却或全部初始化失败）。"""


class CookiePoolUnauthenticated(CookiePoolUnavailable):
	"""本次可选账号的登录均被拒绝。"""


class QuotaExhaustedError(RuntimeError):
	"""当前账号对应模型额度已满，应冷却原号并切号重开。"""


def _is_unauthenticated(client: Any) -> bool:
	return getattr(getattr(client, "account_status", None), "name", None) == "UNAUTHENTICATED"


def _is_restriction_url(url: str) -> bool:
	return is_restriction_url(url)


def mask_secret(value: str, keep: int = 4) -> str:
	"""把 cookie 之类的东西打码后用于日志和面板展示。"""
	if not value:
		return ""
	if len(value) <= keep * 2:
		return "***"
	return f"{value[:keep]}***{value[-keep:]}"


def mask_email(value: str) -> str:
	"""邮箱脱敏：保留首字符与域名，例如 h***@gmail.com。"""
	email = (value or "").strip()
	if "@" not in email:
		return ""
	local, _, domain = email.partition("@")
	if not local or not domain:
		return ""
	head = local[0]
	return f"{head}***@{domain}"


_HTML_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_IGNORED_EMAIL_DOMAINS = ("google.com", "accounts.google.com", "gstatic.com", "googleapis.com", "googleusercontent.com")
_ASSET_TLDS = {
	"png", "jpg", "jpeg", "gif", "webp", "svg", "ico",
	"css", "js", "mjs", "map", "woff", "woff2", "ttf", "eot",
	"json", "xml", "wasm", "html",
}


def extract_email_from_html(text: str) -> str:
	"""从 Gemini 网页 HTML 里提取真实登录邮箱，跳过静态资源名（如 icon@2x.png）与内部域名。"""
	for candidate in _HTML_EMAIL_RE.findall(text or ""):
		lowered = candidate.lower()
		_, _, domain = lowered.partition("@")
		tld = domain.rsplit(".", 1)[-1]
		if tld in _ASSET_TLDS:
			continue
		if any(domain == d or domain.endswith("." + d) for d in _IGNORED_EMAIL_DOMAINS):
			continue
		return candidate
	return ""


@dataclass(frozen=True)
class CookieEntry:
	"""一个 Gemini 账号（1PSID + 1PSIDTS）。"""

	psid: str
	psidts: str
	label: str = ""

	@property
	def name(self) -> str:
		"""日志 / 面板里的账号名字。"""
		return self.label or mask_secret(self.psid)


def _slot_log_name(slot: "ClientSlot") -> str:
	"""日志里区分未命名同前缀账号：优先用 label，其次脱敏邮箱或槽位序号。"""
	if slot.entry.label:
		return slot.entry.label
	if slot.email:
		return f"{mask_email(slot.email)}({slot.entry.name})"
	return f"{slot.entry.name}#{slot.index + 1}"


def _entry_from_delimited(line: str) -> CookieEntry:
	"""解析 ``psid,psidts[,label]`` 一行。"""
	parts = [part.strip() for part in _DELIMITERS.split(line) if part.strip()]
	if len(parts) < 2:
		raise ValueError(f"无法解析 Cookie 行（需要 psid,psidts[,label]）：{mask_secret(line)}")
	return CookieEntry(parts[0], parts[1], parts[2] if len(parts) > 2 else "")


def parse_cookie_entries(raw: str) -> List[CookieEntry]:
	"""解析多 Cookie 配置：JSON 数组（对象或字符串）或每行 ``psid,psidts[,label]``。"""
	text = (raw or "").strip()
	if not text:
		return []

	if text[0] in "{[":
		try:
			data = json.loads(text)
		except json.JSONDecodeError as e:
			raise ValueError(f"Cookie 配置不是合法 JSON：{e}") from e

		if isinstance(data, dict):
			# 允许 {"cookies": [...]} / {"accounts": [...]} / 直接一个账号对象
			for key in ("cookies", "accounts", "data"):
				if isinstance(data.get(key), list):
					data = data[key]
					break
			else:
				data = [data]
		if not isinstance(data, list):
			raise ValueError("Cookie 配置的 JSON 根节点必须是数组或含 cookies/accounts 数组的对象")

		entries: List[CookieEntry] = []
		for item in data:
			if isinstance(item, str):
				entries.append(_entry_from_delimited(item))
			elif isinstance(item, dict):
				psid = str(item.get("psid") or item.get("secure_1psid") or item.get("__Secure-1PSID") or "").strip()
				psidts = str(item.get("psidts") or item.get("secure_1psidts") or item.get("__Secure-1PSIDTS") or "").strip()
				label = str(item.get("label") or item.get("name") or "").strip()
				if psid and psidts:
					entries.append(CookieEntry(psid, psidts, label))
				else:
					logger.warning("跳过一条缺少 psid/psidts 的 Cookie 配置：%s", mask_secret(psid))
			else:
				logger.warning("跳过一条类型不支持的 Cookie 配置：%r", type(item).__name__)
		return entries

	entries = []
	for line in text.splitlines():
		line = line.strip()
		if not line or line.startswith("#"):
			continue
		entries.append(_entry_from_delimited(line))
	return entries


def default_cookie_file() -> str:
	"""默认的 cookie 文件路径（``GEMINI_COOKIE_PATH`` 或项目下 secrets 目录）。"""
	base = os.environ.get("GEMINI_COOKIE_PATH") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "secrets")
	return os.path.join(base, "cookies.txt")


def dedupe_entries(entries: Sequence[CookieEntry]) -> List[CookieEntry]:
	"""按 1PSID 去重，先出现的优先（单账号环境变量永远排第一）。"""
	seen: Set[str] = set()
	unique: List[CookieEntry] = []
	for entry in entries:
		if not entry.psid or not entry.psidts or entry.psid in seen:
			continue
		seen.add(entry.psid)
		unique.append(entry)
	return unique


def load_cookie_entries(single: Optional[tuple] = None) -> List[CookieEntry]:
	"""合并环境变量与 cookie 文件，得到本次进程要轮询的账号列表。

	``single`` 传入运行时单账号 (1PSID, 1PSIDTS) 时优先用它，而不是读 os.environ：
	管理面板保存 Cookie 只更新了 main 的模块变量（没写 os.environ），池子按环境变量
	重建会拿到旧值，这条参数就是为了让「面板改完立刻生效」成立。
	"""
	entries: List[CookieEntry] = []

	if single is None:
		psid = (os.environ.get("SECURE_1PSID") or "").strip()
		psidts = (os.environ.get("SECURE_1PSIDTS") or "").strip()
	else:
		psid = (single[0] or "").strip()
		psidts = (single[1] or "").strip()
	if psid and psidts:
		entries.append(CookieEntry(psid, psidts, "environment"))

	try:
		entries.extend(parse_cookie_entries(os.environ.get("GEMINI_COOKIES", "")))
	except ValueError as e:
		logger.error("GEMINI_COOKIES 解析失败，已跳过：%s", e)

	cookie_file = (os.environ.get("COOKIES_FILE") or "").strip() or default_cookie_file()
	if os.path.exists(cookie_file):
		try:
			entries.extend(parse_cookie_entries(Path(cookie_file).read_text(encoding="utf-8")))
		except Exception as e:
			logger.error("读取 COOKIES_FILE=%s 失败，已跳过：%s", cookie_file, e)

	return dedupe_entries(entries)


def looks_like_auth_failure(message: str) -> bool:
	"""返回这句报错是否意味着会话失效（需要丢客户端重建）。"""
	lowered = (message or "").lower()
	return any(hint in lowered for hint in AUTH_FAILURE_HINTS)


def is_transient_network_failure(error: BaseException) -> bool:
	"""网络路径失败，不将其当作 Cookie/账号故障。"""
	seen = set()
	current = error
	network_errno = {
		errno.ECONNABORTED, errno.ECONNREFUSED, errno.ECONNRESET, errno.EHOSTUNREACH,
		errno.ENETUNREACH, errno.ETIMEDOUT, errno.EPIPE,
	}
	curl_network_codes = {5, 6, 7, 18, 28, 35, 52, 55, 56, 92}
	while current is not None and id(current) not in seen:
		seen.add(id(current))
		if isinstance(current, (TimeoutError, asyncio.TimeoutError)) and "client.init 超过" in str(current):
			return False
		if isinstance(current, (TemporarilyBlockedError, ssl.SSLError, TimeoutError,
					 asyncio.TimeoutError, ConnectionError, socket.gaierror)) or (
			CurlSSLError and isinstance(current, CurlSSLError)
		):
			return True
		if isinstance(current, OSError) and getattr(current, 'errno', None) in network_errno:
			return True
		response = getattr(current, 'response', None)
		status = getattr(current, 'status_code', None) or getattr(response, 'status_code', None)
		if status in {500, 502, 503, 504, 520, 521, 522, 523, 524}:
			return True
		message = str(current).lower()
		if re.search(
			r"curl:\s*\((?:5|6|7|18|28|35|52|55|56|92)\)(?:\D|$)|ssl_connect|ssl_error_syscall|"
			r"your ip address has been temporarily flagged or blocked by google|"
			r"\bhttp\s*(?:500|502|503|504|520|521|522|523|524)\b",
			message,
		):
			return True
		if CurlError and isinstance(current, CurlError):
			if getattr(current, "code", None) in curl_network_codes:
				return True
		current = current.__cause__ or current.__context__
	return False


_QUOTA_STATUS_RE = re.compile(r"Task 通道返回状态\s*(?:429|8)\s*:", re.IGNORECASE)
_QUOTA_TEXT_RE = re.compile(
	r"usage limit exceeded|resource_exhausted|quota exceeded|rate limit exceeded|"
	r"too many requests|\bhttp\s*429\b|\b429\s+too many requests\b",
	re.IGNORECASE,
)


def is_quota_exhausted_error(error: BaseException) -> bool:
	"""识别账号级额度耗尽 / 429 限流（与代理 IP 临时封禁区分开）。"""
	if is_transient_network_failure(error):
		return False
	seen = set()
	current = error
	while current is not None and id(current) not in seen:
		seen.add(id(current))
		if isinstance(current, (UsageLimitExceededError, QuotaExhaustedError)):
			return True
		text = str(current)
		if _QUOTA_STATUS_RE.search(text) or _QUOTA_TEXT_RE.search(text):
			return True
		current = current.__cause__ or current.__context__
	return False


def quota_bucket_for_spec(spec: Any) -> str:
	"""把模型映射成额度桶名（pro / flash / all），避免 Flash 满误杀 Pro。"""
	if spec is None:
		return "all"
	mode = getattr(spec, "mode", None)
	name = str(getattr(spec, "name", "") or "").lower()
	if mode in (3, 8) or any(tag in name for tag in ("carbon", "neon", "argon", "pro", "ultra")):
		return "pro"
	if mode == 1 or any(tag in name for tag in ("hydrogen", "flash")):
		return "flash"
	return "all"


def _parse_reset_timestamp(raw: Any) -> Optional[float]:
	value: Optional[float] = None
	if isinstance(raw, (int, float)) and not isinstance(raw, bool):
		value = float(raw)
	elif isinstance(raw, str) and raw.strip():
		text = raw.strip()
		try:
			value = float(text)
		except ValueError:
			try:
				value = datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
			except ValueError:
				return None
	# NaN/Inf/负值都是脏数据，按缺失处理
	if value is None or not math.isfinite(value) or value <= 0:
		return None
	return value


def extract_quota_reset_until(
	client: Any,
	bucket: str = "all",
	*,
	now: Optional[float] = None,
	default_cooldown: Optional[float] = 900.0,
) -> float:
	"""仅从客户端内存已缓存的配额数据里提取重置时间，不额外发网络查询。

	证据强度从高到低：

	1. usage_info 的窗口数值是权威：窗口耗尽且带 reset_at 时直接用它；
	2. 窗口耗尽但缺 reset_at 时，用能归属到该窗口的老口径桶 reset 补，并按该窗口
	   自身的长度夹紧（5h 最多 5 小时、weekly 最多 7 天），脏 reset 不会把号关很久；
	3. 仍然没有就按窗口保守回退（5h → 5 小时，weekly → 7 天），不退回默认 900s；
	4. 只有 current_5h 与 weekly **两个窗口都有数值证据**时，无法归属的老口径桶才
	   一律不参与（避免陈旧/脏桶把账号关几十天）；只缺一个窗口时，无法归属的桶是
	   该缺失窗口的唯一证据，按「自带 window → reset 比对 → 至少当保守候选」处理。
	   缺失窗口的桶 reset 若与已知窗口的 reset 撞车（上游返回的是当前生效窗口的
	   重置点），不采信，直接按该窗口保守回退。

	已知上游 reset 不按 24 小时截断（否则周额度耗尽会被提前放号），只有
	``MAX_COOLDOWN_SANITY``（30 天）的脏数据上限。
	"""
	ts = time.time() if now is None else float(now)
	info = getattr(client, "usage_info", None) if client is not None else None
	info = info if isinstance(info, dict) else {}
	windows = _usage_windows(info)
	numeric_windows = [key for key in USAGE_WINDOW_KEYS if _window_has_numeric_evidence(windows.get(key))]
	missing_windows = [key for key in USAGE_WINDOW_KEYS if key not in numeric_windows]
	# 归不到任何窗口、且没有缺失窗口可挂靠时的保守证据
	legacy_candidates: List[float] = []
	# 能归属到某窗口的桶 reset，用来补该窗口缺失的 reset_at（按窗口长度夹紧）
	window_reset_hints: Dict[str, float] = {}
	# 缺失窗口已有耗尽证据，但桶的 reset 不可信（缺失或与已知窗口撞车）
	missing_exhausted: Set[str] = set()
	# 归不到窗口的桶只能当缺失窗口的证据，不能超过缺失窗口自身的长度
	legacy_ceiling = ts + (
		max(WINDOW_FALLBACK_COOLDOWN[key] for key in missing_windows) if missing_windows else 0.0
	)

	def _add_hint(key: str, value: float) -> None:
		# 窗口自己的长度就是该窗口 reset 的天然上限，脏 reset 不能超过它
		ceiling = ts + WINDOW_FALLBACK_COOLDOWN[key]
		window_reset_hints[key] = max(window_reset_hints.get(key, 0.0), min(value, ceiling))

	if client is not None:
		quotas = getattr(client, "quotas", None)
		if isinstance(quotas, dict):
			for qid, item in quotas.items():
				if qid == "usage_info" or not isinstance(item, dict):
					continue
				action_id = item.get("action_id")
				label = str(item.get("label") or qid).lower()
				if bucket == "pro" and action_id != 4 and "pro" not in label:
					continue
				if bucket == "flash" and action_id not in (11, 15) and "flash" not in label:
					continue
				remaining = item.get("remaining")
				total = item.get("total")
				usage_pct = item.get("usage_percentage")
				exhausted = (
					(isinstance(remaining, (int, float)) and isinstance(total, (int, float)) and total > 0 and remaining <= 0)
					or (isinstance(usage_pct, (int, float)) and usage_pct >= 100)
				)
				if not exhausted:
					continue
				reset_ts = _parse_reset_timestamp(item.get("reset_time"))
				# 与面板共用同一套判定：容量/用量比例强匹配已知窗口优先，否则桶声明
				# 的缺失窗口优先，再否则按 remaining/reset 兜底（见 resolve 的文档）。
				window = resolve_quota_bucket_window(item, info, now=ts)
				if window is None:
					if not missing_windows:
						# 两个窗口都有数值证据：归不到窗口的桶一律不参与冷却
						continue
					hint = _missing_window_hint(item, windows, missing_windows)
					if hint is None:
						if len(missing_windows) == 1 and _bucket_is_exhausted(item):
							# 只有一个窗口缺失且桶已耗尽：无法证明它不属于缺失窗口，
							# 按缺失窗口的保守回退，不能提前按已知窗口放号
							missing_exhausted.add(missing_windows[0])
							continue
						# 仍然归不到缺失窗口：至少把它的 reset 当保守候选，别直接丢
						if reset_ts is not None and reset_ts > ts:
							legacy_candidates.append(min(reset_ts, legacy_ceiling))
						continue
					window = hint
				if window in numeric_windows:
					metric = windows.get(window)
					if not _window_is_exhausted(metric):
						# usage_info 已刷新且该窗口还有额度，陈旧桶快照不能延长冷却；
						# 但 reset 对不上已知窗口时，它可能是缺失窗口的桶
						if missing_windows and not _bucket_reset_matches_window(item, window, windows):
							if reset_ts is not None and reset_ts > ts:
								_add_hint(missing_windows[0], reset_ts)
						continue
					if _parse_reset_timestamp(metric.get("reset_at")) is not None:
						if missing_windows and not _bucket_reset_matches_window(item, window, windows):
							if reset_ts is not None and reset_ts > ts:
								_add_hint(missing_windows[0], reset_ts)
						continue
					if reset_ts is not None and reset_ts > ts:
						_add_hint(window, reset_ts)
					continue
				# 桶属于缺失窗口：这是该窗口唯一的 reset 证据。只有 reset 比已知窗口
				# 还长时才采信；否则它多半是「当前生效窗口」的重置点（上游就这么报），
				# 按该缺失窗口保守回退，宁晚放不早放。
				known_ceiling = (
					ts + WINDOW_FALLBACK_COOLDOWN[numeric_windows[0]] if len(numeric_windows) == 1 else None
				)
				if (
					reset_ts is not None
					and reset_ts > ts
					and not _bucket_reset_collides_with_known(item, windows, numeric_windows)
					and (known_ceiling is None or reset_ts > known_ceiling)
				):
					_add_hint(window, reset_ts)
				else:
					# 桶已耗尽但 reset 不可信：按该窗口保守回退
					missing_exhausted.add(window)
	candidates: List[float] = []
	for key in USAGE_WINDOW_KEYS:
		metric = windows.get(key)
		hint = window_reset_hints.get(key)
		if _window_is_exhausted(metric):
			reset_ts = _parse_reset_timestamp(metric.get("reset_at"))
			if reset_ts is not None and reset_ts > ts:
				candidates.append(reset_ts)
				continue
			if hint is not None:
				candidates.append(hint)
				continue
			# 窗口已耗尽却没有任何 reset 证据：按窗口保守回退，不能退回 900s 默认值
			candidates.append(ts + WINDOW_FALLBACK_COOLDOWN[key])
			continue
		if key in missing_windows:
			if hint is not None:
				# 缺失窗口没有数值，只能靠桶证据；按耗尽处理（保守）
				candidates.append(hint)
			elif key in missing_exhausted:
				# 有耗尽证据但 reset 不可信：按窗口保守回退
				candidates.append(ts + WINDOW_FALLBACK_COOLDOWN[key])
	# 只有每个缺失窗口都已有证据时，归不到窗口的脏桶才不再掺和
	if not all(key in window_reset_hints or key in missing_exhausted for key in missing_windows):
		candidates.extend(legacy_candidates)
	if candidates:
		# When multiple account-wide windows are exhausted, the account cannot
		# resume until the last exhausted window resets. Do not cap weekly
		# cooldowns at 24 hours or use the earliest reset.
		target = max(candidates) + 2.0
		return max(ts + 60.0, min(target, ts + MAX_COOLDOWN_SANITY))
	if default_cooldown is None:
		return 0.0
	return ts + max(60.0, float(default_cooldown))

async def _safe_close(client: Any) -> None:
	try:
		await client.close()
	except Exception:
		pass


def _schedule_close(client: Any) -> None:
	"""在事件循环里异步关掉客户端，别让失败路径变成串行阻塞。"""
	try:
		loop = asyncio.get_running_loop()
	except RuntimeError:
		return
	loop.create_task(_safe_close(client))


def drop_sdk_cookie_cache(psid: str, extra_dirs: Sequence[str] = ()) -> int:
	"""清理 SDK 写下的旧缓存文件，避免覆盖调用方传入的最新 Cookie。"""
	if not psid:
		return 0
	candidates: List[Path] = []
	env_dir = (os.environ.get("GEMINI_COOKIE_PATH") or "").strip()
	if env_dir:
		candidates.append(Path(env_dir))
	candidates.append(Path(__file__).parent / "secrets")
	candidates.append(Path(tempfile.gettempdir()) / "gemini_webapi")
	for raw_dir in extra_dirs:
		if raw_dir:
			candidates.append(Path(raw_dir))

	seen: Set[Path] = set()
	removed = 0
	for base in candidates:
		try:
			resolved = base.resolve()
		except Exception:
			resolved = base
		if resolved in seen or not base.is_dir():
			continue
		seen.add(resolved)
		for exact in (
			base / f".cached_cookies_{psid}.json",
			base / f".cached_1psidts_{psid}.txt",
		):
			if exact.is_file():
				try:
					exact.unlink()
					removed += 1
				except OSError:
					pass
		for path in base.glob(".cached_cookies_*.json"):
			try:
				data = json.loads(path.read_text(encoding="utf-8"))
			except Exception:
				continue
			items = data if isinstance(data, list) else (data.get("cookies") if isinstance(data, dict) else None) or []
			if any(isinstance(item, dict) and item.get("name") == "__Secure-1PSID" and item.get("value") == psid for item in items):
				try:
					path.unlink()
					removed += 1
				except OSError:
					pass
	return removed


def _update_client_psidts(client: Any, psidts: str) -> None:
	if not client or not psidts:
		return
	jars = (
		getattr(client, "cookies", None),
		getattr(getattr(client, "client", None), "cookies", None),
		getattr(getattr(client, "_live_client", None), "cookies", None),
	)
	for jar in jars:
		if jar is None:
			continue
		if isinstance(jar, dict):
			jar["__Secure-1PSIDTS"] = psidts
		elif hasattr(jar, "set"):
			try:
				jar.set("__Secure-1PSIDTS", psidts, domain=".google.com", secure=True)
			except TypeError:
				try:
					jar.set("__Secure-1PSIDTS", psidts)
				except Exception:
					pass


class SlotState(str, Enum):
	"""账号槽位的显式生命周期状态（单一权威来源，供调度、面板与外部调用方共享）。"""

	DISABLED = "disabled"
	AUTH_FAILED = "auth_failed"
	QUOTA_EXHAUSTED = "quota_exhausted"
	COOLING = "cooling"
	INITIALIZING = "initializing"
	READY = "ready"
	COLD = "cold"


class InitGate:
	"""初始化排队闸：统一限制同时向谷歌发起 init 的并发数，避免冷启动或刷新雪崩。"""

	def __init__(self, concurrency: int = 2):
		self.concurrency = max(0, int(concurrency))
		self.semaphore: Optional[asyncio.Semaphore] = (
			asyncio.Semaphore(self.concurrency) if self.concurrency > 0 else None
		)

	@asynccontextmanager
	async def acquire(self):
		if self.semaphore is None:
			yield
			return
		async with self.semaphore:
			yield


class QuotaTracker:
	"""反应式额度更新器：统一响应初始化、成功节流、429 冷却校正与全池刷新。"""

	def __init__(
		self,
		*,
		sync_interval: float = 300.0,
		default_cooldown: float = 900.0,
		reserve_5h_pct: float = DEFAULT_RESERVE_5H_PCT,
		on_tier_learned: Optional[Callable[["ClientSlot", Any], None]] = None,
	):
		self.sync_interval = max(10.0, float(sync_interval))
		self.default_cooldown = max(60.0, float(default_cooldown))
		self.reserve_5h_pct = normalize_reserve_5h_pct(reserve_5h_pct)
		self._on_tier_learned = on_tier_learned
		self._on_cooldown_updated = None

	def effective_sync_interval(self, slot: "ClientSlot") -> float:
		"""临近 5h 保护线（<=15% 或 3 倍阈值）时适度加密刷新，缩短盲区。"""
		if self.reserve_5h_pct > 0:
			rem_pct, _ = _extract_5h_window_status(slot.quota_cache)
			if rem_pct is not None and rem_pct <= max(self.reserve_5h_pct * 3.0, 15.0):
				return min(self.sync_interval, 60.0)
		return self.sync_interval

	def enforce_5h_reserve(self, slot: "ClientSlot", *, now: Optional[float] = None) -> bool:
		"""检查 5h 剩余额度是否触及保护阈值；命中则提前把槽位冷却到窗口重置。"""
		if self.reserve_5h_pct <= 0:
			return False
		rem_pct, reset_ts = _extract_5h_window_status(slot.quota_cache)
		if rem_pct is None or rem_pct > self.reserve_5h_pct:
			return False
		ts = time.time() if now is None else float(now)
		if reset_ts is not None and reset_ts > ts:
			until = min(ts + 86400.0, max(ts + 60.0, reset_ts + 2.0))
		else:
			until = ts + self.default_cooldown
		if until > slot.quota_cooldown_until.get("all", 0.0):
			slot.quota_cooldown_until["all"] = until
			slot.quota_cooldown_set_at["all"] = ts
			slot._quota_reserve_protected_until = until
			slot.auth_failed = False
			if self._on_cooldown_updated is not None:
				self._on_cooldown_updated(slot, "all", until)
			logger.info(
				"账号 %s 5h 剩余 %.1f%% <= 保护阈值 %.1f%%，提前停用并切换（%.0fs 后恢复）",
				_slot_log_name(slot),
				rem_pct,
				self.reserve_5h_pct,
				max(0.0, until - ts),
			)
		elif rem_pct > 0.0:
			existing_all = slot.quota_cooldown_until.get("all", 0.0)
			if existing_all > ts and slot._quota_reserve_protected_until < existing_all:
				slot._quota_reserve_protected_until = existing_all
		return True

	def set_reserve_5h_pct(self, value: Any, slots: Optional[List["ClientSlot"]] = None, *, now: Optional[float] = None) -> float:
		"""热更新 5h 保护阈值，并重算当前槽位的保护冷却状态。"""
		self.reserve_5h_pct = normalize_reserve_5h_pct(value)
		if not slots:
			return self.reserve_5h_pct
		ts = time.time() if now is None else float(now)
		for slot in slots:
			protected_until = slot._quota_reserve_protected_until
			if not self.enforce_5h_reserve(slot, now=ts) and protected_until > 0.0:
				cur_all = slot.quota_cooldown_until.get("all", 0.0)
				if cur_all > 0.0 and cur_all <= protected_until:
					slot.quota_cooldown_until.pop("all", None)
					slot.quota_cooldown_set_at.pop("all", None)
				slot._quota_reserve_protected_until = 0.0
		return self.reserve_5h_pct

	def on_initialized(self, slot: "ClientSlot", client: Any) -> None:
		slot.last_quota_sync_at = time.time()
		view = quota_view(client)
		if view:
			slot.quota_cache = view
			self.enforce_5h_reserve(slot)
		self.schedule_reset_refresh(slot)

	def on_success(self, slot: "ClientSlot") -> None:
		view = quota_view(slot.client)
		if view:
			slot.quota_cache = view
			self.enforce_5h_reserve(slot)
		self.schedule_reset_refresh(slot)
		interval = self.effective_sync_interval(slot)
		if slot.client is not None and (time.time() - slot.last_quota_sync_at) >= interval:
			self.schedule_refresh(slot, update_cooldown=False)

	def on_quota_exhausted(self, slot: "ClientSlot", bucket: str, now: Optional[float] = None) -> float:
		ts = time.time() if now is None else float(now)
		until = extract_quota_reset_until(
			slot.client,
			bucket,
			now=ts,
			default_cooldown=self.default_cooldown,
		)
		slot.quota_cooldown_until[bucket] = until
		slot.quota_cooldown_set_at[bucket] = ts
		slot.auth_failed = False
		if self._on_cooldown_updated is not None:
			self._on_cooldown_updated(slot, bucket, until)
		cache_rem, _ = _extract_5h_window_status(slot.quota_cache)
		sync_age = (ts - slot.last_quota_sync_at) if slot.last_quota_sync_at > 0 else -1.0
		logger.info(
			"账号 %s 触发 429 冷却（bucket=%s，缓存 5h 剩 %s，距上次刷新 %.0fs，%.0fs 后恢复）",
			_slot_log_name(slot),
			bucket,
			f"{cache_rem:.1f}%" if cache_rem is not None else "未知",
			sync_age,
			max(0.0, until - ts),
		)
		self.schedule_refresh(slot, bucket=bucket, update_cooldown=True)
		return until

	def schedule_refresh(
		self,
		slot: "ClientSlot",
		*,
		bucket: Optional[str] = None,
		update_cooldown: bool = False,
	) -> None:
		client = slot.client
		if client is None:
			return
		if not (hasattr(client, "_fetch_usage_info") or hasattr(client, "_fetch_quota")):
			return
		if update_cooldown:
			slot._pending_quota_cooldown_buckets.add(bucket or "all")
		existing = slot._quota_refresh_task
		if existing is not None and not existing.done():
			return
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return
		slot._quota_refresh_task = loop.create_task(self.refresh_slot(slot, client))

	def cancel_reset_refresh(self, slot: "ClientSlot") -> None:
		handle = slot._quota_reset_handle
		slot._quota_reset_handle = None
		slot._quota_reset_at = 0.0
		slot._quota_reset_client = None
		if handle is not None:
			handle.cancel()

	def cancel_refresh(self, slot: "ClientSlot") -> None:
		task = slot._quota_refresh_task
		slot._quota_refresh_task = None
		try:
			current_task = asyncio.current_task()
		except RuntimeError:
			current_task = None
		if task is not None and not task.done() and task is not current_task:
			task.cancel()

	def schedule_reset_refresh(self, slot: "ClientSlot", *, now: Optional[float] = None) -> None:
		"""按 5h / weekly 最近的 reset_at 安排一次额度刷新。"""
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return
		ts = time.time() if now is None else float(now)
		client = slot.client
		if client is None or not slot.is_probe_eligible():
			self.cancel_reset_refresh(slot)
			return
		reset_at = _next_quota_reset_at(slot.quota_cache, now=ts)
		if reset_at is None:
			self.cancel_reset_refresh(slot)
			return
		existing = slot._quota_reset_handle
		if existing is not None and not existing.cancelled():
			if slot._quota_reset_client is client and slot._quota_reset_at == reset_at:
				return
			existing.cancel()

		slot._quota_reset_at = reset_at
		slot._quota_reset_client = client
		slot._quota_reset_handle = loop.call_later(
			max(0.0, reset_at + QUOTA_RESET_REFRESH_GRACE_SECONDS - time.time()),
			self._on_quota_reset_due,
			slot,
			client,
			reset_at,
		)

	def _on_quota_reset_due(self, slot: "ClientSlot", client: Any, reset_at: float) -> None:
		if slot.client is not client or slot._quota_reset_client is not client or slot._quota_reset_at != reset_at:
			return
		if not slot.is_probe_eligible():
			self.cancel_reset_refresh(slot)
			return
		# 清掉已触发的句柄；失败时仍可把另一个尚未到期的窗口挂上，
		# 不会因旧 reset_at 过期而立刻循环请求。
		slot._quota_reset_handle = None
		slot._quota_reset_at = 0.0
		slot._quota_reset_client = None
		logger.info("账号 %s 的 5h/weekly 重置点已到，刷新额度", _slot_log_name(slot))
		self.schedule_refresh(slot, update_cooldown=False)
		if slot._quota_refresh_task is None:
			logger.warning("账号 %s 重置点额度刷新未启动", _slot_log_name(slot))
		else:
			slot._quota_refresh_task.add_done_callback(lambda _: self.schedule_reset_refresh(slot))

	async def refresh_slot(self, slot: "ClientSlot", client: Optional[Any] = None) -> Optional[Dict[str, Any]]:
		target_client = client if client is not None else slot.client
		if target_client is None or slot.client is not target_client or not slot.is_probe_eligible():
			return None
		refresh_lock = slot._quota_refresh_lock
		try:
			async with refresh_lock:
				fetch_usage = getattr(target_client, "_fetch_usage_info", None)
				fetch_succeeded = False
				if fetch_usage is not None:
					try:
						await asyncio.wait_for(fetch_usage(), timeout=10.0)
						fetch_succeeded = True
					except Exception:
						pass
				view = quota_view(target_client)
				if not fetch_succeeded or not view or (not view.get("windows") and not view.get("buckets")):
					fetch_quota = getattr(target_client, "_fetch_quota", None)
					if fetch_quota is not None:
						try:
							await asyncio.wait_for(fetch_quota(), timeout=10.0)
							fetch_succeeded = True
						except Exception:
							pass
						view = quota_view(target_client)
				if not fetch_succeeded:
					slot.last_quota_sync_at = time.time()
					return None
				if slot.client is not target_client or not slot.is_probe_eligible():
					return None
				now = time.time()
				slot.last_quota_sync_at = now
				if view:
					prev_rem, _ = _extract_5h_window_status(slot.quota_cache)
					new_rem, _ = _extract_5h_window_status(view)
					slot.quota_cache = view
					if new_rem is not None and (
						prev_rem is None
						or abs(new_rem - prev_rem) >= 0.5
						or new_rem <= max(self.reserve_5h_pct * 3.0, 15.0)
					):
						logger.info(
							"账号 %s 额度刷新：5h 剩 %.1f%%（此前 %s，保护阈值 %.1f%%）",
							_slot_log_name(slot),
							new_rem,
							f"{prev_rem:.1f}%" if prev_rem is not None else "未知",
							self.reserve_5h_pct,
						)
					self.enforce_5h_reserve(slot, now=now)
					if self._on_tier_learned is not None:
						self._on_tier_learned(slot, target_client)
					self.schedule_reset_refresh(slot, now=now)
				while slot._pending_quota_cooldown_buckets:
					bucket = slot._pending_quota_cooldown_buckets.pop()
					if slot.quota_cooldown_until.get(bucket, 0.0) <= now:
						continue
					reset_until = extract_quota_reset_until(
						target_client,
						bucket,
						now=now,
						default_cooldown=None,
					)
					if reset_until > now:
						slot.quota_cooldown_until[bucket] = reset_until
						slot.quota_cooldown_set_at[bucket] = now
						if self._on_cooldown_updated is not None:
							self._on_cooldown_updated(slot, bucket, reset_until)
						logger.info(
							"账号 %s 刷新额度后校正冷却（bucket=%s）：%.0fs 后重试（%s）",
							_slot_log_name(slot),
							bucket,
							max(0.0, reset_until - now),
							datetime.fromtimestamp(reset_until).strftime("%H:%M:%S"),
						)
				return view
		except asyncio.CancelledError:
			return None
		except Exception as e:
			logger.debug("刷新账号 %s 额度失败：%s", _slot_log_name(slot), e)
			return None
		finally:
			if slot._quota_refresh_task is asyncio.current_task():
				slot._quota_refresh_task = None

	def cancel_all(self, slots: List["ClientSlot"]) -> None:
		for slot in slots:
			self.cancel_reset_refresh(slot)
			self.cancel_refresh(slot)


class ClientSlot:
	"""一个账号的运行时状态（Actor）：客户端 + 在途数 + 显式生命周期状态。"""

	def __init__(self, entry: CookieEntry, index: int):
		self.entry = entry
		self.index = index
		self.extras: Dict[str, str] = {}
		self.client: Optional[GeminiClient] = None
		self.init_lock = asyncio.Lock()
		self.inflight = 0
		self.successes = 0
		self.failures = 0
		self.account_failures = 0
		self.auth_failed = False
		self.cooldown_until = 0.0
		self.quota_cooldown_until: Dict[str, float] = {}
		self.quota_cooldown_set_at: Dict[str, float] = {}
		self._quota_reserve_protected_until: float = 0.0
		self.last_used = 0.0
		self.last_activity_at = 0.0
		self.last_error = ""
		self.keeper_version = 0
		self.keeper_status = "active"
		self.keeper_excluded = False
		self.tier = "unknown"  # free | paid | unknown，由 Cookie Keeper 或探测得知
		self.tier_label = ""
		self.email = ""
		self.quota_cache: Optional[Dict[str, Any]] = None
		self.last_quota_sync_at: float = 0.0
		self._quota_refresh_task: Optional[asyncio.Task] = None
		self._quota_refresh_lock = asyncio.Lock()
		self._quota_reset_handle: Optional[asyncio.TimerHandle] = None
		self._quota_reset_at: float = 0.0
		self._quota_reset_client: Optional[Any] = None
		self._pending_quota_cooldown_buckets: Set[str] = set()

	def mark_healthy(self, quota_bucket: Optional[str] = None, *, lease_acquired_at: Optional[float] = None) -> None:
		"""把槽位恢复成健康态：失败计数与错误详情必须一起清。

		以前只清 ``last_error`` 不清 ``failures`` 的地方（keeper 同步、凭据更新），
		会让面板出现「失败 N 次但没有任何错误信息」的幽灵异常——前端按
		``failures > 0`` 判红，看起来就像账号莫名其妙坏了。
		"""
		self.failures = 0
		self.account_failures = 0
		self.auth_failed = False
		self.cooldown_until = 0.0
		self.last_error = ""
		if lease_acquired_at is None:
			if quota_bucket:
				self.quota_cooldown_until.pop(quota_bucket, None)
				self.quota_cooldown_set_at.pop(quota_bucket, None)
				self.quota_cooldown_until.pop("all", None)
				self.quota_cooldown_set_at.pop("all", None)
				self._quota_reserve_protected_until = 0.0
			else:
				self.quota_cooldown_until.clear()
				self.quota_cooldown_set_at.clear()
				self._quota_reserve_protected_until = 0.0
			return
		# 在途旧请求晚于冷却设定才结束时，禁止误清刚写入的 5h 保护或 429 冷却
		targets = [quota_bucket, "all"] if quota_bucket else list(self.quota_cooldown_until.keys())
		for b in targets:
			if b and lease_acquired_at >= self.quota_cooldown_set_at.get(b, 0.0):
				self.quota_cooldown_until.pop(b, None)
				self.quota_cooldown_set_at.pop(b, None)
				if b == "all":
					self._quota_reserve_protected_until = 0.0

	def quota_cooldown_for(self, quota_bucket: Optional[str] = None, now: Optional[float] = None) -> float:
		ts = time.time() if now is None else float(now)
		until = self.quota_cooldown_until.get("all", 0.0)
		if quota_bucket and quota_bucket != "all":
			until = max(until, self.quota_cooldown_until.get(quota_bucket, 0.0))
		elif not quota_bucket and self.quota_cooldown_until:
			until = max(self.quota_cooldown_until.values())
		return until if until > ts else 0.0

	def state(self, now: Optional[float] = None, quota_bucket: Optional[str] = None) -> tuple[SlotState, str, float]:
		"""返回槽位当前显式状态 `(state, reason, next_retry_at)`，作为调度/面板/外部查询的唯一权威来源。"""
		ts = time.time() if now is None else float(now)
		if self.keeper_excluded:
			return SlotState.DISABLED, "keeper_excluded", 0.0
		quota_until = self.quota_cooldown_for(quota_bucket, ts)
		if quota_until > 0.0:
			reason = "quota_reserve" if self._quota_reserve_protected_until >= quota_until else "quota_exhausted"
			return SlotState.QUOTA_EXHAUSTED, reason, quota_until
		if self.is_unusable():
			# restricted 是 Keeper 判定的「Google 侧限制/停用」，和失效一样停止出号
			return SlotState.AUTH_FAILED, self.keeper_status or "auth_failed", (self.cooldown_until if self.cooldown_until > ts else 0.0)
		if self.cooldown_until > ts:
			return SlotState.COOLING, "cooling", self.cooldown_until
		if self.init_lock.locked():
			return SlotState.INITIALIZING, "initializing", 0.0
		if self.client is not None:
			return SlotState.READY, "ready", 0.0
		return SlotState.COLD, "cold", 0.0

	def is_restricted(self) -> bool:
		return self.keeper_status == "restricted"

	def is_unusable(self) -> bool:
		return self.auth_failed or self.keeper_status in KEEPER_UNUSABLE_STATUSES

	def is_probe_eligible(self) -> bool:
		"""是否允许参与主动拉额度、保活等后台探测。"""
		return not self.keeper_excluded and not self.is_unusable()

	def mark_restricted(self, reason: str, *, cooldown_until: float = 0.0, version: Optional[int] = None) -> None:
		self.keeper_status = "restricted"
		self.auth_failed = True
		if cooldown_until > self.cooldown_until:
			self.cooldown_until = cooldown_until
		if version is not None and version > self.keeper_version:
			self.keeper_version = version
		if reason:
			self.last_error = reason

	def apply_keeper_account(self, acc: Any, now: Optional[float] = None) -> tuple[bool, bool, bool]:
		"""应用 Keeper 账号快照（带单调版本防旧快照回滚）。

		返回 ``(changed, cred_changed, became_unusable)``。
		"""
		now_ts = time.time() if now is None else float(now)
		incoming_version = int(getattr(acc, "version", 0) or 0)
		# 旧快照不得覆盖新状态（特别是刚转入 restricted 运维态后，异步回落的旧 active 响应）
		if incoming_version < self.keeper_version:
			return False, False, False
		if self.is_restricted() and acc.status != "restricted" and incoming_version <= self.keeper_version:
			return False, False, False

		changed = False
		new_label = acc.label or self.entry.label
		cred_changed = (
			acc.psidts != self.entry.psidts
			or dict(acc.extras or {}) != self.extras
			or new_label != self.entry.label
		)
		if cred_changed:
			old_psidts = self.entry.psidts
			self.entry = CookieEntry(acc.psid, acc.psidts, new_label)
			self.extras = dict(acc.extras or {})
			if acc.psidts != old_psidts and self.client is not None and not _is_unauthenticated(self.client):
				_update_client_psidts(self.client, acc.psidts)
			changed = True

		self.keeper_version = incoming_version
		self.keeper_status = acc.status
		if acc.tier and acc.tier != self.tier:
			self.tier = acc.tier
		if acc.tier_label and acc.tier_label != self.tier_label:
			self.tier_label = acc.tier_label
		if acc.email and acc.email != self.email:
			self.email = acc.email

		became_unusable = False
		if acc.status in KEEPER_UNUSABLE_STATUSES:
			self.auth_failed = True
			self.last_error = acc.last_error or (
				"Cookie Keeper 报告账号受限/停用" if acc.status == "restricted" else "Cookie Keeper 报告登录已失效"
			)
			became_unusable = True
		elif acc.status == "active" and (self.auth_failed or cred_changed):
			self.mark_healthy()

		for bucket, until in (getattr(acc, "bucket_cooldowns", None) or {}).items():
			if until > now_ts and until > self.quota_cooldown_until.get(bucket, 0.0):
				self.quota_cooldown_until[bucket] = until
				self.quota_cooldown_set_at[bucket] = now_ts
				logger.info(
					"账号 %s 从 Keeper 同步冷却（bucket=%s，%.0fs 后恢复）",
					_slot_log_name(self),
					bucket,
					max(0.0, until - now_ts),
				)
				changed = True
		return changed, cred_changed, became_unusable

	def available(self, now: Optional[float] = None, quota_bucket: Optional[str] = None) -> bool:
		ts = time.time() if now is None else float(now)
		current, _, next_retry = self.state(now=ts, quota_bucket=quota_bucket)
		if current in (SlotState.DISABLED, SlotState.QUOTA_EXHAUSTED, SlotState.COOLING):
			return False
		if current == SlotState.AUTH_FAILED and next_retry > ts:
			return False
		return True

	def can_serve(self, requires_paid: bool = False, requires_free: bool = False) -> bool:
		"""该账号能否承接这次请求。免费号不支持 Neon/Carbon（4 Hydrogen Task 免费号可用）；
		开启仅限免费号时，付费号也会被跳过以节省付费额度。
		"""
		# 档位未知时先放行：真正的拦截在 init 之后按探测到的档位补一次，
		# 免得升级前只有付费号、却因为没标档位把 Task 全拒了。
		if requires_paid and self.tier == "free":
			return False
		if requires_free and self.tier == "paid":
			return False
		return True


class CookieLease:
	"""一次账号占用。用完 ``release()``；也可以当上下文管理器自动上报成功/失败。"""

	def __init__(self, pool: "CookiePool", slot: ClientSlot, client: GeminiClient, quota_bucket: Optional[str] = None):
		self._pool = pool
		self.slot = slot
		self.client = client
		self.quota_bucket = quota_bucket
		self.acquired_at = time.time()
		self._released = False

	@property
	def psid(self) -> str:
		return self.slot.entry.psid

	@property
	def label(self) -> str:
		return self.slot.entry.name

	def succeed(self) -> None:
		if self.slot.client is self.client:
			self._pool.report_success(self.slot, quota_bucket=self.quota_bucket, acquired_at=self.acquired_at)

	def fail(self, error: BaseException) -> None:
		if self.slot.client is self.client:
			self._pool.report_failure(self.slot, error, quota_bucket=self.quota_bucket)

	def drop_client(self) -> None:
		"""丢弃当前槽位里可能卡死/断连的客户端，不记入账号失败计数。"""
		self._pool.drop_client(self.slot, self.client)

	def release(self) -> None:
		"""归还账号（幂等）。"""
		if self._released:
			return
		self._released = True
		self.slot.inflight = max(0, self.slot.inflight - 1)

	async def __aenter__(self) -> "CookieLease":
		return self

	async def __aexit__(self, exc_type, exc, tb) -> bool:
		if exc is not None:
			self.fail(exc)
		else:
			self.succeed()
		self.release()
		return False


class CookiePool:
	"""多账号轮询池。

	分配策略：冷却中的账号跳过；其余按（在途请求数, 上次使用时间）排序取最小，
	所以空闲账号天然被轮着用，慢账号也不会被压满。
	"""

	supports_quota_bucket = True

	def __init__(
		self,
		entries: Sequence[CookieEntry],
		*,
		client_factory: Optional[Callable[..., GeminiClient]] = None,
		install_shim: Optional[Callable[[GeminiClient], Any]] = None,
		validator: Optional[Callable[[GeminiClient, str], Any]] = None,
		psidts_cache: Optional[Callable[[str], str]] = None,
		extra_cookies: Optional[Dict[str, str]] = None,
		keeper_client: Optional[Any] = None,
		activity_interval: float = 90.0,
		proxy: Optional[str] = None,
		max_concurrency: int = 0,
		cooldown_base: float = 15.0,
		cooldown_max: float = 300.0,
		init_timeout: float = 45.0,
		init_concurrency: int = 2,
		stall_timeout: float = 60.0,
		cooldown_wait: float = 20.0,
		degrade_after: int = 3,
		quota_cooldown_default: float = 900.0,
		reserve_5h_pct: float = DEFAULT_RESERVE_5H_PCT,
		scheduling_strategy: str = SCHEDULING_EXPIRY_FIRST,
		recent_sessions_provider: Optional[Callable[[], Dict[str, int]]] = None,
	):
		try:
			import pa_task_client
			pa_task_client.install_gemini_init_bootstrap_hook()
		except Exception:
			pass
		self.slots: List[ClientSlot] = [ClientSlot(entry, index) for index, entry in enumerate(entries)]
		self.client_factory = client_factory
		self.install_shim = install_shim
		self.validator = validator
		self.psidts_cache = psidts_cache
		self.extra_cookies = {k: v for k, v in (extra_cookies or {}).items() if k and v}
		self.keeper_client = keeper_client
		self.activity_interval = max(15.0, float(activity_interval))
		# 出口代理：直连打多了 Google 会按 IP 拦（temporarily flagged），SOCKS5 用 socks5h://
		self.proxy = (proxy or "").strip() or None
		if self.proxy:
			# 代理在内网时，库里的 CurlFollow.SAFE 会把代理本身判成 SSRF，见 proxy_compat
			from proxy_compat import relax_safe_redirects

			patched = relax_safe_redirects()
			logger.info("出口代理 %s 已启用，放宽 %s 个模块的 SAFE 重定向检查", self.proxy, patched)
		self.max_concurrency = max(0, int(max_concurrency))
		self.cooldown_base = max(1.0, float(cooldown_base))
		self.cooldown_max = max(self.cooldown_base, float(cooldown_max))
		self.init_timeout = float(init_timeout)
		self.init_gate = InitGate(init_concurrency)
		self.init_concurrency = self.init_gate.concurrency
		self._init_semaphore = self.init_gate.semaphore
		# 上游多久不吐字就判卡死。gemini_webapi 默认 timeout=450、watchdog_timeout=120，
		# recovery 轮询上限取两者较小值——等于说一次卡顿能占住请求 120s 才报错，
		# 这期间账号被冷却、同账号的其它请求全被 503 挡回去。客户端并发起来根本
		# 不会为此降速，所以只能由服务端把等待预算压小、让失败快点返回。
		self.stall_timeout = float(stall_timeout)
		# 全部账号都在冷却时，最多等最近的那个到期再借，而不是立刻 503。
		# 单账号部署下冷却 15s 内所有请求都会失败，客户端看到的就是「服务挂了」。
		self.cooldown_wait = max(0.0, float(cooldown_wait))
		# 连续失败这么多轮的账号降级为「兜底号」：只有别的号都不可用才轮到它
		self.degrade_after = max(1, int(degrade_after))
		self.quota_cooldown_default = max(60.0, float(quota_cooldown_default))
		self.quota_tracker = QuotaTracker(
			sync_interval=300.0,
			default_cooldown=self.quota_cooldown_default,
			reserve_5h_pct=reserve_5h_pct,
			on_tier_learned=self._learn_tier,
		)
		self.quota_tracker._on_cooldown_updated = self._push_bucket_cooldown
		self.scheduling_strategy = normalize_scheduling_strategy(scheduling_strategy)
		self.recent_sessions_provider = recent_sessions_provider

	def set_reserve_5h_pct(self, value: Any) -> float:
		return self.quota_tracker.set_reserve_5h_pct(value, self.slots)

	def __len__(self) -> int:
		return len(self.slots)

	@property
	def retry_budget(self) -> int:
		"""单次请求最多能试几个账号（每个账号最多试一次）。"""
		return max(1, len(self.slots))

	@property
	def labels(self) -> List[str]:
		return [slot.entry.name for slot in self.slots]

	@staticmethod
	def _refresh_alive(client: Any) -> bool:
		"""SDK 的定时轮换任务还在跑吗（一旦轮换失败它会把自己置空并永久停摆）。"""
		task = getattr(client, "refresh_task", None)
		return task is not None and not task.done()

	def _cache_rotated(self, slot: ClientSlot) -> bool:
		"""缓存里的 1PSIDTS 是否已经不是配置里那条（即真的换到过新值）。"""
		if self.psidts_cache is None:
			return False
		try:
			cached = (self.psidts_cache(slot.entry.psid) or "").strip()
		except Exception:
			return False
		return bool(cached) and cached != slot.entry.psidts

	async def sync_from_keeper(self) -> int:
		"""从独立 Cookie Keeper 同步最新账号凭据与状态。"""
		if self.keeper_client is None:
			return 0
		accounts = await self.keeper_client.fetch_accounts()
		reachable = bool(getattr(self.keeper_client, "reachable", False))
		if not accounts and not reachable:
			return 0

		slot_by_psid = {slot.entry.psid: slot for slot in self.slots}
		updated = 0
		returned_psids = {acc.psid for acc in accounts}
		if reachable:
			for slot in self.slots:
				if slot.entry.psid not in returned_psids and not slot.keeper_excluded:
					slot.keeper_excluded = True
					slot.last_error = "账号在 Cookie Keeper 中已设为 standby 或已移除"
					stale = slot.client
					if stale is not None:
						self.quota_tracker.cancel_reset_refresh(slot)
						self.quota_tracker.cancel_refresh(slot)
						slot.client = None
						_schedule_close(stale)
					updated += 1
		for acc in accounts:
			slot = slot_by_psid.get(acc.psid)
			if slot is None:
				slot = ClientSlot(CookieEntry(acc.psid, acc.psidts, acc.label), len(self.slots))
				self.slots.append(slot)
				slot_by_psid[acc.psid] = slot
				updated += 1
			if slot.keeper_excluded:
				slot.keeper_excluded = False
				if slot.last_error == "账号在 Cookie Keeper 中已设为 standby 或已移除":
					slot.last_error = ""
				updated += 1

			changed, _, became_unusable = slot.apply_keeper_account(acc)
			if changed:
				updated += 1
			if became_unusable:
				self.quota_tracker.cancel_reset_refresh(slot)
				self.quota_tracker.cancel_refresh(slot)
				stale = slot.client
				if stale is not None:
					slot.client = None
					_schedule_close(stale)
		return updated

	async def upsert_cookie(
		self,
		psid: str,
		psidts: str,
		*,
		extras: Optional[Dict[str, str]] = None,
		label: str = "",
		initialize: bool = True,
	) -> ClientSlot:
		"""增量新增或更新单个账号槽位，不影响池中其它已初始化的账号。"""
		clean_psid = str(psid or "").strip()
		clean_psidts = str(psidts or "").strip()
		clean_label = str(label or "").strip()
		clean_extras = dict(extras or {})

		slot = next((item for item in self.slots if item.entry.psid == clean_psid), None)
		stale_client = None
		if slot is None:
			new_label = clean_label or f"acc_{len(self.slots) + 1}"
			slot = ClientSlot(CookieEntry(clean_psid, clean_psidts, new_label), len(self.slots))
			slot.extras = clean_extras
			self.slots.append(slot)
		else:
			async with slot.init_lock:
				new_label = clean_label or slot.entry.label or f"acc_{slot.index + 1}"
				slot.entry = CookieEntry(clean_psid, clean_psidts, new_label)
				slot.extras = clean_extras
				slot.keeper_excluded = False
				slot.mark_healthy()
				slot.quota_cache = None
				if slot.client is not None:
					stale_client, slot.client = slot.client, None

		if stale_client is not None:
			await _safe_close(stale_client)

		if self.keeper_client is not None:
			await self.sync_from_keeper()

		if initialize:
			await self._ensure_client(slot)
		return slot

	async def keepalive_once(self) -> List[str]:
		"""周期巡检账号池。

		- 独立 Cookie Keeper 模式下：同步 Keeper 最新 1PSIDTS、清理坏会话，并对空闲活跃
		客户端补发 ``_sync_activity()`` 活跃心跳（SDK 的内置心跳随 ``auto_refresh=False``
		一起被关掉了，所以由网关自己接管）。
		- 本地直连模式下：巡检 SDK 轮换任务，停摆则重建客户端。
		"""
		if self.keeper_client is not None:
			await self.sync_from_keeper()
			rebuilt: List[str] = []
			now = time.time()
			for slot in self.slots:
				if not slot.is_probe_eligible():
					continue
				client = slot.client
				if client is not None:
					if _is_unauthenticated(client):
						self.quota_tracker.cancel_reset_refresh(slot)
						self.quota_tracker.cancel_refresh(slot)
						slot.client = None
						await _safe_close(client)
					else:
						last_touch = max(slot.last_used, slot.last_activity_at)
						if (now - last_touch) >= self.activity_interval and hasattr(client, "_sync_activity"):
							try:
								await asyncio.wait_for(
									client._sync_activity(),
									timeout=min(self.init_timeout, 20.0),
									)
								slot.last_activity_at = time.time()
							except Exception as e:
								logger.warning("账号 %s 活跃心跳失败：%s", slot.entry.name, str(e) or type(e).__name__)
								if (
									_is_unauthenticated(client) or looks_like_auth_failure(str(e))
								or is_transient_network_failure(e)
								):
									self.quota_tracker.cancel_reset_refresh(slot)
									self.quota_tracker.cancel_refresh(slot)
									slot.client = None
									await _safe_close(client)
								else:
									continue
							else:
								continue
						else:
							continue
				if slot.init_lock.locked() or not slot.available():
					continue
				try:
					await self._ensure_client(slot)
					rebuilt.append(slot.entry.name)
				except Exception as e:
					logger.warning("账号 %s 保活重建失败：%s", _slot_log_name(slot), e)
					if slot.available():
						self.report_failure(
							slot,
							e,
							permanent=isinstance(e, CookiePoolUnauthenticated) or looks_like_auth_failure(str(e)),
						)
			if rebuilt:
				logger.info("账号池保活重建：%s", "，".join(rebuilt))
			return rebuilt

		rebuilt = []
		for slot in self.slots:
			client = slot.client
			if client is not None:
				if not _is_unauthenticated(client) and self._refresh_alive(client):
					logger.info(
						"账号 %s 保活巡检：轮换任务在跑，缓存 1PSIDTS %s",
						slot.entry.name,
					"已更新" if self._cache_rotated(slot) else "未更新",
				)
					continue
				self.quota_tracker.cancel_reset_refresh(slot)
				self.quota_tracker.cancel_refresh(slot)
				slot.client = None
				await _safe_close(client)
			if slot.init_lock.locked() or not slot.available():
				continue
			try:
				await self._ensure_client(slot)
				rebuilt.append(slot.entry.name)
			except Exception as e:
				logger.warning("账号 %s 保活重建失败：%s", _slot_log_name(slot), e)
				if slot.available():
					self.report_failure(
						slot,
						e,
						permanent=isinstance(e, CookiePoolUnauthenticated) or looks_like_auth_failure(str(e)),
					)
		if rebuilt:
			logger.info("账号池保活重建：%s", "，".join(rebuilt))
		return rebuilt

	def _busy(self, slot: ClientSlot) -> int:
		"""在途请求数 + 是否正在初始化：初始化可能要几十秒，别让并发请求排在它后面干等。"""
		return slot.inflight + (1 if slot.init_lock.locked() else 0)

	def _load_recent_sessions(self, recent_sessions: Optional[Dict[str, int]] = None) -> Dict[str, int]:
		if recent_sessions is not None:
			return recent_sessions
		if self.recent_sessions_provider is not None:
			try:
				return dict(self.recent_sessions_provider() or {})
			except Exception:
				return {}
		return {}

	@staticmethod
	def _recent_session_count(slot: ClientSlot, recent_sessions: Dict[str, int]) -> int:
		if not recent_sessions:
			return 0
		psid = slot.entry.psid
		if psid in recent_sessions:
			return max(0, int(recent_sessions[psid]))
		full_fp = hashlib.sha256(psid.encode("utf-8")).hexdigest()
		if full_fp[:12] in recent_sessions:
			return max(0, int(recent_sessions[full_fp[:12]]))
		if full_fp in recent_sessions:
			return max(0, int(recent_sessions[full_fp]))
		return 0

	def slot_priority_score(
		self,
		slot: ClientSlot,
		*,
		now: Optional[float] = None,
		recent_sessions: Optional[Dict[str, int]] = None,
		quota_bucket: Optional[str] = None,
	) -> float:
		"""按配额剩余与距重置时间计算槽位优先分；耗尽、触及 5h 保护线或不可用返回 0.0。"""
		now_ts = time.time() if now is None else float(now)
		state_enum, _, _ = slot.state(now=now_ts, quota_bucket=quota_bucket)
		if state_enum in (SlotState.DISABLED, SlotState.QUOTA_EXHAUSTED, SlotState.AUTH_FAILED, SlotState.COOLING):
			return 0.0
		recent_map = self._load_recent_sessions(recent_sessions)
		s30 = self._recent_session_count(slot, recent_map)
		busy = self._busy(slot)

		quota = slot.quota_cache or quota_view(slot.client)
		windows = (quota or {}).get("windows") or []
		if not windows:
			base = 1.5
		else:
			urgency = 0.0
			active_windows = 0
			reserve_pct = self.quota_tracker.reserve_5h_pct
			for w in windows:
				if not isinstance(w, dict):
					continue
				win_name = str(w.get("window") or "").strip().lower()
				raw_pct = w.get("usage_percentage")
				pct = float(raw_pct) if raw_pct is not None else 0.0
				raw_rem = w.get("remaining")
				if raw_rem is None:
					default_cap = 12096.0 if win_name == "weekly" else 600.0
					rem = max(0.0, (100.0 - pct) / 100.0 * default_cap)
				else:
					rem = max(0.0, float(raw_rem))
				if win_name in ("5h", "current_5h"):
					rem_pct = max(0.0, min(100.0, 100.0 - pct)) if raw_pct is not None else None
					if rem <= 0 or pct >= 100.0 or (reserve_pct > 0 and rem_pct is not None and rem_pct <= reserve_pct):
						return 0.0
				elif win_name == "weekly":
					if rem <= 0 or pct >= 100.0:
						return 0.0
				reset_ts = _parse_reset_ts(w.get("reset_at"))
				if reset_ts is None:
					continue
				t_h = (reset_ts - now_ts) / 3600.0
				if t_h <= 0:
					continue
				active_windows += 1
				urgency += rem / (max(t_h, 0.25) * 600.0)
			if active_windows > 0 and urgency <= 0:
				return 0.0
			base = (1.0 + math.log1p(urgency)) if urgency > 0 else 1.5

		return base / (1.0 + 1.5 * busy + 0.5 * s30)

	def _pick(
		self,
		exclude: Set[str],
		quota_bucket: Optional[str] = None,
		recent_sessions: Optional[Dict[str, int]] = None,
	) -> Optional[ClientSlot]:
		now = time.time()
		candidates = [
			slot for slot in self.slots
			if slot.entry.psid not in exclude and slot.available(now, quota_bucket=quota_bucket)
		]
		if not candidates:
			return None
		healthy = [slot for slot in candidates if slot.account_failures < self.degrade_after and not slot.auth_failed]
		if healthy:
			candidates = healthy
		if self.max_concurrency > 0:
			below_cap = [slot for slot in candidates if self._busy(slot) < self.max_concurrency]
			if below_cap:
				candidates = below_cap
		if self.scheduling_strategy == SCHEDULING_LRU:
			candidates.sort(key=lambda slot: (self._busy(slot), slot.last_used, slot.index))
		else:
			recent_map = self._load_recent_sessions(recent_sessions)
			candidates.sort(
				key=lambda slot: (
					-self.slot_priority_score(slot, now=now, recent_sessions=recent_map, quota_bucket=quota_bucket),
					slot.last_used,
					slot.index,
				)
			)
		return candidates[0]

	def _pick_for(
		self,
		exclude: Set[str],
		requires_paid: bool,
		requires_free: bool = False,
		quota_bucket: Optional[str] = None,
		recent_sessions: Optional[Dict[str, int]] = None,
	) -> Optional[ClientSlot]:
		"""按请求要求取号：需要付费档的请求不会落到免费号上；仅限免费号的模型也不会落到付费号上。"""
		capable = {slot.entry.psid for slot in self.slots if slot.can_serve(requires_paid, requires_free=requires_free)}
		return self._pick(
			exclude | (set(slot.entry.psid for slot in self.slots) - capable),
			quota_bucket=quota_bucket,
			recent_sessions=recent_sessions,
		)

	async def acquire(
		self,
		exclude: Optional[Set[str]] = None,
		requires_paid: bool = False,
		requires_free: bool = False,
		quota_bucket: Optional[str] = None,
		recent_sessions: Optional[Dict[str, int]] = None,
	) -> CookieLease:
		"""借一个可用账号；一个都借不到就抛 CookiePoolUnavailable。"""
		if not self.slots:
			raise CookiePoolUnavailable("没有配置任何 Gemini 账号（SECURE_1PSID 或 GEMINI_COOKIES）")

		skipped: Set[str] = set(exclude or set())
		eligible = [slot for slot in self.slots if slot.entry.psid not in skipped and not slot.keeper_excluded]
		if requires_paid and eligible and all(slot.tier == "free" for slot in eligible):
			raise CookiePoolUnavailable(
				"该模型需要付费账号（Neon / Carbon），当前池里只有免费账号"
			)
		if requires_free and eligible and all(slot.tier == "paid" for slot in eligible):
			raise CookiePoolUnavailable(
				"该模型已配置仅使用免费账号（HYDROGEN_FREE_ONLY），当前池里只有付费账号"
			)
		errors: List[str] = []
		waited = False
		synced_keeper = False
		for _ in range(len(self.slots) * 2 + 1):
			slot = self._pick_for(
				skipped,
				requires_paid,
				requires_free=requires_free,
				quota_bucket=quota_bucket,
				recent_sessions=recent_sessions,
			)
			if slot is None:
				if self.keeper_client is not None and not synced_keeper:
					synced_keeper = True
					if await self.sync_from_keeper():
						eligible = [s for s in self.slots if s.entry.psid not in skipped and not s.keeper_excluded]
						continue
				# 全在冷却：等最近的一个解冻再借（只等一次），别把冷却期变成 503 风暴
				if not waited and self.cooldown_wait > 0:
					gap = self._next_cooldown_gap(
						skipped,
						requires_paid=requires_paid,
						requires_free=requires_free,
						quota_bucket=quota_bucket,
					)
					if gap is not None and gap <= self.cooldown_wait:
						waited = True
						logger.info("全部账号冷却中，等待 %.1fs 后重试取号", gap)
						await asyncio.sleep(gap + 0.05)
						continue
				break
			skipped.add(slot.entry.psid)
			try:
				client = await self._ensure_client(slot)
			except Exception as e:
				errors.append(f"{slot.entry.name}: {e}")
				# 只有「cookie 确实失效」才配长冷却。握手超时、SSL 中断这类抖动按普通
				# 退避处理：之前一律 permanent=True，一次 curl(35) 就让账号冷 300s，
				# 表现为服务莫名其妙整体 503 五分钟，而账号其实完全正常。
				if slot.available():
					self.report_failure(slot, e, permanent=isinstance(e, CookiePoolUnauthenticated) or looks_like_auth_failure(str(e)))
				continue
			if requires_paid and slot.tier == "free":
				# 档位是 init 之后才探测到的：免费号跑 Task / Neon / Carbon 会一直挂到超时，
				# 这里直接换号，并把原因说清楚，别让调用方以为是网络问题。
				errors.append(f"{slot.entry.name}: 免费账号不支持 Neon / Carbon")
				self.quota_tracker.cancel_reset_refresh(slot)
				self.quota_tracker.cancel_refresh(slot)
				slot.client = None
				_schedule_close(client)
				continue
			if requires_free and slot.tier == "paid":
				# 仅限免费号的模型不消耗付费号；保留已初始化的付费客户端给 Task / Neon / Carbon 用
				errors.append(f"{slot.entry.name}: 付费账号不承接仅限免费号的模型（HYDROGEN_FREE_ONLY）")
				continue
			if requires_paid and _is_unauthenticated(client):
				# 会话不是完整登录（account_status 未认证）：问答还能用，但 Task / Neon 会卡到
				# 上游超时再报 502。这类账号直接不派付费档请求，避免 130s 卡死。
				errors.append(f"{slot.entry.name}: 会话非完整登录，不支持 Task / Neon / Carbon")
				continue
			slot.inflight += 1
			slot.last_used = time.time()
			return CookieLease(self, slot, client, quota_bucket=quota_bucket)

		now = time.time()
		capable_eligible = [
			slot for slot in eligible
			if slot.can_serve(requires_paid, requires_free=requires_free)
		]
		if not errors and capable_eligible and all(
			slot.quota_cooldown_for(quota_bucket, now) > now for slot in capable_eligible
		):
			min_gap = min(slot.quota_cooldown_for(quota_bucket, now) - now for slot in capable_eligible)
			detail = f"可用账号额度已满（预计 {min_gap:.0f}s 后重试）"
		else:
			detail = "；".join(errors) if errors else "全部账号处于冷却或无可用账号"
		error_type = CookiePoolUnauthenticated if eligible and all(slot.auth_failed for slot in eligible) else CookiePoolUnavailable
		raise error_type(f"没有可用的 Gemini 账号：{detail}")

	async def _psidts_attempts(self, slot: ClientSlot) -> List[tuple]:
		"""先试配置里的 1PSIDTS，再试缓存（去重）。

		顺序不能反：缓存文件是历史遗留的只读产物（没有写入方），用户重新贴了新 Cookie
		却先拿旧缓存去 init，503/401 全挂在旧值上，表现就是「新 cookie 明明是对的却报过期」。
		"""
		attempts: List[tuple] = []
		if slot.entry.psidts:
			attempts.append(("configuration", slot.entry.psidts))

		cached = ""
		if self.psidts_cache is not None:
			try:
				cached = (self.psidts_cache(slot.entry.psid) or "").strip()
			except Exception as e:
				logger.warning("读取账号 %s 的 1PSIDTS 缓存失败：%s", slot.entry.name, e)
		if cached and cached != slot.entry.psidts:
			attempts.append(("cache", cached))
		return attempts

	async def _ensure_client(self, slot: ClientSlot) -> GeminiClient:
		"""拿到（必要时初始化）某个账号的客户端，并发下只初始化一次。"""
		if slot.client is not None and not _is_unauthenticated(slot.client):
			return slot.client

		async with slot.init_lock:
			if not slot.available():
				raise CookiePoolUnavailable("账号正在冷却")
			if slot.client is not None:
				if not _is_unauthenticated(slot.client):
					return slot.client
				stale, slot.client = slot.client, None
				await _safe_close(stale)

			if self.keeper_client is not None:
				await self.sync_from_keeper()
				if slot.is_unusable():
					slot.auth_failed = True
					raise CookiePoolUnauthenticated(slot.last_error or f"账号 {slot.entry.name} 当前不可用")

			attempts = await self._psidts_attempts(slot)
			if not attempts:
				raise CookiePoolUnavailable(f"账号 {slot.entry.name} 没有可用的 1PSIDTS")

			last_error: Optional[BaseException] = None
			retried_sdk_cache = False
			use_auto_refresh = self.keeper_client is None
			# 池级并发闸：避免多账号同时 init 挤爆代理出口导致集体超时；拿到闸后再开始计 init_timeout。
			async with self.init_gate.acquire():
				while attempts:
					source, psidts = attempts.pop(0)
					client = None
					try:
						logger.info("初始化账号 %s（%s 1PSIDTS）", _slot_log_name(slot), source)
						if not use_auto_refresh:
							drop_sdk_cookie_cache(slot.entry.psid)
						client = (self.client_factory or GeminiClient)(slot.entry.psid, psidts, proxy=self.proxy)
						merged_extras = dict(self.extra_cookies)
						if slot.extras:
							merged_extras.update(slot.extras)
						if merged_extras:
							# 整段 Cookie 里的 OSID / __Secure-OSID / SID 等：多账号会话靠它们选中登录态
							apply_extra_cookies(client, merged_extras)
						# gemini_webapi 只在 init 成功后才使用 timeout，init 本身卡住（如握手/重定向挂起）时会无限等待，
						# 这里在外层兜一个总超时，超时按普通初始化失败处理，继续尝试下一个 1PSIDTS 来源。
						# 注意不能把短 init_timeout 直接传给 client.init(timeout=...)，否则 curl_cffi 的
						# AsyncSession.timeout 会被锁死在 45s，拖死大附件上传和长生成请求。
						request_timeout = max(float(self.init_timeout), float(self.stall_timeout) * 3.0, 180.0)
						try:
							await asyncio.wait_for(
								client.init(timeout=request_timeout, auto_refresh=use_auto_refresh),
								timeout=self.init_timeout,
							)
						except asyncio.TimeoutError as te:
							raise TimeoutError(f"client.init 超过 {self.init_timeout:.0f}s 未完成") from te
						if await self._session_dead(client):
							# SDK 可能把带页面令牌的访客会话当作 init 成功。若它用了缓存，
							# 用户状态检查可能刚清掉旧缓存；用新客户端再尝试配置一次。
							if not retried_sdk_cache and getattr(client, "_cookie_source", "").startswith("Cache"):
								retried_sdk_cache = True
								attempts.insert(0, (source, psidts))
								logger.info("账号 %s 的 SDK 缓存未登录，重新尝试配置一次", _slot_log_name(slot))
							raise AuthError("UNAUTHENTICATED: Gemini 拒绝登录态")
						if self.install_shim is not None:
							self.install_shim(client)
						if self.validator is not None:
							await self.validator(client, f"cookie-pool:{slot.entry.name}:{source}")
						if await self._session_dead(client):
							raise AuthError("UNAUTHENTICATED: Gemini 拒绝登录态")
						self._apply_stall_budget(client)
						slot.client = client
						slot.auth_failed = False
						slot.cooldown_until = 0.0
						slot.last_error = ""
						slot.last_activity_at = time.time()
						self.quota_tracker.on_initialized(slot, client)
						self._learn_tier(slot, client)
						if not slot.email:
							self._schedule_learn_email(slot, client)
						mode_note = "由 Cookie Keeper 托管" if not use_auto_refresh else (
							f"自动轮换{'进行中' if self._refresh_alive(client) else '未启动'}"
						)
						logger.info(
							"账号 %s 初始化成功（%s 1PSIDTS，%s）",
							_slot_log_name(slot),
							source,
							mode_note,
						)
						return client
					except Exception as e:
						last_error = e
						logger.warning("账号 %s 用 %s 1PSIDTS 初始化失败：%s", _slot_log_name(slot), source, e)
						if client is not None:
							await _safe_close(client)
						if isinstance(e, (TimeoutError, AuthError)):
							restricted_detail = await self._probe_restriction_on_app(slot, psidts)
							if restricted_detail:
								reason = f"Google 账号受限/停用：{restricted_detail}"
								slot.mark_restricted(reason, cooldown_until=time.time() + self.cooldown_max)
								self.quota_tracker.cancel_reset_refresh(slot)
								self.quota_tracker.cancel_refresh(slot)
								await self._report_restricted_to_keeper(slot, reason)
								raise CookiePoolUnauthenticated(reason) from e

			error_type = CookiePoolUnauthenticated if isinstance(last_error, AuthError) else CookiePoolUnavailable
			raise error_type(f"账号 {slot.entry.name} 初始化失败：{last_error}") from last_error

	async def warm_up(self) -> None:
		"""启动时预热所有账号（每个账号一次 init，可选一次校验）。"""
		for slot in self.slots:
			try:
				await self._ensure_client(slot)
			except Exception as e:
				logger.warning("预热账号 %s 失败：%s", _slot_log_name(slot), e)
				if slot.available():
					self.report_failure(
						slot,
						e,
						permanent=isinstance(e, CookiePoolUnauthenticated) or looks_like_auth_failure(str(e)),
					)

	async def _session_dead(self, client: Any) -> bool:
		"""判断会话是否真的失效。

		SDK 的 ``account_status`` 会误报：实测有账号 init 成功、状态显示 UNAUTHENTICATED，
		但 generate_content 正常返回。所以只有状态异常 **且** 一次轻量鉴权调用也失败，
		才认定账号死了；否则会把好号误判进冷却，表现为服务整体 503。
		"""
		if not _is_unauthenticated(client):
			return False
		probe = getattr(client, "_fetch_quota", None)
		if probe is None:
			return True
		try:
			await asyncio.wait_for(probe(), timeout=20)
			if hasattr(client, "account_status"):
				client.account_status = AccountStatus.AVAILABLE
			logger.info("账号状态显示未登录，但鉴权调用成功，按会话有效处理")
			return False
		except AuthError:
			return True
		except Exception as e:
			if looks_like_auth_failure(str(e)) or isinstance(e, CookiePoolUnauthenticated):
				return True
			logger.info("账号状态显示未登录，鉴权探测异常（%s），暂按会话有效处理", str(e)[:80])
			return False

	def _apply_stall_budget(self, client: GeminiClient) -> None:
		"""把「上游多久不吐字算卡死」压到 stall_timeout。

		gemini_webapi 的 recovery 轮询上限取 ``min(timeout, watchdog_timeout)``，
		默认 120s。客户端不会因为服务端慢就少发请求，所以这个上限必须由我们自己
		收紧，否则一次上游卡顿 = 一个账号被占住两分钟 + 随后一段冷却。
		"""
		if self.stall_timeout <= 0:
			return
		for attr in ("timeout", "watchdog_timeout"):
			current = getattr(client, attr, None)
			if isinstance(current, (int, float)) and current > self.stall_timeout:
				setattr(client, attr, self.stall_timeout)

	def _learn_tier(self, slot: ClientSlot, client: GeminiClient) -> None:
		"""从已初始化的客户端读出账号档位（FREE/PRO/ULTRA），并回写给 Cookie Keeper。

		档位只描述事实：免费号只有问答能力，Task 与 Neon/Carbon 由取号方按请求过滤。
		"""
		view = quota_view(client) or {}
		label = str(view.get("tier") or "").strip()
		normalized = "unknown"
		low = label.lower()
		if low:
			normalized = "paid" if ("ultra" in low or "pro" in low) else ("free" if "free" in low else "unknown")
		if normalized == "unknown":
			return
		if normalized != slot.tier:
			logger.info("账号 %s 档位识别为 %s（%s）", slot.entry.name, normalized, label or "?")
			slot.tier = normalized
		if label and label != slot.tier_label:
			slot.tier_label = label
		if self.keeper_client is not None and label:
			asyncio.create_task(self._push_tier(slot.entry.psid, label))

	async def _push_tier(self, psid: str, label: str) -> None:
		try:
			await self.keeper_client.set_tier(psid, label)
		except Exception as e:
			logger.debug("回写账号档位失败：%s", e)

	def _schedule_learn_email(self, slot: ClientSlot, client: GeminiClient) -> None:
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return
		loop.create_task(self._learn_email(slot, client))

	async def _learn_email(self, slot: ClientSlot, client: GeminiClient) -> None:
		if slot.email:
			return
		http_client = getattr(client, "client", None)
		if http_client is None:
			return
		email = ""
		try:
			import pa_task_client
			cached_boot = pa_task_client.get_cached_bootstrap(http_client)
			if cached_boot and cached_boot.get("email"):
				email = str(cached_boot["email"]).strip()
		except Exception:
			pass
		if not email:
			if not hasattr(http_client, "get"):
				return
			try:
				response = await http_client.get("https://gemini.google.com/app")
				html = getattr(response, "text", "") or ""
				email = extract_email_from_html(html)
				try:
					import pa_task_client
					pa_task_client.seed_page_bootstrap(http_client, html)
				except Exception:
					pass
			except Exception as e:
				logger.debug("读取账号 %s 邮箱失败：%s", slot.entry.name, e)
				return
		if not email:
			return
		slot.email = email
		logger.info("账号 %s 邮箱识别为 %s", slot.entry.name, mask_email(email))
		if self.keeper_client is not None:
			try:
				await self.keeper_client.set_email(slot.entry.psid, email)
			except Exception as e:
				logger.debug("回写账号邮箱失败：%s", e)

	def _next_cooldown_gap(
		self,
		exclude: Set[str],
		requires_paid: bool = False,
		requires_free: bool = False,
		quota_bucket: Optional[str] = None,
	) -> Optional[float]:
		"""还要等多久才有符合档位要求的账号解冻；没有任何账号时返回 None。"""
		now = time.time()
		gaps = []
		for slot in self.slots:
			if slot.entry.psid in exclude or slot.keeper_excluded or slot.is_unusable() or not slot.can_serve(requires_paid, requires_free=requires_free):
				continue
			until = max(slot.cooldown_until, slot.quota_cooldown_for(quota_bucket, now))
			gaps.append(until - now)
		if not gaps:
			return None
		return max(0.0, min(gaps))

	def drop_client(self, slot: ClientSlot, expected_client: Any = None) -> None:
		"""丢弃并异步关闭已卡死/断流的客户端实例，但不对账号槽位施加冷却惩罚。"""
		client = slot.client
		if client is None or (expected_client is not None and client is not expected_client):
			return
		self.quota_tracker.cancel_reset_refresh(slot)
		self.quota_tracker.cancel_refresh(slot)
		slot.client = None
		_schedule_close(client)

	def report_success(
		self,
		slot: ClientSlot,
		quota_bucket: Optional[str] = None,
		*,
		acquired_at: Optional[float] = None,
	) -> None:
		"""这个账号这次成功了：清空失败计数和冷却，并通知额度追踪器。"""
		slot.successes += 1
		slot.mark_healthy(quota_bucket, lease_acquired_at=acquired_at)
		self.quota_tracker.on_success(slot)

	def report_failure(
		self,
		slot: ClientSlot,
		error: BaseException,
		permanent: bool = False,
		quota_bucket: Optional[str] = None,
	) -> None:
		"""记录失败；只对账号级错误做指数退避，网络错误不惩罚 Cookie 槽位。

		``permanent=True`` 用于「连客户端都建不起来」的情况（cookie 本身坏了）：
		直接打到降级阈值并给足冷却，避免每轮请求都白花一次初始化和校验的时间。
		"""
		slot.failures += 1
		slot.last_error = str(error)[:300]
		if is_quota_exhausted_error(error):
			bucket = quota_bucket or "all"
			now = time.time()
			until = self.quota_tracker.on_quota_exhausted(slot, bucket, now=now)
			logger.warning(
				"账号 %s 额度已满（bucket=%s），冷却 %.0fs 后再试（%s）",
				_slot_log_name(slot),
				bucket,
				max(0.0, until - now),
				slot.last_error,
			)
			return
		transient_network = is_transient_network_failure(error)
		slot.auth_failed = not transient_network and (
			isinstance(error, (AuthError, CookiePoolUnauthenticated)) or _is_unauthenticated(slot.client)
			or looks_like_auth_failure(slot.last_error)
		)
		if transient_network:
			# 网络错误不是账号错误：不冷却、不切号；但坏掉的 HTTP session
			# 不能留在池里反复复用，丢客户端后仍由同一个账号重新建连接。
			delay = 0.0
			client = slot.client
			if client is not None:
				self.quota_tracker.cancel_reset_refresh(slot)
				self.quota_tracker.cancel_refresh(slot)
				slot.client = None
				_schedule_close(client)
		else:
			slot.account_failures += 1
			if permanent:
				slot.account_failures = max(slot.account_failures, self.degrade_after)
			delay = min(self.cooldown_max, self.cooldown_base * (2 ** (slot.account_failures - 1)))
			if permanent:
				delay = self.cooldown_max
		slot.cooldown_until = time.time() + delay

		client = slot.client
		dropped = ""
		if client is not None and slot.auth_failed:
			self.quota_tracker.cancel_reset_refresh(slot)
			self.quota_tracker.cancel_refresh(slot)
			slot.client = None
			dropped = "，已丢弃会话待重建"
			_schedule_close(client)
		if slot.auth_failed and self.keeper_client is not None and getattr(slot, "slot_kind", "gemini_web") == "gemini_web":
			if not slot.is_restricted():
				self._schedule_keeper_auth_report(slot, slot.last_error)

		logger.warning(
			"账号 %s 失败第 %s 次，%s%s（%s）",
			slot.entry.name,
			slot.failures,
			"网络瞬时失败，不冷却账号槽位" if transient_network else f"冷却 {delay:.0f}s",
			dropped,
			slot.last_error,
		)

	def primary_client(self) -> Optional[GeminiClient]:
		"""取一个现成的客户端（不发请求、不初始化），图片代理这类旁路调用用。"""
		for slot in self.slots:
			if slot.client is not None and not _is_unauthenticated(slot.client):
				return slot.client
		return None

	def _push_bucket_cooldown(self, slot: ClientSlot, bucket: str, until: float) -> None:
		if self.keeper_client is None or getattr(slot, "slot_kind", "gemini_web") != "gemini_web":
			return
		reporter = getattr(self.keeper_client, "report_cooldown", None)
		if reporter is None:
			return
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return
		loop.create_task(reporter(slot.entry.psid, bucket, until, reason=slot.last_error))

	def _schedule_keeper_auth_report(self, slot: ClientSlot, reason: str) -> None:
		if self.keeper_client is None:
			return
		reporter = getattr(self.keeper_client, "report_auth_failed", None)
		if reporter is None:
			return
		try:
			loop = asyncio.get_running_loop()
		except RuntimeError:
			return

		async def _notify():
			try:
				updated_acc = await reporter(slot.entry.psid, reason=reason)
			except Exception:
				return
			if updated_acc is None:
				return
			slot.apply_keeper_account(updated_acc)

		loop.create_task(_notify())

	async def _probe_restriction_on_app(self, slot: ClientSlot, psidts: str) -> Optional[str]:
		"""init 超时或鉴权失败时，快速探测 /app 是否跳往 Google 账号限制页。"""
		custom_probe = getattr(self, "_restriction_probe", None)
		if custom_probe is not None:
			try:
				return await custom_probe(slot, psidts)
			except Exception:
				return None
		if self.client_factory is not None or self.keeper_client is None:
			return None
		merged_extras = dict(self.extra_cookies)
		if slot.extras:
			merged_extras.update(slot.extras)
		res = await probe_gemini_app(slot.entry.psid, psidts, merged_extras, proxy=self.proxy, timeout=10.0)
		if res.error is None and res.restricted:
			return res.detail or "被重定向到 Google 账号限制页（疑似停用/受限）"
		return None

	async def _report_restricted_to_keeper(self, slot: ClientSlot, reason: str) -> None:
		if self.keeper_client is None or getattr(slot, "slot_kind", "gemini_web") != "gemini_web":
			return
		reporter = getattr(self.keeper_client, "report_restricted", None)
		if reporter is None:
			return
		try:
			updated_acc = await reporter(slot.entry.psid, reason=reason)
		except Exception:
			return
		if updated_acc is None:
			return
		slot.apply_keeper_account(updated_acc)

	def snapshot(self, recent_sessions: Optional[Dict[str, int]] = None) -> List[Dict[str, Any]]:
		"""给管理面板用的账号状态快照。"""
		now = time.time()
		recent_map = self._load_recent_sessions(recent_sessions)
		rows: List[Dict[str, Any]] = []
		for slot in self.slots:
			state_enum, state_reason, next_retry_at = slot.state(now=now)
			quota_until = slot.quota_cooldown_for(None, now)
			cooling_until = max(slot.cooldown_until, quota_until)
			s30 = self._recent_session_count(slot, recent_map)
			score = self.slot_priority_score(slot, now=now, recent_sessions=recent_map)
			rows.append(
				{
					"index": slot.index,
					"label": slot.entry.name,
					"email": slot.email,
					"email_masked": mask_email(slot.email) if slot.email else "",
					"psid_masked": mask_secret(slot.entry.psid),
					"state": state_enum.value,
					"state_reason": state_reason,
					"next_retry_at": round(next_retry_at, 3) if next_retry_at > now else None,
					"initialized": slot.client is not None,
					"auth_failed": slot.auth_failed,
					"tier": slot.tier,
					"tier_label": slot.tier_label,
					"keeper_status": slot.keeper_status if self.keeper_client is not None else None,
					"keeper_version": slot.keeper_version if self.keeper_client is not None else None,
					"keeper_excluded": slot.keeper_excluded if self.keeper_client is not None else False,
					"inflight": slot.inflight,
					"successes": slot.successes,
					"failures": slot.failures,
					"cooling_down_seconds": round(max(0.0, cooling_until - now), 1),
					"quota_cooldowns": {
						bucket: round(until - now, 1)
						for bucket, until in slot.quota_cooldown_until.items()
						if until > now
					},
					"last_error": slot.last_error,
					"quota": slot.quota_cache or quota_view(slot.client),
					"priority_score": round(score, 2),
					"recent_sessions_30m": s30,
				}
			)
		return rows

	async def close(self) -> None:
		"""关掉所有账号的客户端。"""
		self.quota_tracker.cancel_all(self.slots)
		for slot in self.slots:
			client = slot.client
			slot.client = None
			if client is not None:
				try:
					await client.close()
				except Exception as e:
					logger.warning("关闭账号 %s 的客户端失败：%s", slot.entry.name, e)
