"""管理面板额度窗口归属的验收测试。

真实账号抓到的两类证据：
- PRO：``usage_info.current_5h`` 剩 2394，``weekly`` 剩 47837/48384；老口径
  ``quotas`` 桶的 total=48384、remaining=47837，但 reset 与 5h 窗口相同。
  SDK 的 ``_resolve_usage_window`` 只按 reset 匹配，会把它误判成 current_5h。
- FREE：5h 剩 600、weekly 剩 12096；两个老口径桶 599/600 与 12095/12096 的
  reset 都等于 5h reset，同样被 SDK 判成 current_5h，其中第二个实际是周桶。

因此窗口归属必须优先看容量（remaining/total）是否对得上，reset 相同不能作为
唯一证据；证据不足时宁可为 None，由面板显示「窗口未知」。
"""

import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cookie_pool import extract_quota_reset_until, quota_view


class _FakeQuotaClient:
	def __init__(self, usage_info=None, quotas=None):
		self.usage_info = usage_info or {}
		self.quotas = quotas or {}


def _iso(ts: float) -> str:
	return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _usage_window(remaining, reset_ts, *, usage_level=0.0, window="5h"):
	"""复刻 gemini-webapi 的 usage_info 窗口结构（reset_at 是 ISO 字符串）。"""
	return {
		"window": window,
		"remaining_credits": remaining,
		"usage_level": usage_level,
		"usage_percentage": round(usage_level * 100),
		"reset_at": _iso(reset_ts),
	}


def _legacy_bucket(remaining, total, reset_ts, *, window, action_id=4, label="Gemini Pro"):
	"""复刻 gemini-webapi 的 quotas 桶结构；window 是 SDK 按 reset 猜出来的。"""
	return {
		"label": f"{label} [None-{action_id}]",
		"action_id": action_id,
		"remaining": remaining,
		"total": total,
		"usage_percentage": 1.0,
		"reset_time": reset_ts,
		"window": window,
	}


def test_pro_weekly_bucket_is_not_mislabeled_as_5h_when_reset_matches_5h():
	"""acc_a（PRO）：老桶容量 47837/48384 明显属于周窗口，reset 却和 5h 相同。"""
	now = 1_760_000_000.0
	reset_5h = now + 3 * 3600
	reset_weekly = now + 6 * 86400
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			"current_5h": _usage_window(2394, reset_5h, usage_level=0.0025),
			"weekly": _usage_window(47837, reset_weekly, usage_level=0.0113, window="weekly"),
		},
		quotas={
			# SDK 按 reset 先匹配 current_5h，真实归属却是 weekly。
			"None-4": _legacy_bucket(47837, 48384, reset_5h, window="current_5h"),
		},
	)

	bucket = quota_view(client)["buckets"][0]
	assert bucket["window"] == "weekly", (
		f"47837/48384 是周窗口容量，却被标成 {bucket['window']!r}；"
		"reset 与 5h 相同不足以判定窗口"
	)


def test_free_two_buckets_map_to_5h_and_weekly_by_capacity_despite_same_reset():
	"""acc_b（FREE）：599/600 是 5h，12095/12096 是 weekly，两个 reset 都等于 5h reset。"""
	now = 1_760_000_000.0
	reset_5h = now + 2 * 3600
	reset_weekly = now + 5 * 86400
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "FREE"},
			"current_5h": _usage_window(600, reset_5h),
			"weekly": _usage_window(12096, reset_weekly, usage_level=0.0001, window="weekly"),
		},
		quotas={
			"None-11": _legacy_bucket(
				599, 600, reset_5h, window="current_5h", action_id=11, label="Gemini Flash"
			),
			"None-4": _legacy_bucket(12095, 12096, reset_5h, window="current_5h"),
		},
	)

	windows_by_remaining = {
		bucket["remaining"]: bucket["window"] for bucket in quota_view(client)["buckets"]
	}
	assert windows_by_remaining[599] == "current_5h"
	assert windows_by_remaining[12095] == "weekly", (
		f"12095/12096 是周窗口容量，却被标成 {windows_by_remaining[12095]!r}；"
		"两个桶 reset 相同不能都算 5h"
	)


def test_bucket_window_is_none_when_both_windows_have_same_capacity():
	"""两个窗口剩余量相同，容量无法区分，即使 reset 只对上 5h 也不能猜。"""
	now = 1_760_000_000.0
	reset_5h = now + 3 * 3600
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			# 两个窗口反推容量都是 600，桶 total=600 同时命中，无法区分。
			"current_5h": _usage_window(300, reset_5h, usage_level=0.5),
			"weekly": _usage_window(300, now + 6 * 86400, usage_level=0.5, window="weekly"),
		},
		quotas={
			"None-4": _legacy_bucket(300, 600, reset_5h, window=None),
		},
	)

	bucket = quota_view(client)["buckets"][0]
	assert bucket["window"] is None, (
		f"5h 与 weekly 反推容量都是 600，证据不足应显示窗口未知，实际 {bucket['window']!r}"
	)


def test_bucket_window_is_none_when_capacity_and_reset_match_no_window():
	"""容量对不上、reset 也对不上任何窗口时保持 None。"""
	now = 1_760_000_000.0
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			"current_5h": _usage_window(10, now + 3600),
			"weekly": _usage_window(20, now + 6 * 86400, window="weekly"),
		},
		quotas={
			"None-4": _legacy_bucket(50, 100, now + 3 * 86400, window=None),
		},
	)

	assert quota_view(client)["buckets"][0]["window"] is None


def test_exhausted_weekly_bucket_is_not_mislabeled_as_5h():
	"""周桶用尽（usage_level=1）时反推不出容量，也不能退回 reset 认成 5h。

	acc_a 的周桶一旦用尽，reset 仍可能与 5h 相同；此时剩余量 0 只对得上 weekly，
	5h 还剩 2394。按 reset 兜底会把周额度显示成「当前5小时窗口」。
	"""
	now = 1_760_000_000.0
	reset_5h = now + 3 * 3600
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			"current_5h": _usage_window(2394, reset_5h, usage_level=0.0025),
			"weekly": _usage_window(0, now + 6 * 86400, usage_level=1.0, window="weekly"),
		},
		quotas={
			"None-4": _legacy_bucket(0, 48384, reset_5h, window="current_5h"),
		},
	)

	bucket = quota_view(client)["buckets"][0]
	assert bucket["window"] == "weekly", (
		f"周桶已用尽（0/48384），却被标成 {bucket['window']!r}；"
		"此时容量反推失效，但剩余量 0 仍只匹配 weekly"
	)


def test_weekly_bucket_does_not_extend_5h_cooldown_when_5h_is_exhausted():
	"""5h 耗尽时按 5h reset 冷却，陈旧的周桶快照不能把冷却拖到 8 天后。"""
	now = 1_760_000_000.0
	reset_5h = now + 1800
	reset_weekly = now + 8 * 86400
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			"current_5h": _usage_window(0, reset_5h, usage_level=1.0),
			"weekly": _usage_window(47837, reset_weekly, usage_level=0.0113, window="weekly"),
		},
		quotas={
			# 旧快照说周桶耗尽，但 usage_info 已刷新为剩 47837，且 reset 被误标成 5h。
			"None-4": _legacy_bucket(0, 48384, reset_5h, window="current_5h"),
		},
	)

	until = extract_quota_reset_until(client, "pro", now=now)
	assert until < now + 2 * 3600, (
		f"5h 只剩 30 分钟却冷却到 {until - now:.0f}s 后；周桶不应延长 5h 冷却"
	)


def test_weekly_exhaustion_still_uses_weekly_reset_when_5h_also_exhausted():
	"""5h 与周窗口都耗尽时，必须等到最后一个窗口重置。"""
	now = 1_760_000_000.0
	reset_5h = now + 1800
	reset_weekly = now + 8 * 86400
	client = _FakeQuotaClient(
		usage_info={
			"tier": {"label": "PRO"},
			"current_5h": _usage_window(0, reset_5h, usage_level=1.0),
			"weekly": _usage_window(0, reset_weekly, usage_level=1.0, window="weekly"),
		},
		quotas={},
	)

	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 8 * 86400, f"周窗口已耗尽，冷却却只有 {until - now:.0f}s"


def test_admin_panel_maps_each_window_to_its_chinese_label():
	"""面板文案：current_5h→当前5小时窗口、weekly→当前周窗口、其它/None→窗口未知。"""
	template = (Path(__file__).resolve().parents[1] / "templates" / "admin.html").read_text(
		encoding="utf-8"
	)
	pattern = re.compile(
		r"bucket\.window\s*===\s*'weekly'\s*\?\s*'当前周窗口'\s*:\s*"
		r"\(\s*(?:bucket\s*&&\s*)?bucket\.window\s*===\s*'current_5h'\s*\?"
		r"\s*'当前5小时窗口'\s*:\s*'窗口未知'\s*\)"
	)
	assert pattern.search(template), "面板未按 bucket.window 映射「当前周窗口 / 当前5小时窗口 / 窗口未知」"
	assert "`${windowName} ${amount}" in template, "窗口文案没有渲染到额度 chip 上"
