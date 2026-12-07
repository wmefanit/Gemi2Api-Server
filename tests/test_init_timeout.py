"""CookiePool._ensure_client 的 init 超时兜底（离线，不访问网络）。

gemini_webapi 的 client.init 本身不受 timeout 约束，卡住时会无限等待；
这里用一个永远挂起的假客户端，确认外层 asyncio.wait_for 能把它打断，
按初始化失败处理（关闭客户端、抛 CookiePoolUnavailable），而不是让整个池卡死。
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

import cookie_pool
from cookie_pool import CookieEntry, CookiePool, CookiePoolUnavailable


class _HangingClient:
	instances = []

	def __init__(self, psid, psidts, *args, **kwargs):
		self.psid = psid
		self.psidts = psidts
		self.closed = False
		_HangingClient.instances.append(self)

	async def init(self, timeout=None, **kwargs):
		await asyncio.Event().wait()  # 永不返回

	async def close(self, *args, **kwargs):
		self.closed = True


class _OkClient(_HangingClient):
	async def init(self, timeout=None, **kwargs):
		return None


@pytest.fixture(autouse=True)
def _reset():
	_HangingClient.instances.clear()
	yield
	_HangingClient.instances.clear()


def test_hanging_init_times_out(monkeypatch):
	monkeypatch.setattr(cookie_pool, "GeminiClient", _HangingClient)
	validated = []

	async def validator(client, tag):
		validated.append(tag)

	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], validator=validator, init_timeout=0.2)

	async def run():
		start = time.monotonic()
		with pytest.raises(CookiePoolUnavailable) as info:
			await pool._ensure_client(pool.slots[0])
		return time.monotonic() - start, info.value

	elapsed, err = asyncio.run(asyncio.wait_for(run(), timeout=5))
	assert elapsed < 2, f"超时没生效，耗时 {elapsed:.2f}s"
	assert "超过" in str(err)
	assert isinstance(err.__cause__, TimeoutError)
	assert validated == []
	assert pool.slots[0].client is None
	assert _HangingClient.instances and all(c.closed for c in _HangingClient.instances)


def test_acquire_does_not_hang_and_marks_slot(monkeypatch):
	monkeypatch.setattr(cookie_pool, "GeminiClient", _HangingClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=0.2)

	async def run():
		with pytest.raises(CookiePoolUnavailable):
			await pool.acquire()

	asyncio.run(asyncio.wait_for(run(), timeout=5))
	assert pool.slots[0].failures >= 1
	assert pool.slots[0].cooldown_until > time.time()


def test_normal_init_unaffected(monkeypatch):
	monkeypatch.setattr(cookie_pool, "GeminiClient", _OkClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=0.2)

	client = asyncio.run(pool._ensure_client(pool.slots[0]))
	assert isinstance(client, _OkClient)
	assert pool.slots[0].client is client
	assert not client.closed


def test_default_init_timeout_and_keepalive_skips_locked_init(monkeypatch):
	monkeypatch.setattr(cookie_pool, "GeminiClient", _HangingClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")])
	assert pool.init_timeout == 45.0

	async def run():
		async with pool.slots[0].init_lock:
			rebuilt = await pool.keepalive_once()
			assert rebuilt == []

	asyncio.run(asyncio.wait_for(run(), timeout=1))


def test_ensure_client_keeps_request_timeout_above_short_init_timeout(monkeypatch):
	seen_timeouts = []

	class _RecordingClient(_OkClient):
		def __init__(self, psid, psidts, *args, **kwargs):
			super().__init__(psid, psidts, *args, **kwargs)
			self.timeout = 450.0
			self.watchdog_timeout = 120.0

		async def init(self, timeout=None, **kwargs):
			seen_timeouts.append(timeout)
			self.timeout = timeout

	monkeypatch.setattr(cookie_pool, "GeminiClient", _RecordingClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=45.0, stall_timeout=60.0)
	client = asyncio.run(pool._ensure_client(pool.slots[0]))
	assert seen_timeouts == [180.0]
	assert client.timeout == 60.0


def test_keepalive_drops_client_on_hanging_sync_activity(monkeypatch):
	class _StuckSyncClient(_OkClient):
		async def _sync_activity(self):
			await asyncio.Event().wait()

	class _FakeKeeper:
		async def fetch_accounts(self):
			return []

	monkeypatch.setattr(cookie_pool, "GeminiClient", _StuckSyncClient)
	pool = CookiePool(
		[CookieEntry("psid-a", "ts-a", "a")],
		keeper_client=_FakeKeeper(),
		init_timeout=0.15,
		activity_interval=15.0,
	)

	async def run():
		client = await pool._ensure_client(pool.slots[0])
		pool.slots[0].last_used = 0.0
		pool.slots[0].last_activity_at = 0.0
		rebuilt = await pool.keepalive_once()
		assert rebuilt == ["a"]
		assert client.closed
		assert pool.slots[0].client is not None
		assert pool.slots[0].client is not client

	asyncio.run(asyncio.wait_for(run(), timeout=2))


def test_init_concurrency_limits_parallel_client_init(monkeypatch):
	active = 0
	max_seen = 0

	class _SlowInitClient(_OkClient):
		async def init(self, **kwargs):
			nonlocal active, max_seen
			active += 1
			max_seen = max(max_seen, active)
			await asyncio.sleep(0.05)
			active -= 1

	monkeypatch.setattr(cookie_pool, "GeminiClient", _SlowInitClient)
	entries = [CookieEntry(f"psid-{i}", f"ts-{i}", f"acc-{i}") for i in range(5)]
	pool = CookiePool(entries, init_timeout=1.0, init_concurrency=2)

	async def run():
		await asyncio.gather(*[pool._ensure_client(s) for s in pool.slots])

	asyncio.run(asyncio.wait_for(run(), timeout=2))
	assert max_seen == 2


def test_warm_up_puts_failed_slot_into_cooldown(monkeypatch):
	monkeypatch.setattr(cookie_pool, "GeminiClient", _HangingClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=0.05, cooldown_base=15.0)
	asyncio.run(pool.warm_up())
	assert pool.slots[0].failures == 1
	assert not pool.slots[0].available()


def test_429_refreshes_stale_quota_and_calibrates_cooldown(monkeypatch):
	from datetime import datetime, timezone
	import time

	reset_ts = time.time() + 7200.0
	reset_iso = datetime.fromtimestamp(reset_ts, tz=timezone.utc).isoformat()

	class _QuotaRefreshClient(_OkClient):
		def __init__(self, psid, psidts, *args, **kwargs):
			super().__init__(psid, psidts, *args, **kwargs)
			self.usage_info = {
				"tier": {"label": "PRO"},
				"current_5h": {"window": "5h", "remaining_credits": 530, "usage_percentage": 47, "reset_at": reset_iso},
			}
			self.quotas = {}

		async def _fetch_usage_info(self):
			self.usage_info = {
				"tier": {"label": "PRO"},
				"current_5h": {"window": "5h", "remaining_credits": 0, "usage_percentage": 100, "reset_at": reset_iso},
			}

	monkeypatch.setattr(cookie_pool, "GeminiClient", _QuotaRefreshClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], quota_cooldown_default=900.0)

	async def run():
		await pool._ensure_client(pool.slots[0])
		pool.report_failure(pool.slots[0], RuntimeError("Task 通道返回状态 429: Resource has been exhausted (e.g. check quota)."), quota_bucket="flash")
		# 触发时还是旧快照，先按默认 900s 冷却；异步刷新后立刻校正到真实 reset_at 并更新面板快照
		assert pool.slots[0]._quota_refresh_task is not None
		await pool.slots[0]._quota_refresh_task
		assert pool.slots[0].quota_cache["windows"][0]["usage_percentage"] == 100
		assert pool.slots[0].quota_cooldown_for("flash") >= reset_ts

	asyncio.run(asyncio.wait_for(run(), timeout=2))


def test_fetch_all_slot_quotas_reuses_online_client(monkeypatch):
	import main

	created = []

	class _OnlineClient(_OkClient):
		def __init__(self, psid, psidts, *args, **kwargs):
			super().__init__(psid, psidts, *args, **kwargs)
			created.append(psid)
			self.usage_info = {"tier": {"label": "PRO"}, "current_5h": {"window": "5h", "remaining_credits": 100, "usage_percentage": 80}}
			self.quotas = {}

		async def _fetch_usage_info(self):
			self.usage_info = {"tier": {"label": "PRO"}, "current_5h": {"window": "5h", "remaining_credits": 50, "usage_percentage": 90}}

	monkeypatch.setattr(main, "GeminiClient", _OnlineClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], client_factory=_OnlineClient)

	async def run():
		await pool._ensure_client(pool.slots[0])
		pool.slots[0].email = "a@example.com"
		assert len(created) == 1
		ok = await main.fetch_all_slot_quotas(pool)
		assert ok == 1
		assert len(created) == 1
		assert pool.slots[0].quota_cache["windows"][0]["usage_percentage"] == 90

	asyncio.run(asyncio.wait_for(run(), timeout=2))


def test_slot_explicit_state_machine_and_snapshot(monkeypatch):
	from cookie_pool import SlotState

	monkeypatch.setattr(cookie_pool, "GeminiClient", _OkClient)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")])
	slot = pool.slots[0]

	assert slot.state()[0] == SlotState.COLD
	assert pool.snapshot()[0]["state"] == "cold"

	asyncio.run(pool._ensure_client(slot))
	assert slot.state()[0] == SlotState.READY
	assert pool.snapshot()[0]["state"] == "ready"

	pool.report_failure(slot, RuntimeError("Task 通道返回状态 429: RESOURCE_EXHAUSTED"), quota_bucket="flash")
	assert slot.state(quota_bucket="flash")[0] == SlotState.QUOTA_EXHAUSTED
	assert pool.snapshot()[0]["state"] == "quota_exhausted"
	assert pool.snapshot()[0]["next_retry_at"] is not None

	pool.report_success(slot, quota_bucket="flash")
	assert slot.state()[0] == SlotState.READY
	slot.keeper_excluded = True
	assert slot.state()[0] == SlotState.DISABLED


def test_apply_extra_cookies_routes_host_only_gemini_cookies():
	from curl_cffi.requests import Cookies
	from cookie_pool import apply_extra_cookies

	class _JarClient:
		def __init__(self):
			self.cookies = Cookies()
			self.cookies.set("__Secure-1PSID", "psid-1", domain=".google.com", secure=True)

	client = _JarClient()
	apply_extra_cookies(
		client,
		{
			"OSID": "osid-old",
			"__Secure-OSID": "sosid-old",
			"COMPASS": "compass-old",
			"SID": "sid-1",
			"SIDCC": "sidcc-1",
		},
	)
	by_name = {c.name: (c.domain, c.value) for c in client.cookies.jar}
	assert by_name["OSID"] == ("gemini.google.com", "osid-old")
	assert by_name["__Secure-OSID"] == ("gemini.google.com", "sosid-old")
	assert by_name["COMPASS"] == ("gemini.google.com", "compass-old")
	assert by_name["SID"] == (".google.com", "sid-1")
	assert by_name["SIDCC"] == (".google.com", "sidcc-1")

	# 上游 Set-Cookie: OSID=...; Domain=gemini.google.com 应原地覆盖，不能留下新旧两份
	client.cookies.set("OSID", "osid-new", domain="gemini.google.com", path="/", secure=True)
	osids = [c.value for c in client.cookies.jar if c.name == "OSID"]
	assert osids == ["osid-new"]
