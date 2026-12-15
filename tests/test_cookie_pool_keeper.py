"""网关对接 Cookie Keeper：禁 SDK 轮换、清旧缓存、本地兜底与自管活跃心跳。"""

import asyncio
import math
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import httpx
import pytest

import cookie_pool
import pa_task_client
from cookie_keeper_client import CookieKeeperClient
from cookie_pool import CookieEntry, CookiePool, CookiePoolUnauthenticated, CookiePoolUnavailable


class _MockResponse:
	def __init__(self, status_code: int, data: dict):
		self.status_code = status_code
		self._data = data

	def raise_for_status(self):
		if self.status_code >= 400:
			raise httpx.HTTPStatusError("err", request=None, response=None)

	def json(self):
		return self._data


class _FakeAsyncHttp:
	def __init__(self, handler):
		self._handler = handler

	async def __aenter__(self):
		return self

	async def __aexit__(self, exc_type, exc, tb):
		return False

	async def get(self, url, **kwargs):
		return self._handler("GET", url, kwargs)

	async def post(self, url, **kwargs):
		return self._handler("POST", url, kwargs)


class _KeeperFakeGeminiClient:
	instances = []

	def __init__(self, psid, psidts, *args, **kwargs):
		self.psid = psid
		self.psidts = psidts
		self.cookies = {"__Secure-1PSID": psid, "__Secure-1PSIDTS": psidts}
		self.closed = False
		self.auto_refresh = None
		self.refresh_task = None
		self.sync_activity_calls = 0
		self.account_status = type("AccountStatus", (), {"name": "AVAILABLE"})()
		self.timeout = 450.0
		self.watchdog_timeout = 120.0
		_KeeperFakeGeminiClient.instances.append(self)

	async def init(self, timeout=None, auto_refresh=True, **kwargs):
		self.auto_refresh = auto_refresh
		self.init_seen_psidts = self.psidts

	async def _sync_activity(self):
		self.sync_activity_calls += 1

	async def close(self):
		self.closed = True


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
	_KeeperFakeGeminiClient.instances.clear()
	monkeypatch.setattr(cookie_pool, "GeminiClient", _KeeperFakeGeminiClient)
	yield
	_KeeperFakeGeminiClient.instances.clear()


def test_keeper_client_falls_back_to_local_file_when_down(tmp_path):
	fallback = tmp_path / ".keeper_fallback.json"
	reachable = [True]

	def handler(method, url, kwargs):
		if not reachable[0]:
			raise httpx.ConnectError("connection refused")
		return _MockResponse(
			200,
			{
				"accounts": [
					{
						"psid": "psid-1",
						"psidts": "ts-fresh",
						"extras": {"OSID": "osid-1"},
						"label": "acc1",
						"status": "active",
						"version": 3,
					}
				]
			},
		)

	c1 = CookieKeeperClient(
		"http://127.0.0.1:18089",
		fallback_file=str(fallback),
		http_client_factory=lambda: _FakeAsyncHttp(handler),
	)
	accs1 = asyncio.run(c1.fetch_accounts())
	assert len(accs1) == 1
	assert accs1[0].psidts == "ts-fresh"
	assert fallback.is_file()

	# Keeper 宕机，全新客户端实例也能从本地兜底文件恢复最后一份凭据
	reachable[0] = False
	c2 = CookieKeeperClient(
		"http://127.0.0.1:18089",
		fallback_file=str(fallback),
		http_client_factory=lambda: _FakeAsyncHttp(handler),
	)
	accs2 = asyncio.run(c2.fetch_accounts())
	assert len(accs2) == 1
	assert accs2[0].psidts == "ts-fresh"
	assert accs2[0].extras == {"OSID": "osid-1"}
	assert c2.reachable is False


def test_pool_disables_sdk_auto_refresh_and_drops_sdk_cache(tmp_path, monkeypatch):
	monkeypatch.setenv("GEMINI_COOKIE_PATH", str(tmp_path))
	stale_cache = tmp_path / ".cached_cookies_psid-1.json"
	stale_cache.write_text('[{"name":"__Secure-1PSID","value":"psid-1"}]', encoding="utf-8")

	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(
				200,
				{
					"accounts": [
						{
							"psid": "psid-1",
							"psidts": "ts-from-keeper",
							"extras": {"OSID": "osid-keeper"},
							"label": "acc1",
							"status": "active",
							"version": 2,
						}
					]
				},
			)
		),
	)

	pool = CookiePool(
		[CookieEntry("psid-1", "ts-old-env", "acc1")],
		keeper_client=keeper,
		cooldown_wait=0.0,
	)

	async def run():
		lease = await pool.acquire()
		client = lease.client
		lease.release()
		return client

	client = asyncio.run(run())
	assert client.auto_refresh is False
	assert client.psidts == "ts-from-keeper"
	assert client.cookies.get("OSID") == "osid-keeper"
	assert not stale_cache.exists()


def test_pool_keepalive_syncs_psidts_and_runs_activity_watchdog():
	remote = {"psidts": "ts-1", "status": "active", "version": 1}

	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(
				200,
				{
					"accounts": [
						{
							"psid": "psid-1",
							"psidts": remote["psidts"],
							"extras": {},
							"label": "acc1",
							"status": remote["status"],
							"version": remote["version"],
						}
					]
				},
			)
		),
	)
	pool = CookiePool(
		[CookieEntry("psid-1", "ts-1", "acc1")],
		keeper_client=keeper,
		activity_interval=15.0,
		cooldown_wait=0.0,
	)

	async def run():
		lease = await pool.acquire()
		client = lease.client
		lease.release()
		# Keeper 轮换出新值，且槽位已空闲超过 activity_interval
		remote["psidts"] = "ts-2"
		remote["version"] = 2
		pool.slots[0].last_used = time.time() - 60.0
		pool.slots[0].last_activity_at = time.time() - 60.0
		rebuilt = await pool.keepalive_once()
		return client, rebuilt

	client, rebuilt = asyncio.run(run())
	# 健康连接不被重建，1PSIDTS 原地更新，且补发了活跃心跳
	assert rebuilt == []
	assert pool.slots[0].client is client
	assert not client.closed
	assert client.cookies["__Secure-1PSIDTS"] == "ts-2"
	assert pool.slots[0].entry.psidts == "ts-2"
	assert client.sync_activity_calls == 1


def test_pool_auth_failed_and_recovery_via_keeper():
	remote = {"psidts": "ts-1", "status": "auth_failed", "version": 2, "last_error": "redirected to login"}

	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(200, {"accounts": [{"psid": "psid-1", **remote}]})
		),
	)
	pool = CookiePool([CookieEntry("psid-1", "ts-1", "acc1")], keeper_client=keeper, cooldown_wait=0.0)

	with pytest.raises(CookiePoolUnauthenticated):
		asyncio.run(pool.acquire())
	assert len(_KeeperFakeGeminiClient.instances) == 0

	# 外部通过 Keeper 更新 Cookie 后自动恢复
	remote.update({"psidts": "ts-fresh", "status": "active", "version": 3, "last_error": ""})

	async def recover():
		lease = await pool.acquire()
		client = lease.client
		lease.release()
		return client

	client = asyncio.run(recover())
	assert client.psidts == "ts-fresh"


def test_pa_task_reconnect_preserves_auto_refresh_false(monkeypatch):
	client = _KeeperFakeGeminiClient("psid-1", "ts-1")
	client.auto_refresh = False
	calls = []

	async def fake_once(_client, _prompt, **kwargs):
		calls.append(len(calls))
		if len(calls) == 1:
			raise RuntimeError("Session is closed")
		return "ok"

	monkeypatch.setattr(pa_task_client, "_generate_task_once", fake_once)
	res = asyncio.run(pa_task_client.generate_task(client, "hi"))
	assert res == "ok"
	assert client.auto_refresh is False


def test_free_accounts_are_skipped_for_paid_models():
	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(
				200,
				{
					"accounts": [
						{"psid": "free-1", "psidts": "ts-f", "label": "free", "tier": "free", "status": "active"},
						{"psid": "pro-1", "psidts": "ts-p", "label": "pro", "tier": "paid", "status": "active"},
					]
				},
			)
		),
	)
	pool = CookiePool(
		[CookieEntry("free-1", "ts-f", "free"), CookieEntry("pro-1", "ts-p", "pro")],
		keeper_client=keeper,
		cooldown_wait=0.0,
	)
	asyncio.run(pool.sync_from_keeper())
	assert {s.entry.psid: s.tier for s in pool.slots} == {"free-1": "free", "pro-1": "paid"}

	async def paid_takes_paid_slot():
		lease = await pool.acquire(requires_paid=True)
		psid = lease.psid
		lease.release()
		return psid

	# 付费档请求只能落到付费号，免费号的问答能力照样能用
	assert asyncio.run(paid_takes_paid_slot()) == "pro-1"


def test_paid_model_rejected_clearly_when_only_free_accounts():
	pool = CookiePool([CookieEntry("free-1", "ts-f", "free")], cooldown_wait=0.0)
	pool.slots[0].tier = "free"
	with pytest.raises(CookiePoolUnavailable) as err:
		asyncio.run(pool.acquire(requires_paid=True))
	assert "付费账号" in str(err.value)
	assert len(_KeeperFakeGeminiClient.instances) == 0
	# 免费请求不受影响
	asyncio.run(pool.acquire())


def test_task_catchup_lease_requests_paid_account(monkeypatch):
	"""回归：Task 走 task_catchup 取号时曾完全忽略档位，免费号会被派去跑 Task。"""
	from types import SimpleNamespace

	import task_catchup

	seen = {}

	class _Pool:
		slots = [SimpleNamespace(entry=SimpleNamespace(psid="psid-1"))]

		async def acquire(self, exclude=None, requires_paid=False, requires_free=False):
			seen["requires_paid"] = requires_paid
			seen["requires_free"] = requires_free
			raise task_catchup.CookiePoolUnavailable("stop here")

	conv = object.__new__(task_catchup.CatchupRequest)
	conv.spec = SimpleNamespace(feature=40, mode=1, hex_id="56fdd199312815e2", name="gemini-4-hydrogen-task")
	conv.stats = {}
	conv.lease = None

	async def fake_pool():
		return _Pool()

	conv._pool = fake_pool
	asyncio.run(conv._acquire())
	assert seen == {"requires_paid": False, "requires_free": False}

	# Neon Task shares the paid tier requirement of ordinary Neon.
	seen.clear()
	conv.spec = task_catchup.MODELS["gemini-4-neon-task"]
	asyncio.run(conv._acquire())
	assert seen == {"requires_paid": True, "requires_free": False}

	# 免费通道（4 Hydrogen 普通问答）默认要求仅发免费号
	seen.clear()
	monkeypatch.delenv("HYDROGEN_FREE_ONLY", raising=False)
	conv.spec = SimpleNamespace(feature=0, mode=1, hex_id="56fdd199312815e2", name="gemini-4-hydrogen")
	asyncio.run(conv._acquire())
	assert seen == {"requires_paid": False, "requires_free": True}

	# 关闭 HYDROGEN_FREE_ONLY 后不再限制只发免费号
	seen.clear()
	monkeypatch.setenv("HYDROGEN_FREE_ONLY", "false")
	asyncio.run(conv._acquire())
	assert seen == {"requires_paid": False, "requires_free": False}


def test_unauthenticated_status_alone_does_not_kill_session(monkeypatch):
	"""回归：SDK 会误报 account_status=UNAUTHENTICATED，但账号其实能正常对话。"""
	pool = CookiePool([CookieEntry("psid-1", "ts-1", "acc1")])

	class _Client:
		account_status = type("S", (), {"name": "UNAUTHENTICATED"})()

		def __init__(self, probe):
			self._probe = probe

		async def _fetch_quota(self):
			await self._probe()

	async def ok():
		return None

	async def denied():
		raise cookie_pool.AuthError("401")

	assert asyncio.run(pool._session_dead(_Client(ok))) is False
	assert asyncio.run(pool._session_dead(_Client(denied))) is True

	class _Healthy:
		account_status = type("S", (), {"name": "AVAILABLE"})()

	assert asyncio.run(pool._session_dead(_Healthy())) is False


def test_hydrogen_free_only_routes_to_free_accounts_and_can_disable(monkeypatch):
	import main

	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(
				200,
				{
					"accounts": [
						# 把付费号放在前面，验证开启仅限免费号时会跳过付费号直接选免费号
						{"psid": "pro-1", "psidts": "ts-p", "label": "pro", "tier": "paid", "status": "active"},
						{"psid": "free-1", "psidts": "ts-f", "label": "free", "tier": "free", "status": "active"},
					]
				},
			)
		),
	)
	pool = CookiePool(
		[CookieEntry("pro-1", "ts-p", "pro"), CookieEntry("free-1", "ts-f", "free")],
		keeper_client=keeper,
		cooldown_wait=0.0,
	)
	asyncio.run(pool.sync_from_keeper())

	async def pick_once(**kw):
		lease = await pool.acquire(**kw)
		psid = lease.psid
		lease.release()
		return psid

	# 默认只发免费号：即使 pro-1 排在前面，也会跳过 pro-1 落到 free-1
	assert main.HYDROGEN_FREE_ONLY is True
	h_spec = main.resolve_model_spec("gemini-4-hydrogen")
	h_think = main.resolve_model_spec("gemini-4-hydrogen-thinking")
	h_task = main.resolve_model_spec("gemini-4-hydrogen-task")
	assert main.model_requires_free(h_spec) is True
	assert main.model_requires_free(h_think) is True
	assert main.model_requires_free(h_task) is False
	assert main.model_requires_paid(h_task) is False
	assert asyncio.run(pick_once(requires_free=True)) == "free-1"
	assert main.model_requires_paid(main.resolve_model_spec("gemini-4-carbon-task")) is True
	assert main.model_requires_paid(main.resolve_model_spec("gemini-4-neon")) is True
	neon_task = main.resolve_model_spec("gemini-4-neon-task")
	assert neon_task is not None
	assert (neon_task.name, neon_task.mode, neon_task.feature) == ("gemini-4-neon-task", 3, main.FEATURE_TASK)
	assert main.model_requires_paid(neon_task) is True
	assert main.model_requires_free(neon_task) is False
	assert main.resolve_model_spec("neon-task").feature == main.FEATURE_TASK
	from task_catchup import MODELS as CATCHUP_MODELS
	assert CATCHUP_MODELS["gemini-4-neon-task"] == neon_task

	# 关闭开关后：放开限制，排在前面的 pro-1 也能承接
	monkeypatch.setattr(main, "HYDROGEN_FREE_ONLY", False)
	assert main.model_requires_free(h_spec) is False
	assert asyncio.run(pick_once(requires_free=False)) == "pro-1"
	# 4 Hydrogen Task 免费号与付费号均可承接（不因 HYDROGEN_FREE_ONLY 排除付费号）
	assert asyncio.run(pick_once(requires_paid=main.model_requires_paid(h_task), requires_free=main.model_requires_free(h_task))) == "free-1"
	# Neon Task remains restricted to paid accounts even when Hydrogen's free-only rule is disabled.
	assert asyncio.run(pick_once(requires_paid=main.model_requires_paid(neon_task))) == "pro-1"


def test_hydrogen_task_can_run_on_free_only_pool():
	import main
	pool = CookiePool([CookieEntry("free-1", "ts-f", "free")], cooldown_wait=0.0)
	pool.slots[0].tier = "free"
	h_task = main.resolve_model_spec("gemini-4-hydrogen-task")
	lease = asyncio.run(pool.acquire(requires_paid=main.model_requires_paid(h_task), requires_free=main.model_requires_free(h_task)))
	assert lease.psid == "free-1"
	lease.release()


def test_hydrogen_free_only_rejects_when_only_paid_accounts():
	pool = CookiePool([CookieEntry("pro-1", "ts-p", "pro")], cooldown_wait=0.0)
	pool.slots[0].tier = "paid"
	with pytest.raises(CookiePoolUnavailable) as err:
		asyncio.run(pool.acquire(requires_free=True))
	assert "HYDROGEN_FREE_ONLY" in str(err.value)
	assert len(_KeeperFakeGeminiClient.instances) == 0


def test_quota_exhausted_cools_until_cached_reset_and_switches_bucket():
	from gemini_webapi.exceptions import TemporarilyBlockedError, UsageLimitExceededError
	from cookie_pool import is_quota_exhausted_error, quota_bucket_for_spec
	import main
	import pa_task_transport as pa

	now = time.time()
	reset_ts = now + 1800.0
	pool = CookiePool(
		[CookieEntry("psid-1", "ts-1", "acc1"), CookieEntry("psid-2", "ts-2", "acc2")],
		cooldown_wait=0.0,
		quota_cooldown_default=900.0,
	)
	c1 = _KeeperFakeGeminiClient("psid-1", "ts-1")
	c1.quotas = {
		"1-11": {"action_id": 11, "label": "Gemini Flash", "remaining": 0, "total": 100, "usage_percentage": 100, "reset_time": reset_ts},
		"1-4": {"action_id": 4, "label": "Gemini Pro", "remaining": 50, "total": 100, "usage_percentage": 50, "reset_time": reset_ts},
	}
	c2 = _KeeperFakeGeminiClient("psid-2", "ts-2")
	pool.slots[0].client = c1
	pool.slots[0].tier = "free"
	pool.slots[1].client = c2
	pool.slots[1].tier = "free"

	# 识别额度/429，但 IP 封禁（TemporarilyBlockedError）不算额度满
	assert is_quota_exhausted_error(UsageLimitExceededError("limit")) is True
	assert is_quota_exhausted_error(pa.PaError("Task 通道返回状态 429: RESOURCE_EXHAUSTED")) is True
	assert is_quota_exhausted_error(TemporarilyBlockedError("429 ip block")) is False

	flash_bucket = quota_bucket_for_spec(main.resolve_model_spec("gemini-4-hydrogen"))
	pro_bucket = quota_bucket_for_spec(main.resolve_model_spec("gemini-4-carbon-task"))
	assert flash_bucket == "flash"
	assert pro_bucket == "pro"

	async def run():
		lease1 = await pool.acquire(quota_bucket=flash_bucket)
		assert lease1.psid == "psid-1"
		lease1.fail(UsageLimitExceededError("Usage limit exceeded"))
		lease1.release()
		# Flash 桶按缓存重置时间冷却（~1800s），未误伤 Pro 桶
		assert pool.slots[0].quota_cooldown_for("flash") > now + 1700.0
		assert pool.slots[0].quota_cooldown_for("pro") == 0.0
		# 下一次 Flash 自动避开 acc1 派到 acc2
		lease2 = await pool.acquire(quota_bucket=flash_bucket)
		assert lease2.psid == "psid-2"
		# Pro 仍可用 acc1
		lease_pro = await pool.acquire(quota_bucket=pro_bucket)
		assert lease_pro.psid == "psid-1"
		lease_pro.release()
		# acc2 也满后，池中给出明确额度已满提示
		lease2.fail(pa.PaError("Task 通道返回状态 429: RESOURCE_EXHAUSTED"))
		lease2.release()
		with pytest.raises(CookiePoolUnavailable) as err:
			await pool.acquire(quota_bucket=flash_bucket)
		assert "可用账号额度已满" in str(err.value)
		assert "quota_cooldowns" in pool.snapshot()[0]

	asyncio.run(run())


def test_quota_cooldown_waits_for_last_exhausted_window_even_over_24h():
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-weekly", "ts")
	client.quotas = {}
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_percentage": 100, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 0, "usage_percentage": 100, "reset_at": now + 8 * 86400},
	}
	assert extract_quota_reset_until(client, "pro", now=now) >= now + 8 * 86400

	# If only the 5-hour window is exhausted, its reset remains the correct target.
	client.usage_info["weekly"] = {
		"remaining_credits": 100,
		"usage_percentage": 50,
		"reset_at": now + 8 * 86400,
	}
	assert extract_quota_reset_until(client, "pro", now=now) < now + 2 * 3600


def test_quota_view_labels_legacy_bucket_with_matched_usage_window():
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-weekly", "ts")
	client.usage_info = {
		"tier": {"label": "PRO"},
		"current_5h": {"remaining_credits": 2400, "usage_percentage": 0, "reset_at": now + 18000},
		"weekly": {"remaining_credits": 47837, "usage_percentage": 1, "reset_at": now + 8 * 86400},
	}
	client.quotas = {
		"None-4": {
			"label": "Gemini Pro [None-4]",
			"remaining": 47837,
			"total": 48384,
			"usage_percentage": 1,
			"reset_time": now + 8 * 86400,
			"window": None,
		}
	}
	view = quota_view(client)
	assert view["buckets"][0]["window"] == "weekly"


def test_quota_cooldown_ignores_stale_legacy_bucket_when_window_is_refreshed():
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-stale-quota", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2000, "usage_percentage": 10, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_percentage": 1, "reset_at": now + 8 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 8 * 86400,
			"window": "weekly",
		}
	}
	# New usage_info has refreshed the weekly window and shows it is not exhausted.
	assert extract_quota_reset_until(client, "pro", now=now) < now + 2 * 3600


def test_quota_view_labels_pro_weekly_bucket_by_capacity_when_reset_matches_5h():
	"""acc_a 真实形状：周桶 reset 与 5h 窗口 reset 相同，仍必须判为 weekly。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-acc-a", "ts")
	client.usage_info = {
		"tier": {"label": "PRO"},
		"current_5h": {
			"window": "5h",
			"remaining_credits": 2394,
			"usage_level": 0.0025,
			"usage_percentage": 0,
			"reset_at": now + 3600,
		},
		"weekly": {
			"window": "weekly",
			"remaining_credits": 47837,
			"usage_level": 0.0113,
			"usage_percentage": 1,
			"reset_at": now + 7 * 86400,
		},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 47837,
			"total": 48384,
			"usage_percentage": 1,
			# 上游返回的是当前生效窗口的重置点，正好等于 5h 窗口 reset
			"reset_time": now + 3600,
			"window": None,
		}
	}
	view = quota_view(client)
	assert view["buckets"][0]["window"] == "weekly"


def test_quota_view_labels_free_tier_buckets_by_capacity_not_reset():
	"""acc_b 真实形状：两个桶 reset 都是 5h reset，按容量分别判 5h / weekly。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-acc-b", "ts")
	client.usage_info = {
		"tier": {"label": "FREE"},
		"current_5h": {
			"window": "5h",
			"remaining_credits": 599,
			"usage_level": 1 / 600,
			"usage_percentage": 0,
			"reset_at": now + 3600,
		},
		"weekly": {
			"window": "weekly",
			"remaining_credits": 12095,
			"usage_level": 1 / 12096,
			"usage_percentage": 0,
			"reset_at": now + 3600,
		},
	}
	client.quotas = {
		"None-11": {
			"action_id": 11,
			"label": "Gemini Flash [None-11]",
			"remaining": 599,
			"total": 600,
			"usage_percentage": 0,
			"reset_time": now + 3600,
			"window": None,
		},
		"None-11-w": {
			"action_id": 11,
			"label": "Gemini Flash [None-11-w]",
			"remaining": 12095,
			"total": 12096,
			"usage_percentage": 0,
			"reset_time": now + 3600,
			"window": None,
		},
	}
	view = quota_view(client)
	windows = {bucket["label"]: bucket["window"] for bucket in view["buckets"]}
	assert windows["Gemini Flash [None-11]"] == "current_5h"
	assert windows["Gemini Flash [None-11-w]"] == "weekly"


def test_quota_view_leaves_window_unknown_when_capacity_cannot_decide():
	"""两窗口容量相同（或桶没有 total/reset）时不能猜，返回 None。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-ambiguous", "ts")
	client.usage_info = {
		"tier": {"label": "FREE"},
		"current_5h": {"remaining_credits": 599, "usage_level": 1 / 600, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 599, "usage_level": 1 / 600, "reset_at": now + 3600},
	}
	client.quotas = {
		"same-capacity": {
			"label": "same-capacity",
			"remaining": 599,
			"total": 600,
			"reset_time": now + 3600,
			"window": None,
		},
		"no-total-no-reset": {
			"label": "no-total-no-reset",
			"remaining": 42,
			"total": None,
			"reset_time": None,
			"window": None,
		},
	}
	view = quota_view(client)
	assert [bucket["window"] for bucket in view["buckets"]] == [None, None]


def test_quota_view_fails_closed_when_numeric_evidence_matches_no_window():
	"""有数值证据却对不上任何窗口时不猜（fail-closed），不再按 reset 硬塞。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-fallback", "ts")
	client.usage_info = {
		"tier": {"label": "PRO"},
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 1000,
			"total": 99999,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	view = quota_view(client)
	assert view["buckets"][0]["window"] is None


def test_quota_view_uses_reset_only_when_no_window_has_numeric_evidence():
	"""usage_info 只有四舍五入的 usage_percentage 时，reset 兜底仍然可用。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-reset-only", "ts")
	client.usage_info = {
		"tier": {"label": "PRO"},
		"current_5h": {"usage_percentage": 0, "reset_at": now + 3600},
		"weekly": {"usage_percentage": 1, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 1000,
			"total": 99999,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	view = quota_view(client)
	assert view["buckets"][0]["window"] == "weekly"


def test_weekly_bucket_does_not_extend_5h_cooldown():
	"""5h 耗尽时，被正确归到 weekly 的桶不能把冷却拉到周窗口 reset。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-weekly-bucket", "ts")
	client.usage_info = {
		"current_5h": {
			"remaining_credits": 0,
			"usage_level": 1.0,
			"usage_percentage": 100,
			"reset_at": now + 3600,
		},
		"weekly": {
			"remaining_credits": 47837,
			"usage_level": 0.0113,
			"usage_percentage": 1,
			"reset_at": now + 7 * 86400,
		},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 3600 <= until < now + 2 * 3600


def test_5h_exhaustion_still_cools_to_5h_reset_with_weekly_bucket_present():
	"""5h 桶（600 容量）耗尽仍按 5h reset 冷却，不被同 reset 的周桶带偏。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-5h-bucket", "ts")
	client.usage_info = {
		"current_5h": {
			"remaining_credits": 0,
			"usage_level": 1.0,
			"usage_percentage": 100,
			"reset_at": now + 3600,
		},
		"weekly": {
			"remaining_credits": 12095,
			"usage_level": 1 / 12096,
			"usage_percentage": 0,
			"reset_at": now + 3600,
		},
	}
	client.quotas = {
		"None-11": {
			"action_id": 11,
			"label": "Gemini Flash [None-11]",
			"remaining": 0,
			"total": 600,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "flash", now=now)
	assert now + 3600 <= until < now + 2 * 3600


def test_exhausted_weekly_bucket_cools_to_weekly_reset_not_5h():
	"""周桶用尽（容量反推失效）时按剩余量归到 weekly，冷却到周 reset 而非 5h reset。"""
	from cookie_pool import extract_quota_reset_until, quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-weekly-exhausted", "ts")
	client.usage_info = {
		"current_5h": {
			"remaining_credits": 2394,
			"usage_level": 0.0025,
			"usage_percentage": 0,
			"reset_at": now + 3600,
		},
		"weekly": {
			"remaining_credits": 0,
			"usage_level": 1.0,
			"usage_percentage": 100,
			"reset_at": now + 7 * 86400,
		},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			# 用尽时上游给的仍是当前生效窗口的重置点（等于 5h reset）
			"reset_time": now + 3600,
			"window": None,
		}
	}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_unattributable_legacy_bucket_does_not_extend_cooldown():
	"""两窗口都健康时，归不到窗口的脏桶（30 天后 reset）不能把账号关 30 天。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-junk-bucket", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until <= now + 901.0


def test_exhausted_5h_without_reset_uses_attributable_bucket_reset():
	"""5h 已耗尽但 reset_at 缺失时，用能归属到 5h 的桶 reset 补，不退默认 900s。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-no-5h-reset", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "usage_percentage": 100},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 600,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 3600 <= until < now + 2 * 3600


def test_both_windows_exhausted_without_reset_take_last_conservative_fallback():
	"""两窗口都耗尽且都没 reset 时，按窗口保守回退并取最晚（不是 900s，也不是只按 5h）。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-no-resets", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "usage_percentage": 100},
		"weekly": {"remaining_credits": 0, "usage_level": 1.0, "usage_percentage": 100},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 600,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400
	assert until < now + 8 * 86400


def test_bucket_with_matching_remaining_is_attributed_when_reset_collides_with_5h():
	"""total 缺失时用 remaining 精确匹配：47837 只可能是 weekly，reset 撞 5h 也不影响。"""
	from cookie_pool import quota_view, resolve_quota_bucket_window

	now = time.time()
	usage_info = {
		"tier": {"label": "PRO"},
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	item = {
		"action_id": 4,
		"label": "Gemini Pro [None-4]",
		"remaining": 47837,
		"total": None,
		"reset_time": now + 3600,
		"window": None,
	}
	assert resolve_quota_bucket_window(item, usage_info) == "weekly"
	client = _KeeperFakeGeminiClient("psid-remaining-match", "ts")
	client.usage_info = usage_info
	client.quotas = {"None-4": dict(item)}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"


def test_dirty_far_future_reset_is_capped_at_30_days():
	"""脏 reset（90 天后）夹到 30 天上限，避免账号被关死。"""
	from cookie_pool import MAX_COOLDOWN_SANITY, extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-dirty-reset", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 90 * 86400},
	}
	client.quotas = {}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until == now + MAX_COOLDOWN_SANITY


def test_non_finite_reset_is_treated_as_missing():
	"""NaN/Inf reset 当缺失处理，走窗口保守回退而不是把 NaN 传出去。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-nan-reset", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": float("inf")},
	}
	client.quotas = {}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert math.isfinite(until)
	assert now + 5 * 3600 <= until < now + 6 * 3600


def test_legacy_bucket_fallback_still_works_without_usage_info_windows():
	"""usage_info 完全没有窗口数据时，仍然允许老口径桶兜底（旧行为）。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-legacy-only", "ts")
	client.usage_info = {"tier": {"label": "PRO"}}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_missing_weekly_window_keeps_unattributable_legacy_bucket_evidence():
	"""复现 A：usage_info 只有 current_5h，周桶只能靠 legacy 桶证明，不能只冷却 900s。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-missing-weekly-a", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400
	assert until < now + 8 * 86400


def test_missing_weekly_window_with_5h_exhausted_waits_for_weekly():
	"""复现 B：5h 耗尽 + 周桶耗尽（weekly 窗口缺失）时取 7 天，不是只按 5h reset。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-missing-weekly-b", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_missing_window_uses_declared_bucket_window():
	"""单窗口缺失时优先用桶自带的 window 判定缺失窗口的证据。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-declared-window", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": "weekly",
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_missing_window_uses_bucket_reset_match():
	"""缺失窗口没有数值但报了 reset_at 时，用桶 reset 比对归位。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-reset-hint", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
		"weekly": {"reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_unattributable_bucket_is_still_dropped_when_both_windows_have_numbers():
	"""对照：两个窗口都有数值证据时，对不上窗口的脏桶仍被丢弃（不延长冷却）。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-both-numeric", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 3600 <= until < now + 2 * 3600


def test_usage_level_beats_rounded_percentage_for_exhaustion():
	"""usage_percentage 四舍五入到 100 但 usage_level < 1 时不算耗尽。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-rounded-pct", "ts")
	client.usage_info = {
		"current_5h": {
			"remaining_credits": 1,
			"usage_level": 0.996,
			"usage_percentage": 100,
			"reset_at": now + 3600,
		},
	}
	client.quotas = {}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until <= now + 901.0


def test_legacy_reset_hint_is_clamped_to_its_window_length():
	"""两窗口都有数值、5h 缺 reset_at 时，脏桶的 30 天 reset 只算 5 小时。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-clamped-hint", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "usage_percentage": 100},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 5 * 3600 <= until < now + 5 * 3600 + 120


def test_declared_missing_window_wins_over_exact_remaining_collision():
	"""weekly 缺失且桶声明 weekly、reset 撞 5h 时，按 weekly 保守回退而不是 1 小时。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-declared-collision", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "weekly",
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_dirty_legacy_bucket_ignored_when_missing_window_already_has_hint():
	"""缺失窗口已有桶证据时，归不到窗口的脏桶不再把冷却拉长。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-hint-wins", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4-w": {
			"action_id": 4,
			"label": "Gemini Pro [None-4-w]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": "weekly",
		},
		"None-4-junk": {
			"action_id": 4,
			"label": "Gemini Pro [None-4-junk]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 20 * 86400,
			"window": None,
		},
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 7 * 86400 <= until < now + 8 * 86400


def test_legacy_candidate_is_clamped_to_missing_window_length():
	"""单窗口缺失、无 hint 时，脏桶 30 天 reset 只能当 weekly 的 7 天证据。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-legacy-clamp", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert now + 7 * 86400 <= until < now + 8 * 86400


def test_legacy_evidence_kept_when_other_missing_window_has_no_hint():
	"""两窗口都缺失时，一个窗口有 1h hint 不能把另一个窗口的 7d 桶丢掉。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-two-missing", "ts")
	client.usage_info = {}
	client.quotas = {
		"None-4-5h": {
			"action_id": 4,
			"label": "Gemini Pro [None-4-5h]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "current_5h",
		},
		"None-4-w": {
			"action_id": 4,
			"label": "Gemini Pro [None-4-w]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 7 * 86400,
			"window": None,
		},
	}
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400
	assert until < now + 8 * 86400


def test_exhausted_bucket_with_declared_weekly_stays_conservative():
	"""P1-C 的有意取舍：桶 total=600 声明 weekly、weekly 缺失时不追 1h。

	total=600 无法证明它不属于缺失的 weekly（周窗口容量也可能小），按“宁晚放不早放”
	归到 weekly 并等满 7 天，不再因为 5h 用量比例同为 1 就判成 current_5h。
	"""
	from cookie_pool import extract_quota_reset_until, quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-usage-level", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 600,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "weekly",
		}
	}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_declared_weekly_bucket_with_weekly_capacity_is_not_released_at_5h_reset():
	"""复现 A：周桶 total=48384、reset 撞 5h reset，weekly 缺失时不能按 5h 放号。"""
	from cookie_pool import extract_quota_reset_until, quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-declared-weekly-48384", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "weekly",
		}
	}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_near_exhausted_5h_window_does_not_release_declared_weekly_bucket():
	"""复现 B：5h 剩 1（level 0.999）且无 reset_at 时，周桶也不能被 1h 放号。"""
	from cookie_pool import extract_quota_reset_until, quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-near-exhausted", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 1, "usage_level": 0.999},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": 48384,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "weekly",
		}
	}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"
	until = extract_quota_reset_until(client, "pro", now=now)
	assert until >= now + 7 * 86400


def test_both_windows_numeric_keeps_existing_cooldowns():
	"""两窗口都有数值时原有行为不变：脏桶丢弃 900s、5h 耗尽 3602s。"""
	from cookie_pool import extract_quota_reset_until

	now = time.time()
	healthy = _KeeperFakeGeminiClient("psid-both-healthy", "ts")
	healthy.usage_info = {
		"current_5h": {"remaining_credits": 2394, "usage_level": 0.0025, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	healthy.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	assert extract_quota_reset_until(healthy, "pro", now=now) <= now + 901.0

	exhausted = _KeeperFakeGeminiClient("psid-both-5h-exhausted", "ts")
	exhausted.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
		"weekly": {"remaining_credits": 47837, "usage_level": 0.0113, "reset_at": now + 7 * 86400},
	}
	exhausted.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 30 * 86400,
			"window": None,
		}
	}
	until = extract_quota_reset_until(exhausted, "pro", now=now)
	assert now + 3600 <= until < now + 2 * 3600


def test_quota_view_uses_declared_missing_window_over_remaining_collision():
	"""面板与冷却同源：声明 weekly 且 weekly 缺失时，remaining 撞 5h 也标 weekly。"""
	from cookie_pool import quota_view

	now = time.time()
	client = _KeeperFakeGeminiClient("psid-panel-consistent", "ts")
	client.usage_info = {
		"current_5h": {"remaining_credits": 0, "usage_level": 1.0, "reset_at": now + 3600},
	}
	client.quotas = {
		"None-4": {
			"action_id": 4,
			"label": "Gemini Pro [None-4]",
			"remaining": 0,
			"total": None,
			"usage_percentage": 100,
			"reset_time": now + 3600,
			"window": "weekly",
		}
	}
	assert quota_view(client)["buckets"][0]["window"] == "weekly"


def test_pool_sync_respects_standby_removal_and_restore():
	accounts = [
		{"psid": "psid-1", "psidts": "ts-1", "label": "a1", "status": "active", "version": 1},
		{"psid": "psid-2", "psidts": "ts-2", "label": "a2", "status": "active", "version": 1},
	]
	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(lambda m, u, k: _MockResponse(200, {"accounts": list(accounts)})),
	)
	pool = CookiePool(
		[CookieEntry("psid-1", "ts-1", "a1"), CookieEntry("psid-2", "ts-2", "a2")],
		keeper_client=keeper,
		cooldown_wait=0.0,
	)

	async def run():
		await pool.sync_from_keeper()
		# 把 psid-1 设为 standby 后，Keeper 不再返回 psid-1
		accounts[:] = [{"psid": "psid-2", "psidts": "ts-2", "label": "a2", "status": "active", "version": 1}]
		await pool.sync_from_keeper()
		lease = await pool.acquire()
		assert lease.psid == "psid-2"
		lease.release()
		assert pool.slots[0].keeper_excluded is True

		# 恢复出号后，sync_from_keeper 自动放回可调度槽位
		accounts[:] = [
			{"psid": "psid-1", "psidts": "ts-1", "label": "a1", "status": "active", "version": 2},
			{"psid": "psid-2", "psidts": "ts-2", "label": "a2", "status": "active", "version": 1},
		]
		await pool.sync_from_keeper()
		assert pool.slots[0].keeper_excluded is False

	asyncio.run(run())


def test_keeper_bucket_cooldown_and_report_auth_failed(tmp_path, monkeypatch):
	from fastapi.testclient import TestClient
	from cookie_keeper import CookieKeeperService, CookieKeeperStore, ProbeResult, RotateHttpResult, create_app

	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "secret-tok")
	state_file = tmp_path / "keeper_state.json"
	store = CookieKeeperStore(str(state_file))
	store.seed_entry(CookieEntry("psid-1", "ts-1", "acc1"))

	class _FakeTransport:
		def __init__(self):
			self.rotates = 0

		async def post_rotate(self, psid, psidts):
			self.rotates += 1
			return RotateHttpResult(status_code=200, new_psidts=f"ts-rot-{self.rotates}")

		async def probe_app(self, psid, psidts, extras):
			return ProbeResult(authenticated=True, status_code=200)

		async def init(self, *args, **kwargs):
			return None
		async def close(self):
			return None

	transport = _FakeTransport()
	service = CookieKeeperService(store, transport=transport, min_rotate_interval=60.0)
	app = create_app(service=service, enable_background=False)
	client = TestClient(app)
	headers = {"Authorization": "Bearer secret-tok"}

	future_ts = time.time() + 600.0
	resp = client.post(
		"/v1/cookies/psid-1/cooldown",
		headers=headers,
		json={"bucket": "pro", "cooldown_until": future_ts, "reason": "429"},
	)
	assert resp.status_code == 200
	assert resp.json()["bucket_cooldowns"]["pro"] >= future_ts - 1.0

	# 持久化重载后仍在
	reloaded = CookieKeeperStore(str(state_file))
	assert reloaded.get("psid-1").bucket_cooldowns["pro"] >= future_ts - 1.0

	# 立即报修会强刷一次，短时间内重复报修会被节流
	r1 = client.post("/v1/cookies/psid-1/report_auth_failed", headers=headers, json={"reason": "401"})
	assert r1.status_code == 200
	assert r1.json()["action"] == "rotated"
	assert r1.json()["account"]["psidts"] == "ts-rot-1"

	r2 = client.post("/v1/cookies/psid-1/report_auth_failed", headers=headers, json={"reason": "401"})
	assert r2.status_code == 200
	assert r2.json()["action"] == "recent_rotation"
	assert transport.rotates == 1


def test_pool_syncs_and_reports_cooldown_and_auth_failed_with_keeper():
	calls = []
	future_ts = time.time() + 300.0
	accounts = [
		{
			"psid": "psid-1",
			"psidts": "ts-1",
			"label": "a1",
			"status": "active",
			"version": 1,
			"bucket_cooldowns": {"pro": future_ts},
		},
		{"psid": "psid-2", "psidts": "ts-2", "label": "a2", "status": "active", "version": 1},
	]

	def handler(method, url, kwargs):
		calls.append((method, url, kwargs.get("json")))
		if method == "GET" and url.endswith("/v1/cookies"):
			return _MockResponse(200, {"accounts": list(accounts)})
		if url.endswith("/cooldown"):
			return _MockResponse(200, {"bucket_cooldowns": {"flash": future_ts}})
		if url.endswith("/report_auth_failed"):
			return _MockResponse(200, {
				"action": "rotated",
				"account": {"psid": "psid-2", "psidts": "ts-2-fresh", "label": "a2", "status": "active", "version": 2},
			})
		return _MockResponse(404, {})

	keeper = CookieKeeperClient("http://127.0.0.1:18089", http_client_factory=lambda: _FakeAsyncHttp(handler))
	pool = CookiePool(
		[CookieEntry("psid-1", "ts-1", "a1"), CookieEntry("psid-2", "ts-2", "a2")],
		keeper_client=keeper,
		cooldown_wait=0.0,
	)

	async def run():
		await pool.sync_from_keeper()
		assert pool.slots[0].quota_cooldown_until["pro"] >= future_ts - 1.0

		# 上报 429 与 auth_failed 时应异步推给 keeper
		pool.report_failure(pool.slots[1], cookie_pool.UsageLimitExceededError("429"), quota_bucket="flash")
		pool.report_failure(pool.slots[1], cookie_pool.AuthError("401"))
		await asyncio.sleep(0.05)
		assert any(u.endswith("/psid-2/cooldown") for _, u, _ in calls)
		assert any(u.endswith("/psid-2/report_auth_failed") for _, u, _ in calls)
		assert pool.slots[1].entry.psidts == "ts-2-fresh"
		assert pool.slots[1].auth_failed is False

	asyncio.run(run())


def test_5h_reserve_protection_switches_account_and_zeroes_priority():
	import asyncio
	import time
	from datetime import datetime, timezone, timedelta
	import cookie_pool
	from cookie_pool import CookieEntry, CookiePool, SlotState
	from cookie_keeper_client import CookieKeeperClient

	now = time.time()
	future_reset = datetime.fromtimestamp(now + 3600, tz=timezone.utc).isoformat()
	past_reset = datetime.fromtimestamp(now - 1800, tz=timezone.utc).isoformat()
	weekly_reset = datetime.fromtimestamp(now + 86400, tz=timezone.utc).isoformat()

	pushed = []
	def handler(method, url, kwargs):
		pushed.append((method, url, kwargs.get("json")))
		return _MockResponse(200, {"bucket_cooldowns": {"all": now + 3600}})

	keeper = CookieKeeperClient("http://127.0.0.1:18089", http_client_factory=lambda: _FakeAsyncHttp(handler))

	class _Client:
		def __init__(self, usage_info):
			self.usage_info = usage_info
		async def init(self, *args, **kwargs):
			return None
		async def close(self):
			return None

	c1 = _Client({
		"tier": {"label": "PRO"},
		"current_5h": {"remaining_credits": 18, "usage_percentage": 97.0, "reset_at": future_reset},
		"weekly": {"remaining_credits": 9000, "usage_percentage": 10.0, "reset_at": weekly_reset},
	})
	c2 = _Client({
		"tier": {"label": "PRO"},
		"current_5h": {"remaining_credits": 300, "usage_percentage": 50.0, "reset_at": future_reset},
		"weekly": {"remaining_credits": 9000, "usage_percentage": 10.0, "reset_at": weekly_reset},
	})
	c3 = _Client({
		"tier": {"label": "FREE"},
		"current_5h": {"remaining_credits": 0, "usage_percentage": 100.0, "reset_at": past_reset},
		"weekly": {"remaining_credits": 10876, "usage_percentage": 10.0, "reset_at": weekly_reset},
	})
	clients = {"p1": c1, "p2": c2, "p3": c3}

	pool = CookiePool(
		[CookieEntry("p1", "t1", "a1"), CookieEntry("p2", "t2", "a2"), CookieEntry("p3", "t3", "a3")],
		client_factory=lambda psid, *args, **kwargs: clients[psid],
		keeper_client=keeper,
		cooldown_wait=0.0,
		reserve_5h_pct=3.0,
	)

	async def run():
		# 1) 模拟已到保护线与 reset_at 过期但仍 0% 的账号初始化：直接提前停用并置 0 分
		pool.slots[0].client = c1
		pool.slots[2].client = c3
		pool.quota_tracker.on_initialized(pool.slots[0], c1)
		pool.quota_tracker.on_initialized(pool.slots[2], c3)
		await asyncio.sleep(0.05)

		st0, reason0, _ = pool.slots[0].state()
		assert st0 == SlotState.QUOTA_EXHAUSTED and reason0 == "quota_reserve"
		assert pool.slot_priority_score(pool.slots[0]) == 0.0
		# 即使 reset_at 已过期，5h 剩余 0% 也必须给 0.0 分，不再算出 1.12
		assert pool.slot_priority_score(pool.slots[2]) == 0.0
		assert any(u.endswith("/p1/cooldown") for _, u, _ in pushed)

		# 2) 选号必须跳过 p1/p3，直接选中 p2
		lease = await pool.acquire()
		assert lease.psid == "p2"
		lease.release()

		# 3) 并发在途旧请求晚于保护冷却才 succeed() 时，不得误清刚触发的 5h 保护
		pool.slots[1].client = c2
		pool.quota_tracker.on_initialized(pool.slots[1], c2)
		early_lease = await pool.acquire()
		assert early_lease.psid == "p2"
		# 模拟 p2 随后降至 98%（剩 2%）并触发保护冷却
		c2.usage_info["current_5h"]["usage_percentage"] = 98.0
		c2.usage_info["current_5h"]["remaining_credits"] = 12
		pool.slots[1].quota_cache = cookie_pool.quota_view(c2)
		assert pool.quota_tracker.enforce_5h_reserve(pool.slots[1]) is True
		early_lease.succeed()
		st1, reason1, _ = pool.slots[1].state()
		assert st1 == SlotState.QUOTA_EXHAUSTED and reason1 == "quota_reserve"

		# 4) 临近保护线（剩 5% <= 15%）时，刷新间隔自动缩短到 60s
		c2.usage_info["current_5h"]["usage_percentage"] = 95.0
		pool.slots[1].quota_cache = cookie_pool.quota_view(c2)
		assert pool.quota_tracker.effective_sync_interval(pool.slots[1]) == 60.0

		# 5) 热更新阈值：调低到 1% 时仅解除因阈值保护的冷却，真 429 冷却保留
		pool.set_reserve_5h_pct(1.0)
		st1_after, _, _ = pool.slots[1].state()
		assert st1_after == SlotState.READY
		st0_still, _, _ = pool.slots[0].state()  # p1 剩 3% > 1%，也一并解除
		assert st0_still == SlotState.READY
		# 调高到 10% 时立即保护剩余 8% 的 p2
		pool.set_reserve_5h_pct(10.0)
		st1_high, reason1_high, _ = pool.slots[1].state()
		assert st1_high == SlotState.QUOTA_EXHAUSTED and reason1_high == "quota_reserve"

	asyncio.run(run())


def test_admin_api_updates_pool_5h_reserve_pct(monkeypatch, tmp_path):
	from fastapi import FastAPI
	from fastapi.testclient import TestClient
	import admin
	import main
	from cookie_pool import CookieEntry, CookiePool, SlotState

	env_file = tmp_path / ".env"
	env_file.write_text("API_KEY=adm-secret\n", encoding="utf-8")
	monkeypatch.setattr(admin, "ENV_FILE", env_file)
	monkeypatch.setattr(main, "API_KEY", "adm-secret")
	monkeypatch.setattr(main, "POOL_5H_RESERVE_PCT", 3.0)

	pool = CookiePool([CookieEntry("p1", "t1", "a1")], reserve_5h_pct=3.0)
	pool.slots[0].quota_cache = {
		"tier": "PRO",
		"windows": [{"window": "5h", "remaining": 30, "usage_percentage": 95.0, "reset_at": None}],
	}
	monkeypatch.setattr(main, "gemini_pool", pool)

	app = FastAPI()
	app.include_router(admin.router)
	client = TestClient(app)

	login = client.post("/admin/api/login", json={"api_key": "adm-secret"})
	assert login.status_code == 200
	tok = login.json()["token"]
	headers = {"X-Admin-Token": tok}

	st = client.get("/admin/api/status", headers=headers)
	assert st.status_code == 200
	assert st.json()["pool_5h_reserve_pct"] == 3.0

	# 调高到 8%，剩余 5% 的账号立即进保护冷却
	upd = client.post("/admin/api/config", json={"pool_5h_reserve_pct": 8}, headers=headers)
	assert upd.status_code == 200
	assert main.POOL_5H_RESERVE_PCT == 8.0
	assert pool.slots[0].state()[0] == SlotState.QUOTA_EXHAUSTED
	assert 'POOL_5H_RESERVE_PCT="8"' in env_file.read_text(encoding="utf-8")

	# 设为 0 关闭保护，账号恢复
	off = client.post("/admin/api/config", json={"pool_5h_reserve_pct": 0}, headers=headers)
	assert off.status_code == 200
	assert main.POOL_5H_RESERVE_PCT == 0.0
	assert pool.slots[0].state()[0] != SlotState.QUOTA_EXHAUSTED

	# 非法范围拒绝
	bad = client.post("/admin/api/config", json={"pool_5h_reserve_pct": 80}, headers=headers)
	assert bad.status_code == 400


def test_app_html_bootstrap_reuse_and_quota_rpc_dedup():
	import asyncio
	import pa_task_client
	import main

	html = (
		'"d2zJAe":"AIzaAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"'
		'"PI9WOb":"tok-xyz""cfb2h":"boq_1""TuX5cc":"zh-CN""oPEP7c":"u@example.com"'
	)

	class _Session:
		def __init__(self):
			self.cookies = {"__Secure-1PSID": "psid-reuse-test"}
			self.get_calls = 0
		async def get(self, url):
			self.get_calls += 1
			raise AssertionError("should not fetch /app again")

	sess = _Session()
	boot = pa_task_client.seed_page_bootstrap(sess, html)
	assert boot is not None and boot["email"] == "u@example.com"

	async def run():
		api_key, srv_tok = await pa_task_client.page_credentials(sess)
		assert api_key.startswith("AIza") and srv_tok == "tok-xyz"
		assert sess.get_calls == 0

		calls = []
		class _QuotaClient:
			client = sess
			usage_info = None
			async def _fetch_usage_info(self):
				calls.append("usage_info")
				self.usage_info = {"tier": {"label": "PRO"}, "current_5h": {"remaining_credits": 100, "usage_percentage": 10}}
			async def _fetch_quota(self):
				calls.append("quota")

		view = await main._fetch_quota_from_client(_QuotaClient())
		assert calls == ["usage_info"]
		assert view["email"] == "u@example.com"
		assert sess.get_calls == 0

	asyncio.run(run())


def test_init_bootstrap_hook_and_cold_quota_client_reuse(monkeypatch):
	import asyncio
	from types import SimpleNamespace
	import sys
	import gemini_webapi.client
	gat_mod = sys.modules["gemini_webapi.utils.get_access_token"]
	import main
	import pa_task_client

	pa_task_client._INIT_HOOK_INSTALLED = False

	class _FakeSess:
		def __init__(self):
			self.cookies = {"__Secure-1PSID": "psid-hook-test"}
		async def get(self, url):
			raise AssertionError("should not re-fetch /app")

	html = (
		'"d2zJAe":"AIzaBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"'
		'"PI9WOb":"tok-hook""cfb2h":"boq_2""TuX5cc":"zh-CN""oPEP7c":"hook@example.com"'
	)
	fake_sess = _FakeSess()

	def _fake_extract(resp, *a, **kw):
		return ("snl", "boq_2", "sid", "zh-CN", "push")

	async def _fake_gat(*a, **kw):
		payload = gat_mod._extract_payload(SimpleNamespace(text=html))
		return SimpleNamespace(access_token=payload[0], client=fake_sess)

	monkeypatch.setattr(gat_mod, "_extract_payload", _fake_extract)
	monkeypatch.setattr(gat_mod, "get_access_token", _fake_gat)
	assert pa_task_client.install_gemini_init_bootstrap_hook() is True

	async def run_hook():
		init_res = await gat_mod.get_access_token({})
		assert init_res.client is fake_sess
		api_key, srv_tok = await pa_task_client.page_credentials(fake_sess)
		assert api_key.startswith("AIza") and srv_tok == "tok-hook"

	asyncio.run(run_hook())

	# 冷号刷额度后保留健康 client 到 slot，不 close()
	created = []
	class _ColdClient:
		def __init__(self, psid, psidts, proxy=None):
			self.cookies = {}
			self.client = fake_sess
			self.closed = False
			self.timeout = 30.0
			self.watchdog_timeout = 120.0
			self.usage_info = {"tier": {"label": "PRO"}, "current_5h": {"remaining_credits": 200, "usage_percentage": 20}}
			created.append(self)
		async def init(self, **kw):
			return None
		async def _fetch_usage_info(self):
			return None
		async def close(self):
			self.closed = True

	monkeypatch.setattr(main, "GeminiClient", _ColdClient)
	monkeypatch.setattr(main, "drop_sdk_cookie_cache", lambda psid: None)
	pool = CookiePool([CookieEntry("psid-hook-test", "ts-1", "acc_hook")])
	updated = asyncio.run(main.fetch_all_slot_quotas(pool))
	assert updated == 1
	assert len(created) == 1
	assert created[0].closed is False
	assert pool.slots[0].client is created[0]


def test_pool_excludes_restricted_account_until_reenabled():
	# Keeper 判定账号被 Google 限制/停用：网关必须立刻停止向它派活
	remote = {"psidts": "ts-1", "status": "restricted", "version": 2,
			  "last_error": "Google 账号受限/停用：被重定向到 Google 账号限制页"}
	keeper = CookieKeeperClient(
		"http://127.0.0.1:18089",
		http_client_factory=lambda: _FakeAsyncHttp(
			lambda m, u, k: _MockResponse(200, {"accounts": [{"psid": "psid-1", **remote}]})
		),
	)
	pool = CookiePool([CookieEntry("psid-1", "ts-1", "acc1")], keeper_client=keeper, cooldown_wait=0.0)
	before = len(_KeeperFakeGeminiClient.instances)

	with pytest.raises(CookiePoolUnauthenticated):
		asyncio.run(pool.acquire())
	assert len(_KeeperFakeGeminiClient.instances) == before
	state, reason, _ = pool.slots[0].state()
	assert state.value == "auth_failed"
	assert reason == "restricted"

	# 人工解锁后在 Keeper 侧启用，网关同步到 active 才重新出号
	remote.update({"status": "active", "version": 3, "last_error": ""})

	async def recover():
		await pool.sync_from_keeper()
		lease = await pool.acquire()
		try:
			return lease.client
		finally:
			lease.release()

	assert asyncio.run(recover()).psid == "psid-1"


def test_unauthenticated_probe_success_resets_account_status_to_available():
	pool = CookiePool([CookieEntry("psid-1", "ts-1", "acc1")])

	class _Client:
		account_status = type("S", (), {"name": "UNAUTHENTICATED"})()

		async def _fetch_quota(self):
			return None

	client = _Client()
	assert asyncio.run(pool._session_dead(client)) is False
	assert client.account_status.name == "AVAILABLE"


def test_pool_init_timeout_detects_restriction_and_reports_to_keeper():
	calls = []
	remote = {"psid": "psid-1", "psidts": "ts-1", "label": "a1", "status": "active", "version": 1}

	def handler(method, url, kwargs):
		calls.append((method, url, kwargs.get("json")))
		if method == "GET" and url.endswith("/v1/cookies"):
			return _MockResponse(200, {"accounts": [dict(remote)]})
		if url.endswith("/report_restricted"):
			remote.update({"status": "restricted", "version": 2, "last_error": "Google 账号受限/停用"})
			return _MockResponse(200, {
				"action": "restricted",
				"account": dict(remote),
			})
		return _MockResponse(404, {})

	class _TimeoutClient:
		def __init__(self, psid, psidts, proxy=None):
			self.cookies = {}

		async def init(self, **kw):
			raise TimeoutError("client.init 超过 90s 未完成")

		async def close(self):
			return None

	keeper = CookieKeeperClient("http://127.0.0.1:18089", http_client_factory=lambda: _FakeAsyncHttp(handler))
	pool = CookiePool([CookieEntry("psid-1", "ts-1", "a1")], keeper_client=keeper, client_factory=_TimeoutClient, cooldown_wait=0.0)

	async def _probe(slot, psidts):
		return "被重定向到 Google 账号限制页（疑似停用/受限）"

	pool._restriction_probe = _probe

	async def run():
		with pytest.raises(CookiePoolUnauthenticated):
			await pool.acquire()
		await asyncio.sleep(0.05)

	asyncio.run(run())
	assert any(u.endswith("/psid-1/report_restricted") for _, u, _ in calls)
	assert pool.slots[0].keeper_status == "restricted"
	assert pool.slots[0].auth_failed is True


def test_slot_apply_keeper_account_blocks_stale_version_rollback():
	from cookie_keeper_client import KeeperAccount
	from cookie_pool import ClientSlot

	slot = ClientSlot(CookieEntry("psid-1", "ts-1", "a1"), 0)
	slot.apply_keeper_account(KeeperAccount(psid="psid-1", psidts="ts-2", status="restricted", version=5, last_error="受限"))
	assert slot.is_restricted() is True
	assert slot.is_probe_eligible() is False

	# 低版本或同版本 active 快照不得回滚 restricted
	changed, _, _ = slot.apply_keeper_account(KeeperAccount(psid="psid-1", psidts="ts-1", status="active", version=4))
	assert changed is False
	assert slot.is_restricted() is True
	assert slot.auth_failed is True

	changed_eq, _, _ = slot.apply_keeper_account(KeeperAccount(psid="psid-1", psidts="ts-2", status="active", version=5))
	assert changed_eq is False
	assert slot.is_restricted() is True

	# 严格更高版本（人工启用后 version 递增）才可恢复
	slot.apply_keeper_account(KeeperAccount(psid="psid-1", psidts="ts-2", status="active", version=6))
	assert slot.is_restricted() is False
	assert slot.auth_failed is False
	assert slot.is_probe_eligible() is True


def test_fetch_all_slot_quotas_skips_restricted_and_excluded_slots(monkeypatch):
	import main as gw_main

	pool = CookiePool([
		CookieEntry("psid-ok", "ts-1", "ok"),
		CookieEntry("psid-res", "ts-2", "res"),
		CookieEntry("psid-auth", "ts-3", "auth"),
		CookieEntry("psid-std", "ts-4", "std"),
	])
	pool.slots[1].mark_restricted("Google 账号受限")
	pool.slots[2].keeper_status = "auth_failed"
	pool.slots[2].auth_failed = True
	pool.slots[3].keeper_excluded = True

	probed = []

	async def _fake_fetch(psid, psidts, extras=None):
		probed.append(psid)
		return {"tier": "Free", "windows": []}

	monkeypatch.setattr(gw_main, "_fetch_quota_for_credentials", _fake_fetch)
	ok_count = asyncio.run(gw_main.fetch_all_slot_quotas(pool))
	assert ok_count == 1
	assert probed == ["psid-ok"]


@pytest.mark.parametrize("earliest_window", ["current_5h", "weekly"])
def test_quota_reset_timer_refreshes_both_windows_and_rearms(earliest_window, monkeypatch):
	monkeypatch.setattr(cookie_pool, "QUOTA_RESET_REFRESH_GRACE_SECONDS", 0.0)
	pool = CookiePool([CookieEntry("psid-reset", "ts", "reset")])
	slot = pool.slots[0]
	now = time.time()
	five_hour_reset = now + (30.0 if earliest_window == "weekly" else 0.03)
	weekly_reset = now + (0.03 if earliest_window == "weekly" else 30.0)

	class _QuotaClient:
		def __init__(self):
			self.usage_info = {
				"current_5h": {"remaining_credits": 3, "usage_percentage": 97, "reset_at": five_hour_reset},
				"weekly": {"remaining_credits": 92, "usage_percentage": 8, "reset_at": weekly_reset},
			}
			self.quotas = {}
			self.calls = 0
			self.fetched = asyncio.Event()

		async def _fetch_usage_info(self):
			self.calls += 1
			self.usage_info = {
				"current_5h": {"remaining_credits": 100, "usage_percentage": 0, "reset_at": time.time() + 3600},
				"weekly": {"remaining_credits": 200, "usage_percentage": 0, "reset_at": time.time() + 7200},
			}
			self.fetched.set()

	client = _QuotaClient()
	slot.client = client
	slot.quota_cache = cookie_pool.quota_view(client)
	tracker = pool.quota_tracker

	async def run():
		tracker.on_initialized(slot, client)
		assert slot._quota_reset_at == min(five_hour_reset, weekly_reset)
		await asyncio.sleep(0.05)
		await asyncio.wait_for(client.fetched.wait(), timeout=1.0)
		assert client.calls == 1
		assert slot.quota_cache["windows"][0]["remaining"] == 100
		assert slot.quota_cache["windows"][1]["remaining"] == 200
		assert slot._quota_reset_at > time.time()
		assert slot._quota_reset_at < time.time() + 4000
		tracker.cancel_all([slot])

	asyncio.run(run())


def test_quota_reset_timer_skips_restricted_account(monkeypatch):
	monkeypatch.setattr(cookie_pool, "QUOTA_RESET_REFRESH_GRACE_SECONDS", 0.0)
	pool = CookiePool([CookieEntry("psid-restricted", "ts", "restricted")])
	slot = pool.slots[0]
	now = time.time()

	class _QuotaClient:
		calls = 0
		usage_info = {"current_5h": {"remaining_credits": 3, "reset_at": now + 0.02}}
		quotas = {}

		async def _fetch_usage_info(self):
			self.calls += 1

	client = _QuotaClient()
	slot.client = client
	slot.quota_cache = cookie_pool.quota_view(client)
	tracker = pool.quota_tracker

	async def run():
		tracker.schedule_reset_refresh(slot)
		handle = slot._quota_reset_handle
		assert handle is not None
		slot.mark_restricted("restricted by keeper")
		tracker.schedule_reset_refresh(slot)
		assert slot._quota_reset_handle is None
		await asyncio.sleep(0.05)
		assert client.calls == 0
		tracker.cancel_all([slot])

	asyncio.run(run())


def test_quota_reset_timer_does_not_retry_failed_fetch(monkeypatch):
	monkeypatch.setattr(cookie_pool, "QUOTA_RESET_REFRESH_GRACE_SECONDS", 0.0)
	pool = CookiePool([CookieEntry("psid-failed-reset", "ts", "failed")])
	slot = pool.slots[0]
	now = time.time()

	class _QuotaClient:
		def __init__(self):
			self.usage_info = {"current_5h": {"remaining_credits": 3, "reset_at": now + 0.02}}
			self.quotas = {}
			self.calls = 0
			self.fetched = asyncio.Event()

		async def _fetch_usage_info(self):
			self.calls += 1
			self.fetched.set()
			raise RuntimeError("simulated quota fetch failure")

	client = _QuotaClient()
	slot.client = client
	slot.quota_cache = cookie_pool.quota_view(client)
	tracker = pool.quota_tracker

	async def run():
		tracker.schedule_reset_refresh(slot)
		assert slot._quota_reset_handle is not None
		await asyncio.wait_for(client.fetched.wait(), timeout=1.0)
		await asyncio.sleep(0)
		assert client.calls == 1
		assert slot._quota_reset_handle is None
		tracker.cancel_all([slot])

	asyncio.run(run())
