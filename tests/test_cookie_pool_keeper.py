"""网关对接 Cookie Keeper：禁 SDK 轮换、清旧缓存、本地兜底与自管活跃心跳。"""

import asyncio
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

	# 关闭开关后：放开限制，排在前面的 pro-1 也能承接
	monkeypatch.setattr(main, "HYDROGEN_FREE_ONLY", False)
	assert main.model_requires_free(h_spec) is False
	assert asyncio.run(pick_once(requires_free=False)) == "pro-1"
	# 4 Hydrogen Task 免费号与付费号均可承接（不因 HYDROGEN_FREE_ONLY 排除付费号）
	assert asyncio.run(pick_once(requires_paid=main.model_requires_paid(h_task), requires_free=main.model_requires_free(h_task))) == "free-1"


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
