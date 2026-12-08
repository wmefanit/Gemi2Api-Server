"""Cookie Keeper 独立服务单元测试（离线，不访问网络）。"""

import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi.testclient import TestClient

import cookie_keeper
from cookie_keeper import (
	CookieKeeperService,
	CookieKeeperStore,
	ProbeResult,
	RotateHttpResult,
	create_app,
)
from cookie_pool import CookieEntry


@pytest.fixture(autouse=True)
def _isolate_alert_log(tmp_path, monkeypatch):
	# 告警默认写到 secrets/cookie_alerts.log，测试必须改写路径，否则污染真实告警记录
	monkeypatch.setenv("COOKIE_ALERT_LOG", str(tmp_path / "alerts.log"))
	monkeypatch.setenv("COOKIE_ALERT_WEBHOOK", "")


class _FakeTransport:
	def __init__(self):
		self.rotate_calls = []
		self.probe_calls = []
		self.rotate_results = []
		self.probe_results = []

	async def post_rotate(self, psid: str, psidts: str) -> RotateHttpResult:
		# 验证绝不混入 extra_cookies，只传 psid 与 psidts
		self.rotate_calls.append((psid, psidts))
		if self.rotate_results:
			return self.rotate_results.pop(0)
		return RotateHttpResult(status_code=200, new_psidts="ts-rotated")

	async def probe_app(self, psid: str, psidts: str, extras: dict) -> ProbeResult:
		self.probe_calls.append((psid, psidts, dict(extras)))
		if self.probe_results:
			return self.probe_results.pop(0)
		return ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)

	async def close(self) -> None:
		return None


def test_store_presists_rotated_psidts_and_seed_override_rules(tmp_path):
	state_file = tmp_path / "state.json"
	store = CookieKeeperStore(str(state_file))
	store.seed_entry(CookieEntry("psid-1", "ts-seed-1", "acc1"), extras={"OSID": "osid-1"})
	store.record_rotation_success("psid-1", "ts-rotated-2", now=1000.0)

	# 重启恢复：环境变量里的配置还是旧 ts-seed-1，不能覆盖磁盘轮换出的 ts-rotated-2
	reloaded = CookieKeeperStore(str(state_file))
	rec = reloaded.seed_entry(CookieEntry("psid-1", "ts-seed-1", "acc1"), extras={"OSID": "osid-1"})
	assert rec.psidts == "ts-rotated-2"
	assert rec.extras == {"OSID": "osid-1"}

	# 人工改了配置里的新 Cookie：必须以新配置覆盖并恢复激活
	reloaded.record_auth_failed("psid-1", "expired", now=1100.0)
	overridden = reloaded.seed_entry(CookieEntry("psid-1", "ts-manual-3", "acc1"))
	assert overridden.psidts == "ts-manual-3"
	assert overridden.seed_psidts == "ts-manual-3"
	assert overridden.status == "active"


def test_rotate_429_backoff_and_never_marks_auth_failed(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"OSID": "osid-1"}, label="a")
	transport = _FakeTransport()
	transport.rotate_results = [
		RotateHttpResult(status_code=429, retry_after=180.0),
		RotateHttpResult(status_code=429, retry_after=None),
	]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], min_rotate_interval=60.0)

	res1 = asyncio.run(svc.rotate_account("psid-1"))
	assert res1["action"] == "rate_limited"
	rec1 = store.get("psid-1")
	assert rec1.status == "cooldown"
	assert rec1.consecutive_429 == 1
	assert rec1.cooldown_until == 1180.0

	# 退避期间不打上游
	skipped = asyncio.run(svc.rotate_account("psid-1"))
	assert skipped["action"] == "skipped"
	assert skipped["reason"] == "cooldown"
	assert len(transport.rotate_calls) == 1

	# 退避期满后再次 429（无 Retry-After）走指数退避（consecutive_429=1 -> 120s）
	now[0] = 1181.0
	res2 = asyncio.run(svc.rotate_account("psid-1"))
	assert res2["action"] == "rate_limited"
	assert store.get("psid-1").cooldown_until == 1181.0 + 120.0


def test_rotate_401_probes_app_before_declaring_auth_failed(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"SID": "sid-1"}, label="a")
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], rotate_interval=600.0, confirm_probe_attempts=1)

	# 情形 1：RotateCookies 401，但 /app 仍有 SNlM0e -> 不判死号
	transport.rotate_results = [RotateHttpResult(status_code=401)]
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)]
	r1 = asyncio.run(svc.rotate_account("psid-1"))
	assert r1["action"] == "rotate_rejected_session_alive"
	assert store.get("psid-1").status == "cooldown"

	# 情形 2：RotateCookies 401 且 /app 复核网络错误 -> 不判死号
	now[0] = 2000.0
	transport.rotate_results = [RotateHttpResult(status_code=401)]
	transport.probe_results = [ProbeResult(error=RuntimeError("proxy reset"))]
	r2 = asyncio.run(svc.rotate_account("psid-1"))
	assert r2["action"] == "cooldown"
	assert store.get("psid-1").status == "cooldown"

	# 情形 3：RotateCookies 401 且 /app 跳转登录页 -> 确认失效并提示缺 OSID
	now[0] = 3000.0
	transport.rotate_results = [RotateHttpResult(status_code=401)]
	transport.probe_results = [
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="被重定向到登录页")
	]
	r3 = asyncio.run(svc.rotate_account("psid-1"))
	assert r3["action"] == "auth_failed"
	rec = store.get("psid-1")
	assert rec.status == "auth_failed"
	assert "OSID" in rec.last_error


def test_rotate_rate_guard_and_force(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1")
	transport = _FakeTransport()
	transport.rotate_results = [
		RotateHttpResult(status_code=200, new_psidts="ts-2"),
		RotateHttpResult(status_code=200, new_psidts="ts-3"),
	]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], min_rotate_interval=60.0)

	r1 = asyncio.run(svc.rotate_account("psid-1"))
	assert r1["action"] == "rotated"
	now[0] = 1010.0
	r2 = asyncio.run(svc.rotate_account("psid-1"))
	assert r2["action"] == "skipped" and r2["reason"] == "too_frequent"
	r3 = asyncio.run(svc.rotate_account("psid-1", force=True))
	assert r3["action"] == "rotated"
	assert store.get("psid-1").psidts == "ts-3"


def test_rotate_200_without_new_value_probes_login_state(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"SID": "sid-1"}, label="a")
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], rotate_interval=600.0, confirm_probe_attempts=1)

	# 200 但没下发新值 + 探活确认已掉线 -> 必须判死号，不能显示"轮换正常"
	transport.rotate_results = [RotateHttpResult(status_code=200, new_psidts="ts-1")]
	transport.probe_results = [
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="被重定向到登录页")
	]
	r1 = asyncio.run(svc.rotate_account("psid-1"))
	assert r1["action"] == "auth_failed"
	rec = store.get("psid-1")
	assert rec.status == "auth_failed"
	assert "OSID" in rec.last_error

	# 200 未变化但探活仍有效 -> 保留账号可用
	now[0] = 5000.0
	store.upsert(psid="psid-2", psidts="ts-2")
	transport.rotate_results = [RotateHttpResult(status_code=200, new_psidts="ts-2")]
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)]
	r2 = asyncio.run(svc.rotate_account("psid-2"))
	assert r2["action"] == "unchanged"
	assert store.get("psid-2").status == "active"


def test_http_api_auth_crud_and_extension_sync(tmp_path, monkeypatch):
	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "secret-token")
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport)
	app = create_app(svc, enable_background=False, seed_on_startup=False)

	with TestClient(app) as client:
		# /health 公开且不泄露明文 cookie
		h = client.get("/health")
		assert h.status_code == 200
		assert "ts-" not in json.dumps(h.json())

		# 未带 token 拒绝
		assert client.get("/v1/cookies").status_code == 401

		headers = {"Authorization": "Bearer secret-token"}
		# 整段 cookie_raw 导入
		res = client.post(
			"/v1/cookies",
			headers=headers,
			json={
				"cookie_raw": "__Secure-1PSID=psid-raw; __Secure-1PSIDTS=ts-raw; OSID=osid-raw; SID=sid-raw",
				"label": "main",
			},
		)
		assert res.status_code == 200

		listed = client.get("/v1/cookies", headers=headers).json()["accounts"]
		assert len(listed) == 1
		assert listed[0]["psid"] == "psid-raw"
		assert listed[0]["psidts"] == "ts-raw"
		assert listed[0]["extras"] == {"OSID": "osid-raw", "SID": "sid-raw"}

		# 浏览器扩展同步：过滤非 Google 域，更新 1PSIDTS 与 extras
		sync_res = client.post(
			"/v1/cookies/sync",
			headers=headers,
			json={
				"cookies": [
					{"name": "__Secure-1PSID", "value": "psid-raw", "domain": ".google.com"},
					{"name": "__Secure-1PSIDTS", "value": "ts-ext", "domain": ".google.com"},
					{"name": "OSID", "value": "osid-ext", "domain": "gemini.google.com"},
					{"name": "EVIL", "value": "x", "domain": "example.com"},
				]
			},
		)
		assert sync_res.status_code == 200
		acc = client.get("/v1/cookies/psid-raw", headers=headers).json()
		assert acc["psidts"] == "ts-ext"
		assert acc["extras"]["OSID"] == "osid-ext"
		assert "EVIL" not in acc["extras"]

		# 手动轮换一次
		rot = client.post("/v1/cookies/psid-raw/rotate", headers=headers)
		assert rot.status_code == 200
		assert rot.json()["action"] == "rotated"
		assert client.get("/v1/cookies/psid-raw", headers=headers).json()["psidts"] == "ts-rotated"
		assert cookie_keeper.mask_secret("psid-raw")
		assert client.delete("/v1/cookies/psid-raw", headers=headers).status_code == 200


def test_tier_normalization_and_endpoint(tmp_path, monkeypatch):
	from cookie_keeper import normalize_tier

	assert normalize_tier("Google AI Pro") == "paid"
	assert normalize_tier("ULTRA") == "paid"
	assert normalize_tier("Free") == "free"
	assert normalize_tier("") == "unknown"
	assert normalize_tier("mystery") == "unknown"

	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "t")
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", tier_label="Google AI Pro")
	assert store.get("psid-1").tier == "paid"

	app = create_app(CookieKeeperService(store, _FakeTransport()), enable_background=False, seed_on_startup=False)
	with TestClient(app) as client:
		headers = {"Authorization": "Bearer t"}
		assert client.get("/v1/cookies/psid-1", headers=headers).json()["tier"] == "paid"
		assert client.post("/v1/cookies/psid-1/tier", headers=headers, json={"tier_label": "Free"}).json()["tier"] == "free"
		# 只改档位事实，不能把已判死的账号顺带救活
		store.record_auth_failed("psid-1", "expired")
		client.post("/v1/cookies/psid-1/tier", headers=headers, json={"tier_label": "Google AI Pro"})
		assert store.get("psid-1").status == "auth_failed"
		assert client.post("/v1/cookies/missing/tier", headers=headers, json={"tier_label": "Free"}).status_code == 404


def test_health_reports_tier_for_multiple_accounts(tmp_path, monkeypatch):
	"""回归：list_accounts 曾手写字段漏掉 tier，面板档位永远显示 unknown。"""
	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "t")
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="p1", psidts="t1", tier_label="Google AI Pro")
	store.upsert(psid="p2", psidts="t2", tier_label="Free")
	app = create_app(CookieKeeperService(store, _FakeTransport()), enable_background=False, seed_on_startup=False)
	with TestClient(app) as client:
		accounts = client.get("/health").json()["accounts"]
	tiers = sorted(a["tier"] for a in accounts)
	assert tiers == ["free", "paid"]


def test_rotation_refreshes_rts_family(tmp_path):
	"""只更新 1PSIDTS 会让 RTS 停留在旧值，过期后上游不再下发新值、会话最终被判死。"""
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(
		psid="psid-1",
		psidts="ts-1",
		extras={
			"__Secure-1PSIDTS": "ts-1",
			"__Secure-3PSIDTS": "ts-1",
			"__Secure-1PSIDRTS": "ts-1",
			"__Secure-3PSIDRTS": "ts-1",
			"OSID": "osid-1",
		},
	)
	transport = _FakeTransport()
	transport.rotate_results = [RotateHttpResult(status_code=200, new_psidts="ts-2")]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], rotate_interval=600.0)
	assert asyncio.run(svc.rotate_account("psid-1"))["action"] == "rotated"

	rec = store.get("psid-1")
	assert rec.psidts == "ts-2"
	# __Secure-1PSIDTS 本身由 psidts 字段承载，extras 里只保留同族其余三个
	for key in ("__Secure-3PSIDTS", "__Secure-1PSIDRTS", "__Secure-3PSIDRTS"):
		assert rec.extras[key] == "ts-2", key
	assert rec.extras["OSID"] == "osid-1"
	assert rec.unchanged_streak == 0


def test_unchanged_streak_counts_until_new_value(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"__Secure-1PSIDRTS": "ts-1"})
	transport = _FakeTransport()
	transport.rotate_results = [
		RotateHttpResult(status_code=200, new_psidts="ts-1"),
		RotateHttpResult(status_code=200, new_psidts="ts-1"),
	]
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)] * 2
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], min_rotate_interval=60.0)
	assert asyncio.run(svc.rotate_account("psid-1"))["action"] == "unchanged"
	now[0] = 5000.0
	assert asyncio.run(svc.rotate_account("psid-1"))["action"] == "unchanged"
	assert store.get("psid-1").unchanged_streak == 2
	assert store.get("psid-1").status == "active"


def test_auth_failed_account_is_rechecked_and_recovers(tmp_path):
	"""回归：auth_failed 曾是单向状态，误判后永远不再探测，账号只能人工重导。"""
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", label="a")
	store.record_auth_failed("psid-1", "older misjudgement", now=900.0)

	transport = _FakeTransport()
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], recheck_interval=1800.0)

	# 未到复核间隔：不去打扰上游
	assert asyncio.run(svc.tick_once()) == []
	assert store.get("psid-1").status == "auth_failed"

	now[0] = 900.0 + 1801
	results = asyncio.run(svc.tick_once())
	assert results and results[0]["action"] == "recovered"
	assert store.get("psid-1").status == "active"


def test_recheck_keeps_status_when_probe_inconclusive(tmp_path, monkeypatch):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1")
	store.record_auth_failed("psid-1", "misjudged", now=100.0)
	transport = _FakeTransport()
	# 探活拿到的是风控/同意页：既没 SNlM0e 也没跳登录
	transport.probe_results = [ProbeResult(status_code=200, authenticated=False, has_snlm0e=False, detail="HTTP 200")]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], recheck_interval=60.0)
	res = asyncio.run(svc.recheck_account("psid-1"))
	assert res["action"] == "unknown"
	assert store.get("psid-1").status == "auth_failed"
	assert store.get("psid-1").last_checked_at == 1000.0
	# 下一个 15s tick 不应重复刷 /app，必须等到阶梯间隔之后
	now[0] = 1015.0
	assert asyncio.run(svc.tick_once()) == []


def test_disable_and_recovery_alert_once(tmp_path, monkeypatch):
	alert_log = tmp_path / "alerts.log"
	monkeypatch.setenv("COOKIE_ALERT_LOG", str(alert_log))
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", label="acc")
	store.record_auth_failed("psid-1", "misjudged", now=100.0)
	transport = _FakeTransport()
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True)]
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], recheck_interval=60.0)
	asyncio.run(svc.recheck_account("psid-1"))
	text = alert_log.read_text(encoding="utf-8")
	assert "已恢复" in text


def test_tick_once_staggers_accounts_and_locks_single_jitter_draw(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-alpha", psidts="ts-a", label="a")
	store.upsert(psid="psid-beta", psidts="ts-b", label="b")
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0])
	assert svc.rotate_interval == 570.0
	assert svc.jitter_seconds == 90.0

	# 首次巡检：两号应有不同相位，不会在 t=1000 同秒齐发
	first_tick = asyncio.run(svc.tick_once())
	assert first_tick == []
	due_a = svc._next_rotate_at["psid-alpha"]
	due_b = svc._next_rotate_at["psid-beta"]
	assert due_a != due_b
	assert 1000.0 <= due_a <= 1300.0
	assert 1000.0 <= due_b <= 1300.0

	# 推进到较早账号到期前 1 秒：不重抽抖动，不应提前触发
	earlier_psid, earlier_due = ("psid-alpha", due_a) if due_a < due_b else ("psid-beta", due_b)
	later_due = max(due_a, due_b)
	now[0] = earlier_due - 1.0
	assert asyncio.run(svc.tick_once()) == []
	assert svc._next_rotate_at[earlier_psid] == earlier_due

	# 到点只触发先到期的那个，并重新抽签下一次 8~11 分钟间隔
	now[0] = earlier_due
	r_early = asyncio.run(svc.tick_once())
	assert len(r_early) == 1
	assert r_early[0]["action"] == "rotated"
	next_due = svc._next_rotate_at[earlier_psid]
	assert earlier_due + 480.0 <= next_due <= earlier_due + 660.0

	# 另一个号在它自己的到期时间才触发
	now[0] = later_due
	r_late = asyncio.run(svc.tick_once())
	assert len(r_late) == 1
	assert len(transport.rotate_calls) == 2


def test_standby_account_rotates_but_is_hidden_from_default_gateway_poll(tmp_path, monkeypatch):
	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "t")
	now = [1000.0]
	state_file = tmp_path / "state.json"
	store = CookieKeeperStore(str(state_file))
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], jitter_seconds=0.0)
	app = create_app(svc, enable_background=False, seed_on_startup=False)

	with TestClient(app) as client:
		headers = {"Authorization": "Bearer t"}
		assert client.post("/v1/cookies", headers=headers, json={"psid": "p-active", "psidts": "t1"}).status_code == 200
		assert client.post("/v1/cookies", headers=headers, json={"psid": "p-idle", "psidts": "t2", "standby": True}).status_code == 200

		# 默认 /v1/cookies 只返回非 standby 账号（网关不取走）
		gateway_list = client.get("/v1/cookies", headers=headers).json()["accounts"]
		assert [a["psid"] for a in gateway_list] == ["p-active"]

		# include_standby=true 与 /health 能看到全部
		all_list = client.get("/v1/cookies?include_standby=true", headers=headers).json()["accounts"]
		assert {a["psid"] for a in all_list} == {"p-active", "p-idle"}
		health = client.get("/health").json()
		assert health["total"] == 2
		assert health["standby"] == 1

		# 后台巡检照样给 standby 账号续期
		rotated = asyncio.run(svc.tick_once())
		assert {r["psid_masked"] for r in rotated} == {cookie_keeper.mask_secret("p-active"), cookie_keeper.mask_secret("p-idle")}

		# 运行中可随时切换回正式出号，也持久化到磁盘
		assert client.post("/v1/cookies/p-idle/standby", headers=headers, json={"standby": False}).json()["standby"] is False
		assert len(client.get("/v1/cookies", headers=headers).json()["accounts"]) == 2
		assert client.post("/v1/cookies/p-idle/standby", headers=headers, json={"standby": True}).json()["standby"] is True

	reloaded = CookieKeeperStore(str(state_file))
	assert reloaded.get("p-idle").standby is True
	assert reloaded.get("p-active").standby is False


def test_confirm_probe_retries_before_auth_failed_and_stepped_recheck(tmp_path, monkeypatch):
	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "t")
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", label="acc")
	transport = _FakeTransport()
	async def _no_sleep(_sec):
		return None
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], sleep_fn=_no_sleep, confirm_probe_attempts=3, confirm_probe_delay=1.0)

	# 第 1 次探活失败，第 2 次成功：不应误判 auth_failed
	transport.rotate_results = [RotateHttpResult(status_code=401)]
	transport.probe_results = [
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="闪断"),
		ProbeResult(status_code=200, authenticated=True, has_snlm0e=True),
	]
	r1 = asyncio.run(svc.rotate_account("psid-1"))
	assert r1["action"] == "rotate_rejected_session_alive"
	assert store.get("psid-1").status == "active" or store.get("psid-1").status == "cooldown"

	# 连续 3 次探活都失败才标 auth_failed
	now[0] = 2000.0
	transport.rotate_results = [RotateHttpResult(status_code=401)]
	transport.probe_results = [
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="未登录"),
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="未登录"),
		ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="未登录"),
	]
	r2 = asyncio.run(svc.rotate_account("psid-1"))
	assert r2["action"] == "auth_failed"
	assert store.get("psid-1").status == "auth_failed"

	# 阶梯复核：120s -> 300s
	now[0] = 2119.0
	assert asyncio.run(svc.tick_once()) == []
	now[0] = 2120.0
	transport.probe_results = [ProbeResult(status_code=200, authenticated=False, redirected_login=True, detail="仍未登录")]
	rec_res = asyncio.run(svc.tick_once())
	assert len(rec_res) == 1 and rec_res[0]["action"] == "auth_failed"
	now[0] = 2120.0 + 299.0
	assert asyncio.run(svc.tick_once()) == []

	# 面板首页与手动 /recheck 接口可用
	app = create_app(svc, enable_background=False, seed_on_startup=False)
	with TestClient(app) as client:
		page = client.get("/")
		assert page.status_code == 200
		assert "Cookie Keeper 账号状态面板" in page.text
		assert "act(''" not in page.text
		assert "confirm('确定删除？')" not in page.text or "confirm(\\'确定删除？\\')" in page.text
		transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True, email="alice@gmail.com")]
		recheck = client.post("/v1/cookies/psid-1/recheck", headers={"Authorization": "Bearer t"})
		assert recheck.status_code == 200
		assert recheck.json()["action"] == "recovered"
		assert recheck.json()["account"]["email_masked"] == "a***@gmail.com"
		lbl = client.post("/v1/cookies/psid-1/label", headers={"Authorization": "Bearer t"}, json={"label": "alice-pro"})
		assert lbl.status_code == 200
		assert lbl.json()["label"] == "alice-pro"
		sb = client.post("/v1/cookies/psid-1/standby", headers={"Authorization": "Bearer t"}, json={"standby": True})
		assert sb.status_code == 200
		assert sb.json()["standby"] is True
		h = client.get("/health").json()
		assert h["standby"] == 1
		assert h["accounts"][0]["email_masked"] == "a***@gmail.com"


def test_split_cookie_bundle_supports_netscape_json_tsv_and_header():
	from cookie_pool import split_cookie_bundle

	netscape = "\n".join([
		"# Netscape HTTP Cookie File",
		"# This is a generated file!",
		"",
		".google.com\tTRUE\t/\tFALSE\t1829163226\tSID\tsid-val",
		"#HttpOnly_.google.com\tTRUE\t/\tTRUE\t1829163226\t__Secure-1PSID\tpsid-1",
		".google.com\tTRUE\t/\tTRUE\t1829163226\t__Secure-3PSID\tpsid-3",
		"gemini.google.com\tFALSE\t/\tTRUE\t1830957222\tOSID\tosid-val",
		"gemini.google.com\tFALSE\t/\tTRUE\t1830957222\t__Secure-OSID\tsec-osid-val",
		"gemini.google.com\tFALSE\t/\tTRUE\t1797261224\tCOMPASS\tgwus-pd=CjYACWuJV6",
		".example.com\tTRUE\t/\tFALSE\t1829163226\tEVIL\tignore-me",
		".google.com\tTRUE\t/\tTRUE\t1827933869\t__Secure-1PSIDTS\tts-1",
		".google.com\tTRUE\t/\tTRUE\t1827933869\t__Secure-3PSIDTS\tts-3",
	])
	psid, psidts, extras = split_cookie_bundle(netscape)
	assert psid == "psid-1"
	assert psidts == "ts-1"
	assert extras["SID"] == "sid-val"
	assert extras["OSID"] == "osid-val"
	assert extras["__Secure-OSID"] == "sec-osid-val"
	assert extras["COMPASS"] == "gwus-pd=CjYACWuJV6"
	assert extras["__Secure-3PSID"] == "psid-3"
	assert extras["__Secure-3PSIDTS"] == "ts-3"
	assert "EVIL" not in extras

	json_export = json.dumps([
		{"name": "__Secure-3PSID", "value": "psid-3", "domain": ".google.com"},
		{"name": "__Secure-1PSID", "value": "psid-1", "domain": ".google.com"},
		{"name": "__Secure-1PSIDTS", "value": "ts-1", "domain": ".google.com"},
		{"name": "OSID", "value": "osid-json", "domain": "gemini.google.com"},
		{"name": "OTHER", "value": "x", "domain": "evil.com"},
	])
	psid, psidts, extras = split_cookie_bundle(json_export)
	assert psid == "psid-1"
	assert psidts == "ts-1"
	assert extras["OSID"] == "osid-json"
	assert "OTHER" not in extras

	tsv = "\n".join([
		"__Secure-1PSID\tpsid-tsv\t.google.com\t/",
		"__Secure-1PSIDTS\tts-tsv\t.google.com\t/",
		"SAPISID\tsapi-tsv\t.google.com\t/",
	])
	psid, psidts, extras = split_cookie_bundle(tsv)
	assert (psid, psidts, extras) == ("psid-tsv", "ts-tsv", {"SAPISID": "sapi-tsv"})

	header = "Cookie: __Secure-1PSID=psid-hdr; COMPASS=gwus-pd=abc; __Secure-1PSIDTS=ts-hdr; OSID=osid-hdr"
	psid, psidts, extras = split_cookie_bundle(header)
	assert psid == "psid-hdr"
	assert psidts == "ts-hdr"
	assert extras == {"COMPASS": "gwus-pd=abc", "OSID": "osid-hdr"}


def test_upsert_cookie_only_touches_target_slot():
	from cookie_pool import CookieEntry, CookiePool

	created = []

	class _FakeClient:
		def __init__(self, psid, psidts, proxy=None):
			self.psid = psid
			self.psidts = psidts
			self.cookies = {}
			self.closed = False
			self._running = True
			self._auto_refresh = False
			created.append(self)

		async def init(self, timeout=None, auto_refresh=False):
			return None

		async def close(self):
			self.closed = True

	pool = CookiePool(
		[CookieEntry("psid-a", "ts-a", "acc_a"), CookieEntry("psid-b", "ts-b", "acc_b")],
		client_factory=_FakeClient,
		activity_interval=0,
	)

	async def _run():
		lease = await pool.acquire()
		client_a_v1 = lease.client
		lease.release()
		pool.slots[0].successes = 5

		# 新增第 3 个账号：只初始化它自己，不关闭/重置已在线的 acc_a
		slot_c = await pool.upsert_cookie("psid-c", "ts-c", extras={"OSID": "osid-c"}, initialize=True)
		assert len(pool.slots) == 3
		assert slot_c.entry.psid == "psid-c"
		assert slot_c.extras == {"OSID": "osid-c"}
		assert slot_c.client is not None
		assert client_a_v1.closed is False
		assert pool.slots[0].client is client_a_v1
		assert pool.slots[0].successes == 5
		assert pool.slots[1].client is None

		# 更新 acc_a：只重连 acc_a，不动 acc_c
		slot_a = await pool.upsert_cookie("psid-a", "ts-a2", extras={"OSID": "osid-a2"}, initialize=True)
		assert client_a_v1.closed is True
		assert slot_a.client is not None and slot_a.client is not client_a_v1
		assert slot_a.entry.psidts == "ts-a2"
		assert slot_c.client.closed is False

	asyncio.run(_run())


def test_rotation_success_detects_google_restriction_and_enters_maintenance(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"OSID": "osid-1"}, label="a")
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], app_probe_interval=0.0)

	# RotateCookies 成功下发新 1PSIDTS，但 /app 跳到了 Google 账号限制页
	transport.rotate_results = [RotateHttpResult(status_code=200, new_psidts="ts-2")]
	transport.probe_results = [ProbeResult(
		status_code=200, authenticated=False, has_snlm0e=True, redirected_login=True,
		detail="被重定向到 Google 账号限制页（疑似停用/受限）",
		final_url="https://accounts.google.com/v3/signin/identifier?continue=https://myaccount.google.com/restrictions/280",
	)]
	res = asyncio.run(svc.rotate_account("psid-1"))
	assert res["action"] == "restricted"
	rec = store.get("psid-1")
	assert rec.status == "restricted"
	assert "受限/停用" in rec.last_error

	# 运维态不再参与轮换，也不会被巡检自动恢复
	now[0] += 10_000
	assert asyncio.run(svc.tick_once()) == []
	assert store.get("psid-1").status == "restricted"


def test_enable_after_unlock_restores_account_only_when_probe_passes(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={}, label="a")
	store.record_restricted("psid-1", "Google 账号受限/停用", now=now[0])
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0])

	# 还没解锁：启用失败，保持运维态
	transport.probe_results = [ProbeResult(
		status_code=200, authenticated=False, redirected_login=True, detail="被重定向到 Google 账号限制页",
		final_url="https://accounts.google.com/v3/signin/identifier?continue=https://myaccount.google.com/restrictions/280",
	)]
	still = asyncio.run(svc.enable_account("psid-1"))
	assert still["action"] == "restricted"
	assert store.get("psid-1").status == "restricted"

	# 人工解锁后：探活通过 -> 恢复 active
	transport.probe_results = [ProbeResult(status_code=200, authenticated=True, has_snlm0e=True)]
	ok = asyncio.run(svc.enable_account("psid-1"))
	assert ok["action"] == "enabled"
	assert store.get("psid-1").status == "active"


def test_restricted_cannot_be_washed_back_by_report_auth_failed_or_force_rotate(tmp_path):
	now = [1000.0]
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={"OSID": "osid-1"}, label="a")
	store.record_restricted("psid-1", "Google 账号受限/停用：被重定向到 Google 账号限制页", now=now[0])
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0])

	r1 = asyncio.run(svc.report_auth_failed("psid-1", "401"))
	assert r1["action"] == "restricted"
	assert store.get("psid-1").status == "restricted"
	assert transport.rotate_calls == []

	r2 = asyncio.run(svc.rotate_account("psid-1", force=True))
	assert r2["action"] == "restricted"
	assert store.get("psid-1").status == "restricted"
	assert transport.rotate_calls == []


def test_report_restricted_endpoint_marks_restricted_immediately(tmp_path, monkeypatch):
	monkeypatch.setenv("COOKIE_SERVICE_TOKEN", "secret")
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={}, label="a")
	transport = _FakeTransport()
	svc = CookieKeeperService(store, transport)
	app = create_app(svc, enable_background=False, seed_on_startup=False)
	client = TestClient(app)

	resp = client.post(
		"/v1/cookies/psid-1/report_restricted",
		headers={"Authorization": "Bearer secret"},
		json={"reason": "被重定向到 Google 账号限制页"},
	)
	assert resp.status_code == 200
	data = resp.json()
	assert data["action"] == "restricted"
	assert data["account"]["status"] == "restricted"
	assert store.get("psid-1").status == "restricted"


def test_store_state_matrix_protects_restricted_from_non_manual_writes(tmp_path):
	store = CookieKeeperStore(str(tmp_path / "state.json"))
	store.upsert(psid="psid-1", psidts="ts-1", extras={}, label="a")
	restricted = store.record_restricted("psid-1", "Google 账号受限/停用：/restrictions", now=100.0)
	assert restricted.status == "restricted"
	v_restricted = restricted.version

	# 所有后台写回路径都不得冲掉 restricted 状态或错误信息
	for fn in (
		lambda: store.record_rotation_success("psid-1", "ts-new", now=110.0),
		lambda: store.record_rotation_unchanged("psid-1", "unchanged", now=120.0),
		lambda: store.record_cooldown("psid-1", delay=60.0, reason="429", is_429=True, now=130.0),
		lambda: store.record_auth_failed("psid-1", "401", now=140.0),
		lambda: store.record_recovered("psid-1", "auto recheck", now=150.0),
	):
		rec = fn()
		assert rec.status == "restricted"
		assert rec.psidts == "ts-1"
		assert "restrictions" in rec.last_error
		assert rec.version == v_restricted

	# 只有显式 allow_from_restricted=True（人工启用）才可恢复并递增 version
	enabled = store.record_recovered("psid-1", "人工启用：探活通过", now=160.0, allow_from_restricted=True)
	assert enabled.status == "active"
	assert enabled.version > v_restricted
