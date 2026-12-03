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
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], rotate_interval=600.0)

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
	svc = CookieKeeperService(store, transport, time_fn=lambda: now[0], rotate_interval=600.0)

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
