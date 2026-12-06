"""管理面板任务看板：进行中任务的账号归属与会话断点列表。"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main
from cookie_pool import CookieEntry, CookiePool
from task_transcript import digest


class _FakeLease:
	def __init__(self, psid):
		self.psid = psid


class _FakeWorker:
	def __init__(self, psid, cid="c_abc"):
		self.lease = _FakeLease(psid) if psid else None
		self.stats = {"session_cid": cid}


class _FakeTask:
	def __init__(self, psid, done=False):
		self._catchup_worker = _FakeWorker(psid)
		self._catchup_meta = {
			"request_id": "req-1",
			"model": "gemini-3-flash",
			"stream": False,
			"started_at": time.time() - 12.0,
			"scope": "scope-abc",
			"request_hash": "hash-1",
		}
		self._done = done

	def done(self):
		return self._done


def _make_pool(with_email=True):
	slot_client = CookiePool([CookieEntry("psid-1", "ts-1", "acc_a")], cooldown_wait=0.0)
	slot_client.slots[0].email = "alice@gmail.com" if with_email else ""
	return slot_client


def test_runtime_snapshot_maps_running_task_to_account(monkeypatch):
	pool = _make_pool()
	monkeypatch.setattr(main, "gemini_pool", pool)
	monkeypatch.setattr(main, "_INFLIGHT_CATCHUP", {("db", "scope", "hash"): _FakeTask("psid-1")})

	rows = main.catchup_runtime_snapshot()
	assert len(rows) == 1
	row = rows[0]
	assert row["account"] == "acc_a"
	assert row["account_email"] == "alice@gmail.com"
	assert row["account_bound"] is True
	assert row["request_id"] == "req-1"
	assert row["elapsed"] >= 10.0


def test_runtime_snapshot_skips_finished_tasks(monkeypatch):
	monkeypatch.setattr(main, "_INFLIGHT_CATCHUP", {("db", "scope", "hash"): _FakeTask("psid-1", done=True)})
	assert main.catchup_runtime_snapshot() == []


def test_runtime_snapshot_marks_unbound_account(monkeypatch):
	monkeypatch.setattr(main, "gemini_pool", None)
	monkeypatch.setattr(main, "_INFLIGHT_CATCHUP", {("db", "scope", "hash"): _FakeTask(None)})
	rows = main.catchup_runtime_snapshot()
	assert len(rows) == 1
	assert rows[0]["account"] == ""
	assert rows[0]["account_bound"] is False


def test_sessions_snapshot_resolves_fingerprint_to_account(monkeypatch, tmp_path):
	from task_session_store import TaskSessionStore

	store = TaskSessionStore(tmp_path / "catchup.sqlite")
	psid = "psid-1"
	store.save(
		session_key="session-a",
		pool_scope="scope-1",
		account_fingerprint=digest(psid),
		metadata=("c_real", "r_real", "hash"),
		tail=[],
		configuration={},
		pending=None,
		receipt={"response": {"choices": []}},
	)

	pool = _make_pool()
	monkeypatch.setattr(main, "gemini_pool", pool)
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "catchup.sqlite"))

	rows = main.catchup_sessions_snapshot()
	assert len(rows) == 1
	assert rows[0]["account"] == "acc_a"
	assert rows[0]["account_email"] == "alice@gmail.com"
	assert rows[0]["session_cid"] == "c_real"
	assert rows[0]["pending"] is False


def test_sessions_snapshot_reports_pending_round(monkeypatch, tmp_path):
	from task_session_store import TaskSessionStore

	store = TaskSessionStore(tmp_path / "catchup.sqlite")
	psid = "psid-1"
	store.save(
		session_key="session-b",
		pool_scope="scope-1",
		account_fingerprint=digest(psid),
		metadata=("c_pending", "r_pending", "hash"),
		tail=[],
		configuration={},
		pending={"request_hash": "h", "input_hash": "i", "prompt_digest": "p",
				 "model": "m", "created_at": time.time() - 30.0, "configuration": {}},
		receipt=None,
	)

	monkeypatch.setattr(main, "gemini_pool", _make_pool())
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "catchup.sqlite"))

	rows = main.catchup_sessions_snapshot()
	assert len(rows) == 1
	assert rows[0]["pending"] is True
	assert rows[0]["pending_age"] >= 25.0


def test_sessions_snapshot_empty_without_db(monkeypatch, tmp_path):
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "missing.sqlite"))
	assert main.catchup_sessions_snapshot() == []


def test_extract_email_from_html_skips_assets_and_internal_domains():
	from cookie_pool import extract_email_from_html

	html = (
		'<img src="/static/icon@2x.png"> '
		'<script src="https://foo@gstatic.com/app.js"></script> '
		'<span>noreply@accounts.google.com</span> '
		'<span>user@gmail.com</span>'
	)
	assert extract_email_from_html(html) == "user@gmail.com"
	assert extract_email_from_html('<img src="logo@3x.webp">') == ""


def test_fetch_all_slot_quotas_runs_concurrently_with_isolation(monkeypatch):
	pool = CookiePool(
		[CookieEntry("psid-1", "ts-1", "acc_a"), CookieEntry("psid-2", "ts-2", "acc_b")],
		cooldown_wait=0.0,
	)
	# 模拟已初始化客户端仍带着旧额度快照，刷新后 snapshot() 必须优先返回最新的 quota_cache
	pool.slots[1].client = type(
		"_StaleQuotaClient",
		(),
		{"usage_info": {"tier": {"label": "PRO"}, "current_5h": {"usage_percentage": 100}}},
	)()

	async def _fake_fetch(psid, psidts, slot_extras=None):
		if psid == "psid-1":
			raise RuntimeError("network blip")
		return {
			"tier": "PRO",
			"email": "bob@gmail.com",
			"windows": [{"window": "5h", "usage_percentage": 12}],
		}

	monkeypatch.setattr(main, "_fetch_quota_for_credentials", _fake_fetch)
	updated = asyncio.run(main.fetch_all_slot_quotas(pool))
	assert updated == 1
	assert pool.slots[0].email == ""
	assert pool.slots[1].email == "bob@gmail.com"
	assert pool.slots[1].tier == "paid"
	snap = pool.snapshot()
	assert snap[1]["quota"]["windows"][0]["usage_percentage"] == 12


def test_pool_learns_email_and_syncs_to_keeper():
	class _FakeKeeper:
		def __init__(self):
			self.emails = []

		async def set_email(self, psid, email):
			self.emails.append((psid, email))
			return True

	class _FakeResp:
		text = '<span>"user.real@gmail.com"</span>'

	class _FakeHttp:
		async def get(self, url):
			return _FakeResp()

	class _FakeClient:
		client = _FakeHttp()

	keeper = _FakeKeeper()
	pool = CookiePool([CookieEntry("psid-new", "ts-new", "")], keeper_client=keeper, cooldown_wait=0.0)
	asyncio.run(pool._learn_email(pool.slots[0], _FakeClient()))
	assert pool.slots[0].email == "user.real@gmail.com"
	assert keeper.emails == [("psid-new", "user.real@gmail.com")]


def test_task_session_store_prune_expired(tmp_path):
	import sqlite3
	import time
	from task_session_store import TaskSessionStore
	from task_transcript import Transcript

	store = TaskSessionStore(tmp_path / "catchup.db")
	now = time.time()
	stamp = Transcript([{"role": "user", "content": "hi"}]).stamps
	for idx in range(3):
		store.save(
			session_key=f"s-{idx}",
			pool_scope="scope-a",
			account_fingerprint="fp-a",
			metadata=["c", "r", "rc"],
			tail=stamp,
			configuration={},
			pending={"request_hash": "h1"} if idx == 1 else None,
		)
	with sqlite3.connect(store.path) as db:
		# s-0: 10 天前且无在途 -> 应删；s-1: 10 天前但在途 -> 保留；s-2: 1 天前 -> 保留
		db.execute("UPDATE task_checkpoints SET updated_at = ? WHERE session_key IN ('s-0', 's-1')", (now - 10 * 86400,))
		db.execute("UPDATE task_checkpoints SET updated_at = ? WHERE session_key = 's-2'", (now - 86400,))

	assert store.prune_expired(ttl_days=0, now=now, force=True) == 0
	deleted = store.prune_expired(ttl_days=7, now=now, force=True)
	assert deleted == 1
	remaining = {row["session_key"] for row in store.list_scope("scope-a")}
	assert remaining == {"s-1", "s-2"}


def test_catchup_context_token_limit_splits_session(tmp_path, monkeypatch):
	from task_catchup import estimate_context_tokens
	from task_session_store import TaskSessionStore
	from task_transcript import Transcript, digest

	assert estimate_context_tokens("") == 0
	assert estimate_context_tokens("你好 world 123") == 4
	monkeypatch.setattr("task_catchup._get_token_encoder", lambda: None)
	assert estimate_context_tokens("abcdef") == 2
	monkeypatch.undo()

	store = TaskSessionStore(tmp_path / "catchup.db")
	history = [
		{"role": "user", "content": "第一轮问题 " + ("长文本" * 40)},
		{"role": "assistant", "content": "第一轮回答 " + ("内容" * 40)},
	]
	store.save(
		session_key="old-session",
		pool_scope="scope-tok",
		account_fingerprint=digest("psid-1"),
		metadata=["c_old", "r_old", "rc_old"],
		tail=Transcript(history).stamps,
		configuration={"feature": 0},
	)

	seen_metadata = []

	class _FakeChat:
		def __init__(self, metadata=None):
			seen_metadata.append(metadata)
			self.metadata = ["c_new", "r_new", "rc_new"]
			self.cid = "c_new"

		async def send_message(self, prompt, files=None, **_kw):
			return type("_Resp", (), {"text": "新会话回复", "thoughts": "", "metadata": self.metadata, "images": []})()

	class _FakeClient:
		account_status = type("_Status", (), {"name": "AUTHENTICATED"})()
		def start_chat(self, model=None, metadata=None):
			return _FakeChat(metadata)

	class _FakeLease:
		def __init__(self):
			self.psid = "psid-1"
			self.client = _FakeClient()
			self.slot = type("_Slot", (), {"entry": type("_E", (), {"name": "acc_a"})()})()

		def mark_success(self):
			return None

		succeed = mark_success

		def release(self):
			return None

	class _FakePool:
		slots = [type("_Slot", (), {"entry": type("_E", (), {"psid": "psid-1", "name": "acc_a"})()})()]

		async def acquire(self, **_kw):
			return _FakeLease()

	async def _fake_pool():
		return _FakePool()

	async def _fake_acquire(**_kw):
		return _FakeLease()

	monkeypatch.setattr(main, "get_gemini_pool", _fake_pool)
	monkeypatch.setattr(main, "acquire_lease", _fake_acquire)
	monkeypatch.setattr(main, "install_wire_shim", lambda _client: True)
	monkeypatch.setenv("TASK_CATCHUP_MAX_CONTEXT_TOKENS", "10")

	req = main.ChatCatchupRequest(store, "http://127.0.0.1:18081")
	async def _fake_gen(_sent, _full_bytes):
		req.wire_count += 1
		return {"choices": [{"message": {"content": "新会话回复"}}]}
	req._generate_prompt = _fake_gen
	messages = history + [{"role": "user", "content": "继续"}]
	resp = asyncio.run(req._send(messages, pool_scope="scope-tok", model="gemini-4-hydrogen"))
	assert resp["choices"][0]["message"]["content"] == "新会话回复"
	assert seen_metadata == [None]
	assert req.stats["routing_decision"] == "context_token_limit"
	assert req.stats["send_mode"] == "full"


def test_recent_account_session_counts(tmp_path):
	import sqlite3
	import time
	from task_session_store import TaskSessionStore

	db_path = tmp_path / "recent_sessions.db"
	store = TaskSessionStore(db_path)
	now = time.time()
	store.save(
		session_key="s1",
		pool_scope="scope",
		account_fingerprint="fp-a",
		metadata=["c", "r", "rc"],
		tail=[],
		configuration={},
	)
	store.save(
		session_key="s2",
		pool_scope="scope",
		account_fingerprint="fp-a",
		metadata=["c", "r", "rc"],
		tail=[],
		configuration={},
	)
	store.save(
		session_key="s3",
		pool_scope="scope",
		account_fingerprint="fp-b",
		metadata=["c", "r", "rc"],
		tail=[],
		configuration={},
	)
	with sqlite3.connect(db_path) as db:
		db.execute("UPDATE task_checkpoints SET updated_at=? WHERE session_key=?", (now - 100, "s1"))
		db.execute("UPDATE task_checkpoints SET updated_at=? WHERE session_key=?", (now - 3600, "s2"))
		db.execute("UPDATE task_checkpoints SET updated_at=? WHERE session_key=?", (now - 200, "s3"))
	counts = store.recent_account_session_counts(1800.0, now=now)
	assert counts == {"fp-a": 1, "fp-b": 1}


def test_cookie_pool_expiry_priority_and_lru():
	import hashlib
	import time
	from datetime import datetime, timedelta, timezone
	from cookie_pool import CookieEntry, CookiePool, SCHEDULING_EXPIRY_FIRST, SCHEDULING_LRU

	now = time.time()
	tz = timezone(timedelta(hours=8))
	def _iso(hours_from_now):
		return datetime.fromtimestamp(now + hours_from_now * 3600.0, tz=tz).isoformat()

	entries = [
		CookieEntry(psid="psid-fresh", psidts="ts-1", label="fresh"),
		CookieEntry(psid="psid-urgent-pro", psidts="ts-2", label="urgent-pro"),
		CookieEntry(psid="psid-depleted", psidts="ts-3", label="depleted"),
	]
	fp_urgent = hashlib.sha256(b"psid-urgent-pro").hexdigest()[:12]
	sessions_map = {}
	pool = CookiePool(
		entries,
		scheduling_strategy=SCHEDULING_EXPIRY_FIRST,
		recent_sessions_provider=lambda: sessions_map,
	)
	pool.slots[0].quota_cache = {
		"tier": "FREE",
		"windows": [
			{"window": "weekly", "remaining": 12096, "usage_percentage": 0, "reset_at": _iso(167)},
			{"window": "5h", "remaining": 600, "usage_percentage": 0, "reset_at": _iso(4.5)},
		],
	}
	pool.slots[1].quota_cache = {
		"tier": "PRO",
		"windows": [
			{"window": "weekly", "remaining": 36000, "usage_percentage": 25, "reset_at": _iso(4.0)},
			{"window": "5h", "remaining": 1200, "usage_percentage": 50, "reset_at": _iso(2.0)},
		],
	}
	pool.slots[2].quota_cache = {
		"tier": "FREE",
		"windows": [
			{"window": "weekly", "remaining": 10000, "usage_percentage": 15, "reset_at": _iso(1.0)},
			{"window": "5h", "remaining": 0, "usage_percentage": 100, "reset_at": _iso(1.0)},
		],
	}
	# 1) 快过期的 PRO 优先于刚重置完的 FREE，而 5h 已耗尽的号沉底
	picked = pool._pick(set())
	assert picked is pool.slots[1]
	assert pool.slot_priority_score(pool.slots[2], now=now) < pool.slot_priority_score(pool.slots[0], now=now)

	# 2) 近 30 分钟绑定过多会话后，自动平滑分流到 fresh
	sessions_map[fp_urgent] = 10
	picked_after = pool._pick(set())
	assert picked_after is pool.slots[0]

	# 3) 切回 lru 策略时按 (busy, last_used, index) 取最早的 index 0
	pool.scheduling_strategy = SCHEDULING_LRU
	assert pool._pick(set()) is pool.slots[0]

	# 4) report_success 顺带零成本同步 quota_cache
	pool.slots[0].client = type(
		"_C",
		(),
		{"usage_info": {"tier": {"label": "FREE"}, "current_5h": {"remaining_credits": 550, "usage_percentage": 8, "reset_at": _iso(4.0)}}},
	)()
	pool.report_success(pool.slots[0])
	assert pool.slots[0].quota_cache["windows"][0]["remaining"] == 550



def test_mark_healthy_clears_failure_count_with_error_detail():
	# 只清 last_error 不清 failures 会让面板留下「失败 N 次却无错误信息」的幽灵异常
	from cookie_pool import CookieEntry, CookiePool

	pool = CookiePool([CookieEntry(psid="psid-h", psidts="ts-h", label="acc_h")])
	slot = pool.slots[0]
	pool.report_failure(slot, RuntimeError("client.init 超过 45s 未完成"))
	assert slot.failures == 1 and slot.last_error
	assert slot.account_failures == 1 and slot.cooldown_until > 0

	slot.mark_healthy()
	assert slot.failures == 0
	assert slot.account_failures == 0
	assert slot.last_error == ""
	assert slot.cooldown_until == 0.0
	assert slot.quota_cooldown_until == {}
