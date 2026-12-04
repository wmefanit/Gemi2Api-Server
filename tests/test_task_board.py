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

	async def _fake_fetch(psid, psidts, slot_extras=None):
		if psid == "psid-1":
			raise RuntimeError("network blip")
		return {"tier": "PRO", "email": "bob@gmail.com"}

	monkeypatch.setattr(main, "_fetch_quota_for_credentials", _fake_fetch)
	updated = asyncio.run(main.fetch_all_slot_quotas(pool))
	assert updated == 1
	assert pool.slots[0].email == ""
	assert pool.slots[1].email == "bob@gmail.com"
	assert pool.slots[1].tier == "paid"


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
