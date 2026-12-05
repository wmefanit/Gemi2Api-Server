"""Tests for CPA Antigravity unified pool scheduling and request forwarding."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

import cpa_antigravity
from cookie_pool import CookieEntry, CookiePool
from gemini_models import resolve_builtin
import main


def _iso_after(hours: float) -> str:
	dt = datetime.now(timezone.utc) + timedelta(hours=hours)
	return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def test_parse_quota_summary_pro_and_free():
	summary = {
		"groups": [
			{
				"displayName": "Gemini Models",
				"buckets": [
					{
						"displayName": "Weekly Limit Remaining",
						"remainingFraction": 0.5,
						"resetTime": _iso_after(48),
					},
					{
						"displayName": "Five Hour Limit Remaining",
						"remainingFraction": 0.8,
						"resetTime": _iso_after(3),
					},
				],
			}
		]
	}
	pro = cpa_antigravity.parse_quota_summary(summary, is_pro=True, email="wdonmt@gmail.com")
	assert pro is not None
	assert pro["tier"] == "CPA PRO"
	assert pro["tier_kind"] == "paid"
	wins = {w["window"]: w for w in pro["windows"]}
	assert wins["weekly"]["remaining"] == pytest.approx(36825.0 * 0.5, rel=1e-3)
	assert wins["5h"]["remaining"] == pytest.approx(600.0 * 0.8, rel=1e-3)

	free = cpa_antigravity.parse_quota_summary(summary, is_pro=False, email="free@gmail.com")
	assert free is not None
	assert free["tier"] == "CPA FREE"
	assert free["tier_kind"] == "free"
	f_wins = {w["window"]: w for w in free["windows"]}
	assert f_wins["weekly"]["remaining"] == pytest.approx(12096.0 * 0.5, rel=1e-3)


def test_cpa_model_for_spec(monkeypatch):
	monkeypatch.delenv("CPA_HYDROGEN_DEFAULT_MODEL", raising=False)
	monkeypatch.delenv("CPA_MODEL_MAP", raising=False)
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen")) == "gemini-4-hydrogen-xhigh"
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen").with_tier(4, ""), "gemini-4-hydrogen") == "gemini-4-hydrogen-medium"
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen").with_tier(2, ""), "gemini-4-hydrogen") == "gemini-4-hydrogen-high"
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen-thinking-medium"), "gemini-4-hydrogen-thinking-medium") == "gemini-4-hydrogen-medium"
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen"), "gemini-4-hydrogen-sonar") == "gemini-4-hydrogen-sonar"
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen-task")) is None
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-carbon")) is None
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-neon")) is None

	monkeypatch.setenv("CPA_HYDROGEN_DEFAULT_MODEL", "gemini-4-hydrogen-high")
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen")) == "gemini-4-hydrogen-high"

	monkeypatch.setenv("CPA_MODEL_MAP", '{"gemini-4-hydrogen": "gemini-4-hydrogen-medium"}')
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-4-hydrogen"), "gemini-4-hydrogen") == "gemini-4-hydrogen-medium"

	monkeypatch.setenv("CPA_MODEL_MAP", "gemini-3.5-flash-lite=gemini-2.5-flash-lite")
	assert cpa_antigravity.cpa_model_for_spec(resolve_builtin("gemini-3.5-flash-lite"), "gemini-3.5-flash-lite") == "gemini-2.5-flash-lite"


def test_unified_pool_acquire_and_priority_scoring():
	async def _run():
		pool = CookiePool([CookieEntry("web-1", "ts-1", "web_free")])
		web_slot = pool.slots[0]
		web_slot.tier = "free"
		web_slot.quota_cache = {
			"windows": [{"window": "weekly", "remaining": 6000.0, "usage_percentage": 50.0, "reset_at": _iso_after(120)}]
		}

		acc_pro = cpa_antigravity.CpaAccount(auth_index="idx-pro", email="wdonmt@gmail.com", prefix="ag-wdonmt")
		acc_free = cpa_antigravity.CpaAccount(auth_index="idx-free", email="deerbei@gmail.com", prefix="ag-deerbei")
		pool.sync_cpa_accounts([acc_pro, acc_free])

		pro_slot = next(s for s in pool.slots if s.cpa_prefix == "ag-wdonmt")
		pro_slot.tier = "paid"
		pro_slot.tier_label = "CPA PRO"
		pro_slot.quota_cache = {
			"windows": [
				{"window": "weekly", "remaining": 30000.0, "usage_percentage": 18.5, "reset_at": _iso_after(24)},
				{"window": "5h", "remaining": 600.0, "usage_percentage": 0.0, "reset_at": _iso_after(5)},
			]
		}

		free_slot = next(s for s in pool.slots if s.cpa_prefix == "ag-deerbei")
		free_slot.tier = "free"
		free_slot.tier_label = "CPA FREE"
		free_slot.quota_cache = {
			"windows": [{"window": "weekly", "remaining": 200.0, "usage_percentage": 98.3, "reset_at": _iso_after(100)}]
		}

		# allow_cpa=False 时不能选中 CPA 槽位
		with patch.object(pool, "_ensure_client", new=AsyncMock(return_value=object())):
			lease_web = await pool.acquire(allow_cpa=False)
			assert lease_web.slot.slot_kind == "gemini_web"
			lease_web.release()

		# allow_cpa=True 且 requires_free=True 时，CPA PRO 仍可参与竞争并按优先分胜出
		lease_cpa = await pool.acquire(requires_free=True, allow_cpa=True)
		assert lease_cpa.slot.cpa_prefix == "ag-wdonmt"
		lease_cpa.release()

		# requires_paid=True 时不选中 CPA 槽位
		with pytest.raises(Exception):
			await pool.acquire(requires_paid=True, allow_cpa=True)

		# snapshot 标记 CPA 槽位为 initialized 且保留 prefix
		snap = {r["label"]: r for r in pool.snapshot()}
		assert snap["CPA:ag-wdonmt"]["initialized"] is True
		assert snap["CPA:ag-wdonmt"]["slot_kind"] == "cpa_antigravity"
		assert snap["CPA:ag-wdonmt"]["psid_masked"] == "ag-wdonmt"

	asyncio.run(_run())


def test_generate_with_cookie_pool_routes_to_cpa(monkeypatch):
	async def _run():
		monkeypatch.setenv("CPA_BASE_URL", "http://127.0.0.1:8318")
		monkeypatch.setenv("CPA_API_KEY", "sk-test")
		monkeypatch.setenv("CPA_MANAGEMENT_KEY", "mgmt-test")
		monkeypatch.setenv("CPA_ANTIGRAVITY_ENABLED", "true")

		pool = CookiePool([])
		pool.sync_cpa_accounts([cpa_antigravity.CpaAccount(auth_index="idx-1", email="u@gmail.com", prefix="ag-u")])
		spec = resolve_builtin("gemini-4-hydrogen")
		fake_resp = {"id": "chatcmpl-1", "model": "gemini-4-hydrogen", "choices": [{"message": {"role": "assistant", "content": "ok"}}]}
		with patch("cpa_antigravity.forward_chat_completion", new=AsyncMock(return_value=fake_resp)) as mock_fwd:
			resp, client = await main.generate_with_cookie_pool(
				pool,
				"hi",
				{"model": {}},
				spec,
				cpa_payload={"model": "gemini-4-hydrogen", "messages": [{"role": "user", "content": "hi"}]},
				requested_model="gemini-4-hydrogen",
			)
			assert client is None
			assert isinstance(resp, main.CpaChatResponse)
			assert resp.raw == fake_resp
			mock_fwd.assert_awaited_once()
			assert mock_fwd.call_args.args[1] == "ag-u"
			assert mock_fwd.call_args.args[2] == "gemini-4-hydrogen-xhigh"

	asyncio.run(_run())


def test_cpa_429_uses_quota_cache_reset_time():
	import httpx
	from cookie_pool import is_quota_exhausted_error

	pool = CookiePool([])
	pool.sync_cpa_accounts([cpa_antigravity.CpaAccount(auth_index="idx-1", email="u@gmail.com", prefix="ag-u")])
	slot = pool.slots[0]
	reset_at = _iso_after(4)
	slot.quota_cache = {
		"windows": [{"window": "5h", "remaining": 0.0, "usage_percentage": 100.0, "reset_at": reset_at}]
	}
	req = httpx.Request("POST", "http://127.0.0.1:8318/v1/chat/completions")
	resp = httpx.Response(429, request=req)
	err = httpx.HTTPStatusError("rate limited", request=req, response=resp)
	assert is_quota_exhausted_error(err) is True
	pool.report_failure(slot, err, quota_bucket="flash")
	assert slot.quota_cooldown_until["flash"] > 0
	assert slot.available(quota_bucket="flash") is False


def test_get_gemini_pool_with_cpa_only(monkeypatch):
	async def _run():
		monkeypatch.setenv("CPA_BASE_URL", "http://127.0.0.1:8318")
		monkeypatch.setenv("CPA_API_KEY", "sk-test")
		monkeypatch.setenv("CPA_MANAGEMENT_KEY", "mgmt-test")
		monkeypatch.setenv("CPA_ANTIGRAVITY_ENABLED", "true")
		monkeypatch.setattr(main, "gemini_pool", None)
		monkeypatch.setattr(main, "build_keeper_client", lambda: None)
		monkeypatch.setattr(main, "load_cookie_entries", lambda single=None: [])

		async def _fake_sync(pool):
			pool.sync_cpa_accounts([cpa_antigravity.CpaAccount(auth_index="idx-1", email="u@gmail.com", prefix="ag-u")])
			return 1

		monkeypatch.setattr(main, "sync_cpa_pool_quotas", _fake_sync)
		pool = await main.get_gemini_pool()
		assert len(pool.slots) == 1
		assert pool.slots[0].cpa_prefix == "ag-u"
		monkeypatch.setattr(main, "gemini_pool", None)

	asyncio.run(_run())
