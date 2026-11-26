"""登录态准入与重建（离线，不访问网络）。

起因：上游对失效 Cookie 仍会返回带页面令牌的访客会话，池子把它当成「初始化成功」
放进槽位，于是每次请求都带着死会话去撞上游，日志里只有一堆 503，
真正的信息（登录已失效）被埋掉。这里锁住三件事：

1. 未登录的会话不得进入池子，失败要能区分「登录失效」和「网络抖动」；
2. SDK 用旧缓存拿到未登录会话时，要用配置里的 Cookie 再试一次；
3. 池里的客户端在后台失效后，下次借号必须重建，不能一直发同一个死会话。
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

import cookie_pool
from cookie_pool import CookieEntry, CookiePool, CookiePoolUnauthenticated, CookiePoolUnavailable


def _status(name):
	return type("AccountStatus", (), {"name": name})()


class _FakeClient:
	"""可控的假客户端：init 后按 `becomes` 决定登录态。"""

	instances = []
	default_becomes = "AVAILABLE"

	def __init__(self, psid, psidts, *args, **kwargs):
		self.psid = psid
		self.psidts = psidts
		self.closed = False
		self.account_status = _status("AVAILABLE")
		self._cookie_source = "Base Cookies"
		self.becomes = type(self).default_becomes
		self.timeout = 0.0
		self.watchdog_timeout = 0.0
		_FakeClient.instances.append(self)

	async def init(self, timeout=None, auto_refresh=False, **kwargs):
		self.account_status = _status(self.becomes)
		return None

	async def close(self, *args, **kwargs):
		self.closed = True


@pytest.fixture(autouse=True)
def _patch(monkeypatch):
	_FakeClient.instances.clear()
	_FakeClient.default_becomes = "AVAILABLE"
	monkeypatch.setattr(cookie_pool, "GeminiClient", _FakeClient)
	yield
	_FakeClient.instances.clear()
	_FakeClient.default_becomes = "AVAILABLE"


def _pool(**kwargs):
	return CookiePool([CookieEntry("psid-a", "ts-a", "a")], **kwargs)


def test_unauthenticated_session_is_not_admitted():
	pool = _pool(cooldown_wait=0.0)
	_FakeClient.default_becomes = "UNAUTHENTICATED"

	async def run():
		with pytest.raises(CookiePoolUnauthenticated):
			await pool.acquire()

	asyncio.run(run())
	slot = pool.slots[0]
	assert slot.client is None
	assert slot.auth_failed
	assert slot.cooldown_until - time.time() > 60
	assert _FakeClient.instances and all(client.closed for client in _FakeClient.instances)


def test_sdk_cache_session_retries_the_configured_cookie():
	pool = _pool(cooldown_wait=0.0)
	built = []

	def factory(psid, psidts, *args, **kwargs):
		client = _FakeClient(psid, psidts)
		built.append(client)
		# 第一个客户端模拟 SDK 先用了失效缓存；缓存被清掉后第二次应拿到配置里的值。
		client._cookie_source = "Cache" if not built[:-1] else "Base Cookies"
		client.becomes = "UNAUTHENTICATED" if len(built) == 1 else "AVAILABLE"
		return client

	pool.client_factory = factory

	async def run():
		lease = await pool.acquire()
		client = lease.client
		lease.release()
		return client

	client = asyncio.run(run())
	assert len(built) == 2
	assert client is built[1] and client.account_status.name == "AVAILABLE"
	assert pool.slots[0].auth_failed is False


def test_dead_client_in_slot_is_rebuilt_on_next_use():
	pool = _pool(cooldown_wait=0.0)

	async def run():
		lease = await pool.acquire()
		first = lease.client
		lease.release()
		# 后台刷新失败/被上游吊销后，槽位里留下的就是一个死会话。
		first.account_status = _status("UNAUTHENTICATED")
		pool.slots[0].cooldown_until = 0.0
		lease = await pool.acquire()
		second = lease.client
		lease.release()
		return first, second

	first, second = asyncio.run(run())
	assert first is not second
	assert first.closed
	assert second.account_status.name == "AVAILABLE"


def test_stale_lease_does_not_clear_a_rebuilt_client():
	pool = _pool(cooldown_wait=0.0)

	async def run():
		lease = await pool.acquire()
		stale = lease.client
		stale.account_status = _status("UNAUTHENTICATED")
		pool.slots[0].cooldown_until = 0.0
		rebuilt = await pool._ensure_client(pool.slots[0])
		# 旧租约的迟到上报不能抹掉新建客户端的健康状态。
		lease.fail(RuntimeError("late failure from the dead session"))
		lease.succeed()
		lease.release()
		return rebuilt, pool.slots[0]

	rebuilt, slot = asyncio.run(run())
	assert slot.client is rebuilt
	assert slot.client.account_status.name == "AVAILABLE"


def _running_refresh():
	return type("RefreshTask", (), {"done": lambda self: False})()


def test_keepalive_rebuilds_a_client_whose_rotation_stopped():
	pool = _pool(cooldown_wait=0.0)

	async def run():
		lease = await pool.acquire()
		first = lease.client
		lease.release()
		# SDK 的轮换循环失败退出后，refresh_task 会被置空，会话从此不再续期。
		first.refresh_task = None
		rebuilt = await pool.keepalive_once()
		return first, rebuilt, pool.slots[0].client

	first, rebuilt, current = asyncio.run(run())
	assert rebuilt == ["a"] and current is not first and first.closed


def test_keepalive_leaves_a_rotating_client_alone():
	pool = _pool(cooldown_wait=0.0)

	async def run():
		lease = await pool.acquire()
		client = lease.client
		client.refresh_task = _running_refresh()
		lease.release()
		before = len(_FakeClient.instances)
		rebuilt = await pool.keepalive_once()
		return client, rebuilt, len(_FakeClient.instances) - before

	client, rebuilt, created = asyncio.run(run())
	assert rebuilt == [] and created == 0
	assert pool.slots[0].client is client


def test_keepalive_skips_a_slot_in_cooldown():
	pool = _pool(cooldown_wait=0.0)
	pool.slots[0].cooldown_until = time.time() + 60
	assert asyncio.run(pool.keepalive_once()) == []
	assert not _FakeClient.instances
