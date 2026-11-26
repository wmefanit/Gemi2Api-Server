"""会话库排队（离线，不访问网络）。

起因：并发/重试的请求同时进来时，第二个请求一撞 flock 就立刻 503 store_busy，
客户端重试又是一次同样的秒失败，表现成整段服务不可用。锁应当排队等待，
只有超过上限才失败。
"""

import os
import sys
import asyncio

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from task_session_store import StoreBusy, TaskSessionStore


def test_concurrent_requests_queue_instead_of_failing(tmp_path):
	store = TaskSessionStore(tmp_path / "sessions.sqlite")
	order = []

	async def run():
		async def job(name, hold):
			async with store.serialized(timeout=5):
				order.append(name)
				await asyncio.sleep(hold)

		await asyncio.gather(job("first", 0.3), job("second", 0))
		return order

	assert asyncio.run(run()) == ["first", "second"]


def test_waiting_gives_up_after_the_timeout(tmp_path):
	store = TaskSessionStore(tmp_path / "sessions.sqlite")

	async def run():
		started = asyncio.Event()
		release = asyncio.Event()

		async def holder():
			async with store.serialized(timeout=5):
				started.set()
				await release.wait()

		task = asyncio.create_task(holder())
		await started.wait()
		with pytest.raises(StoreBusy):
			async with store.serialized(timeout=0.2):
				pass
		release.set()
		await task
		async with store.serialized(timeout=1):
			return True

	assert asyncio.run(run()) is True
