"""会话锁粒度（离线，不访问网络）。

同一个会话必须排队，避免两次生成把断点写乱；不同会话要能并行，
否则一个 70 秒的长回答就能把整个网关堵死。
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from task_session_store import StoreBusy, TaskSessionStore


def test_different_sessions_run_in_parallel(tmp_path):
	store = TaskSessionStore(tmp_path / "sessions.sqlite")
	trace = []

	async def run():
		started = asyncio.Event()

		async def slow():
			async with store.session_locked("chat-a", timeout=5):
				trace.append("a-in")
				started.set()
				await asyncio.sleep(0.4)
				trace.append("a-out")

		async def fast():
			await started.wait()
			async with store.session_locked("chat-b", timeout=5):
				trace.append("b-in")

		await asyncio.gather(slow(), fast())

	asyncio.run(run())
	# b 在 a 还没结束时进去，说明两段对话没有互相等
	assert trace == ["a-in", "b-in", "a-out"]


def test_same_session_queues(tmp_path):
	store = TaskSessionStore(tmp_path / "sessions.sqlite")
	trace = []

	async def run():
		started = asyncio.Event()

		async def first():
			async with store.session_locked("chat-a", timeout=5):
				trace.append("first-in")
				started.set()
				await asyncio.sleep(0.2)
				trace.append("first-out")

		async def second():
			await started.wait()
			async with store.session_locked("chat-a", timeout=5):
				trace.append("second-in")

		await asyncio.gather(first(), second())

	asyncio.run(run())
	assert trace == ["first-in", "first-out", "second-in"]


def test_waiting_gives_up_after_the_timeout(tmp_path):
	store = TaskSessionStore(tmp_path / "sessions.sqlite")
	observed = {}

	async def run():
		started = asyncio.Event()
		release = asyncio.Event()

		async def holder():
			async with store.session_locked("chat-a", timeout=5):
				started.set()
				await release.wait()

		task = asyncio.create_task(holder())
		await started.wait()
		start = time.monotonic()
		with pytest.raises(StoreBusy):
			async with store.session_locked("chat-a", timeout=0.2):
				pytest.fail("超时后不该拿到锁")
		observed["waited"] = time.monotonic() - start
		release.set()
		await task
		async with store.session_locked("chat-a", timeout=1):
			observed["reusable"] = True

	asyncio.run(run())
	assert 0.1 < observed["waited"] < 2
	assert observed["reusable"] is True
