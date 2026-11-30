"""Task 首次使用确认（离线）。

偏好 222 与 UVb0T 条款都写成功，才算这个客户端可以发 Task。写失败不能记
「已就绪」，否则后续请求不会再试，上游只回引导话术，看起来就像 Task 退化成了问答。
"""

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gemini_task


class FakeClient:
	def __init__(self, fail=()):
		self.calls = []
		self.fail = set(fail)
		self.access_token = 'token'
		self.language = 'zh-CN'

	async def _batch_execute(self, payloads, source_path=None):
		rpcid = payloads[0].rpcid
		self.calls.append(rpcid)
		if rpcid in self.fail:
			raise RuntimeError('boom')


def run(client):
	gemini_task.reset_task_ready()
	asyncio.run(gemini_task.ensure_task_ready(client))
	asyncio.run(gemini_task.ensure_task_ready(client))
	return client.calls


def test_success_initialises_once():
	calls = run(FakeClient())
	assert len(calls) == 2, calls  # 偏好 + 条款各一次，第二次整体跳过


def test_failed_preference_is_retried_next_time():
	client = FakeClient(fail={'L5adhe'})
	run(client)
	assert len(client.calls) == 4, client.calls  # 两次请求各重试两步


def test_failed_terms_is_retried_next_time():
	client = FakeClient(fail={'UVb0T'})
	run(client)
	assert len(client.calls) == 4, client.calls


def test_recovers_after_transient_failure():
	client = FakeClient(fail={'L5adhe'})
	gemini_task.reset_task_ready()
	asyncio.run(gemini_task.ensure_task_ready(client))
	client.fail.clear()
	asyncio.run(gemini_task.ensure_task_ready(client))
	assert client.calls.count('L5adhe') == 2
	asyncio.run(gemini_task.ensure_task_ready(client))
	assert client.calls.count('L5adhe') == 2  # 成功后就固定下来
