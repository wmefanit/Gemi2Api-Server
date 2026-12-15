"""HTTP 接线回归，复用 SDK 的 ChatSession 和服务发包检查，替换网络传输。"""

import asyncio
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from gemini_webapi import ChatSession
from gemini_webapi.constants import MODEL_HEADER_KEY

import main


@pytest.fixture
def relay(monkeypatch, tmp_path):
	class Upstream:
		def __init__(self):
			self.calls = []
			self.replies = []
			self.uploaded_files = []
			self.task_specs = []
			self.acquire_calls = []
			self.client = SimpleNamespace(stream=self.send)
			self.account_status = SimpleNamespace(name="AVAILABLE")

		def start_chat(self, **kwargs):
			return ChatSession(self, **kwargs)

		def send(self, method, url, **kwargs):
			inner = json.loads(json.loads(kwargs["data"]["f.req"])[1])
			self.calls.append((inner[0][0], inner[2][:3], inner[49]))

		async def generate_content_stream(self, prompt, files=None, model=None, gem=None, chat=None,
										  temporary=False, deep_research=False, extended_thinking=False, **kwargs):
			result = await self.generate_content(prompt, files, model, gem, chat, temporary)
			yield SimpleNamespace(text_delta=getattr(result, "text", "") or "",
								  thoughts_delta=getattr(result, "thoughts", None),
								  metadata=list(result.metadata or []))

		async def generate_content(self, prompt, files=None, model=None, gem=None, chat=None,
								   temporary=False, deep_research=False, extended_thinking=False, **kwargs):
			# 对齐真实 SDK 签名；测试只关心 prompt / model / chat
			assert not temporary
			if files:
				self.uploaded_files.append([
					(Path(path).name, Path(path).read_text(encoding="utf-8"), str(path))
					for path in files
				])
			if chat is None:
				chat = self.start_chat(model=model)
			inner = [None] * 81
			inner[0], inner[2] = [prompt], list(chat.metadata)
			self.client.stream(
				"POST", "https://gemini.google.com/StreamGenerate",
				data={"f.req": json.dumps([None, json.dumps(inner)])},
				headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
			)
			number = len(self.calls)
			chat.metadata = [chat.cid or f"cid-{number}", f"rid-{number}", f"rcid-{number}"]
			if self.replies:
				return SimpleNamespace(metadata=chat.metadata, **self.replies.pop(0))
			return SimpleNamespace(metadata=chat.metadata, text=f"reply {number}")

	upstream = Upstream()

	async def acquire(exclude, requires_paid=False, requires_free=False):
		# 重试时产品会把试过的账号排掉；这里只有一个假账号，直接给它
		upstream.acquire_calls.append({"requires_paid": requires_paid, "requires_free": requires_free})
		return SimpleNamespace(
			client=upstream, psid="account-A", label="account-A",
			release=lambda: None, succeed=lambda: None, fail=lambda e: None,
		)

	async def pool():
		return SimpleNamespace(
			slots=[SimpleNamespace(entry=SimpleNamespace(psid="account-A"))],
			acquire=acquire,
			retry_budget=2,
		)

	async def pa_send_message(self, prompt, files=None, **kwargs):
		# 测试里 PA 通道复用假 Upstream：只记录调用并推进 metadata
		upstream.task_specs.append((self._hash, self._mode, self._think))
		number = len(upstream.calls) + 1
		# 和 StreamGenerate 的记录格式对齐：新建会话时 metadata 是空的
		upstream.calls.append((prompt, list(self.metadata) or ["", "", ""], 40))
		if files:
			upstream.uploaded_files.append([
				(Path(f).name, Path(f).read_bytes().decode("utf-8", errors="replace"), str(f))
				for f in files
			])
		self._metadata = [self.cid or f"cid-{number}", f"rid-{number}", f"rcid-{number}"]
		if upstream.replies:
			return SimpleNamespace(metadata=self.metadata, **upstream.replies.pop(0))
		return SimpleNamespace(metadata=self.metadata, text=f"reply {number}")

	async def ready(client):
		assert client is upstream

	monkeypatch.setattr(main, "API_KEY", "fake-test-key")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "chat.sqlite"))
	monkeypatch.setattr(main, "get_gemini_pool", pool)
	monkeypatch.setattr(main, "ensure_task_ready", ready)
	monkeypatch.setattr(main.PaTaskSession, "send_message", pa_send_message)
	monkeypatch.setattr(main.ChatCatchupRequest, "readback_delays", (0.0, 0.01))
	return TestClient(main.app, headers={"Authorization": "Bearer fake-test-key"}), upstream


def message(text):
	return {"role": "user", "content": text}


def complete(client, messages, **kwargs):
	return client.post("/v1/chat/completions", json={"model": "gemini-4-hydrogen-task", "messages": messages, **kwargs})


TOOLS = [{"type": "function", "function": {"name": "bash", "parameters": {"type": "object"}}}]
TOOL_REPLY = {"text": '```tool_call\n{"name":"bash","arguments":{"command":"pwd"}}\n```', "thoughts": "Find the directory."}


def read_stream(response):
	assert response.status_code == 200, response.text
	assert response.text.endswith("data: [DONE]\n\n")
	chunks = [json.loads(line[6:])["choices"][0] for line in response.text.splitlines() if line.startswith("data: {")]
	message = {"role": "assistant", "content": "".join(chunk["delta"].get("content", "") for chunk in chunks)}
	reasoning = "".join(chunk["delta"].get("reasoning_content", "") for chunk in chunks)
	if reasoning:
		message["reasoning_content"] = reasoning
	if chunks[-1]["finish_reason"] == "tool_calls":
		message["tool_calls"] = [
			{key: value for key, value in call.items() if key != "index"}
			for chunk in chunks for call in chunk["delta"].get("tool_calls", [])
		]
	return message


@pytest.mark.parametrize("rewind", [False, True])
@pytest.mark.parametrize("tool_content", [None, "正执行工具", "req_fix:正执行工具"])
def test_http_agent_returns_tool_result_after_rewind(relay, monkeypatch, caplog, rewind, tool_content):
	caplog.set_level(logging.INFO)
	client, upstream = relay
	monkeypatch.setattr(main, "ENABLE_THINKING", True)
	upstream.replies[:] = [{"text": "你好，我是 Gemini。", "thoughts": "Introduce myself."}, TOOL_REPLY]
	# 工作区指令和工具配置远大于对话；重试时客户端会丢弃未完成的工具轮次。
	first = [{"role": "system", "content": "Workspace instructions. " * 1000}, message("介绍你自己")]
	options = {"tools": TOOLS, "stream": True}
	intro = read_stream(complete(client, first, **options))
	# 思考只出 reasoning_content，正文里不再夹 <think> 块。
	assert intro["reasoning_content"] == "Introduce myself."
	assert "<think>" not in intro["content"]
	completed = [*first, intro]
	turn = [*completed, message("当前工作区？")]
	tool_call = read_stream(complete(client, turn, **options))
	assert len(tool_call["tool_calls"]) == 1
	assert upstream.calls[-1][1] == ["cid-1", "rid-1", "rcid-1"]
	if rewind:
		upstream.replies.append(TOOL_REPLY)
		turn = [*completed, message("当前工作区？\n\n<system-reminder>new turn</system-reminder>")]
		answer = complete(client, turn, **options)
		tool_call = read_stream(answer)
		assert upstream.calls[-1][1] == ["", "", ""]  # 另开会话，不接到客户端已丢弃的工具轮次之后。
		assert "event=started" in caplog.text and "reason=client_rewind" in caplog.text
		assert len(upstream.calls) == 3
		assert read_stream(complete(client, turn, **options)) == tool_call
		assert len(upstream.calls) == 3
	# 客户端只回送工具调用；中间网关可能补一段占位正文。
	tool_call["content"] = tool_content
	result = {"role": "tool", "tool_call_id": tool_call["tool_calls"][0]["id"], "content": "/example/project\n"}
	upstream.replies.append({"text": "当前工作区是 /example/project。"})
	answer = read_stream(complete(client, [*turn, tool_call, result], **options))
	parent = ["cid-3", "rid-3", "rcid-3"] if rewind else ["cid-1", "rid-2", "rcid-2"]
	assert upstream.calls[-1][1:3] == (parent, 40)
	assert "/example/project\n" in upstream.calls[-1][0] and "Workspace instructions." not in upstream.calls[-1][0]
	assert answer["content"] == "当前工作区是 /example/project。"
	assert read_stream(complete(client, [*turn, tool_call, result], **options)) == answer
	assert len(upstream.calls) == (4 if rewind else 3)


@pytest.mark.parametrize("edited_history", [False, True])
def test_http_long_history_without_matching_checkpoint_opens_fresh_chat(relay, caplog, edited_history):
	caplog.set_level(logging.INFO)
	client, upstream = relay
	system = {"role": "system", "content": "Workspace instructions. " * 1000}
	first = message("Introduce yourself.\n\n<system-reminder>workspace rules</system-reminder>")
	reply = {"role": "assistant", "content": "I'm Gemini."}
	if edited_history:
		original = message(first["content"] + "\n\n" + "Client state. " * 500)
		upstream.replies.extend([{"text": reply["content"]}, TOOL_REPLY])
		assert complete(client, [system, original]).json()["choices"][0]["message"] == reply
		assert complete(client, [system, original, reply, message("Old task")], tools=TOOLS).status_code == 200

	# The history is valid even if the client removed text from an earlier user message
	# and dropped an unfinished tool turn. It cannot be attached to the old chat.
	request = [system, first, reply, message("New task")]
	options = {"tools": TOOLS, "stream": True}
	before = len(upstream.calls)
	answer = read_stream(complete(client, request, **options))
	prompt, metadata, _ = upstream.calls[-1]
	assert metadata == ["", "", ""] and len(prompt.encode()) > main.MAX_REPLAY_BYTES
	assert all(text in prompt for text in (system["content"], first["content"], reply["content"], "New task"))
	assert "Old task" not in prompt and "Client state." not in prompt
	assert "event=started" in caplog.text
	assert read_stream(complete(client, request, **options)) == answer
	assert len(upstream.calls) == before + 1
	assert complete(client, [*request, answer, message("Continue")], tools=TOOLS).status_code == 200
	assert upstream.calls[-1][1][0] == f"cid-{before + 1}"
	assert upstream.calls[-1][0] == "Human: Continue\n\nAssistant: "


def test_http_history_above_fresh_chat_budget_does_not_generate(relay):
	client, upstream = relay
	first = [{"role": "system", "content": "x" * main.MAX_HTTP_FRESH_REPLAY_BYTES}, message("known dialogue")]
	intro = complete(client, first).json()["choices"][0]["message"]
	upstream.replies.append(TOOL_REPLY)
	assert complete(client, [*first, intro, message("run tool")], tools=TOOLS).status_code == 200
	changed = {**first[-1], "content": "unrelated dialogue"}
	blocked = complete(client, [first[0], changed, intro, message("new prompt")], tools=TOOLS)
	assert (blocked.status_code, blocked.json()["detail"]["code"]) == (413, "replay_limit")
	assert len(upstream.calls) == 2


def test_task_and_chat_models_never_share_a_chat(relay, caplog):
	caplog.set_level(logging.INFO)
	client, upstream = relay
	first = message("task dialogue")
	seed = complete(client, [first], model="gemini-4-hydrogen-task")
	assert seed.status_code == 200, seed.text
	turn = [first, seed.json()["choices"][0]["message"], message("next step")]
	switched = complete(client, turn, model="gemini-4-hydrogen")
	assert switched.status_code == 200, switched.text
	assert upstream.calls[-1][1] == ["", "", ""], "问答模型不该续到 Task 会话上"
	assert "reason=feature_changed" in caplog.text, "问答续到 Task 会话时必须另开，不能串上下文"

	second = message("chat dialogue")
	seat = complete(client, [second], model="gemini-4-hydrogen")
	assert seat.status_code == 200, seat.text
	turn = [second, seat.json()["choices"][0]["message"], message("turn it into a task")]
	back = complete(client, turn, model="gemini-4-hydrogen-task")
	assert back.status_code == 200, back.text
	assert upstream.calls[-1][1] == ["", "", ""], "Task 模型不该续到问答会话上"


def test_neon_task_uses_paid_task_route(relay):
	client, upstream = relay
	response = complete(client, [message("run this as a Neon task")], model="gemini-4-neon-task")
	assert response.status_code == 200, response.text
	assert response.json()["choices"][0]["message"]["content"] == "reply 1"
	assert upstream.task_specs == [(main.resolve_model_spec("gemini-4-neon-task").hex_id, 3, 1)]
	assert upstream.acquire_calls == [{"requires_paid": True, "requires_free": False}]


def test_http_resumes_same_chat_and_logs_short_fallback(relay, caplog):
	caplog.set_level(logging.INFO)
	client, upstream = relay
	first = message("prior dialogue")
	seed = complete(client, [first], model="gemini-4-hydrogen")
	assert seed.status_code == 200, seed.text
	transcript = [first, seed.json()["choices"][0]["message"], message("new suffix")]
	resumed = complete(client, transcript, model="gemini-4-neon", stream=True)
	assert resumed.status_code == 200 and "text/event-stream" in resumed.headers["content-type"]
	assert '"content": "reply 2"' in resumed.text and "data: [DONE]" in resumed.text
	assert upstream.calls == [
		("Human: prior dialogue\n\nAssistant: ", ["", "", ""], None),
		("Human: new suffix\n\nAssistant: ", ["cid-1", "rid-1", "rcid-1"], None),
	]
	assert complete(client, transcript, model="gemini-4-neon").json()["choices"][0]["message"]["content"] == "reply 2"
	assert len(upstream.calls) == 2

	result = complete(client, [message("other dialogue"), {"role": "assistant", "content": "other reply"}, message("go")])
	assert result.status_code == 200
	assert upstream.calls[-1][1] == ["", "", ""]
	assert "event=fallback_new_session" in caplog.text and "reason=anchor_miss" in caplog.text


def test_http_catchup_rejects_expired_account_without_generation(relay):
	client, upstream = relay
	upstream.account_status.name = "UNAUTHENTICATED"
	response = complete(client, [message("health probe")])
	assert response.status_code == 503
	assert response.json()["detail"]["code"] == "upstream_unauthenticated"
	assert upstream.calls == []


def test_http_rewritten_earlier_turn_resumes_instead_of_conflicting(relay, caplog):
	client, upstream = relay
	first = [{"role": "system", "content": "Workspace instructions. " * 200}, message("Old prompt. " * 300)]
	seed = complete(client, first).json()["choices"][0]["message"]
	call = {"id": "c1", "type": "function", "function": {"name": "bash", "arguments": '{"command":"pwd"}'}}
	turn = [*first, seed, message("Run the tool"),
			{"role": "assistant", "content": None, "tool_calls": [call]},
			{"role": "tool", "tool_call_id": "c1", "content": "/work\n"}, message("总结一下")]
	upstream.replies.append({"text": "已执行。"})
	assert complete(client, turn, tools=TOOLS).status_code == 200

	# 客户端压缩了很早的一条消息；最近的工具轮次与答复仍然逐字一致。
	answered = [*turn, {"role": "assistant", "content": "已执行。"}]
	rewritten = [first[0], {**first[1], "content": "Compacted prompt. " * 20}, *answered[2:], message("继续")]
	answer = complete(client, rewritten, tools=TOOLS)
	assert answer.status_code == 200, answer.text
	prompt, metadata, _ = upstream.calls[-1]
	assert prompt == "Human: 继续\n\nAssistant: "  # 只补新的一句，不重发被改写的旧内容
	assert metadata[0] == "cid-1"  # 压缩过的旧消息不该把对话判成冲突


def test_non_stream_reply_keeps_reasoning_out_of_content(relay, monkeypatch):
	client, upstream = relay
	monkeypatch.setattr(main, "ENABLE_THINKING", True)
	upstream.replies[:] = [{"text": "你好。", "thoughts": "Introduce myself."}]
	body = complete(client, [message("介绍你自己")]).json()
	reply = body["choices"][0]["message"]
	assert reply["content"] == "你好。"
	assert reply["reasoning_content"] == "Introduce myself."


def test_http_upstream_unconfirmed_polls_and_falls_back_to_503(relay, monkeypatch):
	client, upstream = relay
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	async def flaky_generate(prompt, files=None, model=None, gem=None, chat=None,
							 temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		raise RuntimeError("stream dropped before response")

	readback_calls = 0

	async def fake_completed_turn(client_obj, metadata, prompt_digest):
		nonlocal readback_calls
		readback_calls += 1
		if readback_calls == 1:
			raise TimeoutError("readback timed out")
		return [metadata[0], "rid-2", "rcid-2"], "recovered reply"

	monkeypatch.setattr(upstream, "generate_content", flaky_generate)
	monkeypatch.setattr("task_catchup.completed_turn", fake_completed_turn)

	# 第一次读回超时，短轮询第二次直接捞回并返回 200，客户端无感知
	direct = complete(client, turn2, model="gemini-4-hydrogen")
	assert direct.status_code == 200
	assert direct.json()["choices"][0]["message"]["content"] == "recovered reply"
	assert readback_calls == 2

	# 若本轮短轮询全部失败，则返回标准可重试 503，重试同一请求时从 _recover 捞回 200
	turn3 = [*turn2, direct.json()["choices"][0]["message"], message("turn 3")]
	turn3_calls = 0

	async def delayed_completed_turn(client_obj, metadata, prompt_digest):
		nonlocal turn3_calls
		turn3_calls += 1
		if turn3_calls <= 2:
			raise TimeoutError("still timing out")
		return [metadata[0], "rid-3", "rcid-3"], "turn 3 recovered"

	monkeypatch.setattr("task_catchup.completed_turn", delayed_completed_turn)
	unavailable = complete(client, turn3, model="gemini-4-hydrogen")
	assert unavailable.status_code == 503
	assert unavailable.headers.get("retry-after") == "2"
	detail = unavailable.json()["detail"]
	assert detail["code"] == "upstream_unconfirmed"
	assert detail["message"] and detail["request_id"] and detail["cause"]

	recovered = complete(client, turn3, model="gemini-4-hydrogen")
	assert recovered.status_code == 200
	assert recovered.json()["choices"][0]["message"]["content"] == "turn 3 recovered"
	assert len(upstream.calls) == 3


def test_http_chat_model_replays_oversized_history_via_file(relay):
	client, upstream = relay
	big_turn = message("old context " + "x" * main.MAX_HTTP_FRESH_REPLAY_BYTES)
	intro = complete(client, [big_turn], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	reopened = complete(
		client,
		[message("rewritten " + "x" * main.MAX_HTTP_FRESH_REPLAY_BYTES), intro, message("latest question")],
		model="gemini-4-hydrogen",
	)
	assert reopened.status_code == 200, reopened.text
	assert len(upstream.uploaded_files) == 1
	name, body, raw_path = upstream.uploaded_files[0][0]
	assert name == "conversation_history.txt"
	assert "rewritten" in body and "latest question" not in body
	assert "latest question" in upstream.calls[-1][0]
	assert not Path(raw_path).exists()


def test_http_client_disconnect_keeps_background_task_alive_and_joins_inflight(relay, monkeypatch):
	client, upstream = relay
	first = message("turn 1")
	r1 = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]

	entered = asyncio.Event()
	release = asyncio.Event()
	original_generate = upstream.generate_content

	async def slow_generate(prompt, files=None, model=None, gem=None, chat=None,
							temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		entered.set()
		await release.wait()
		return await original_generate(prompt, files, model, gem, chat, temporary, deep_research, extended_thinking, **kwargs)

	monkeypatch.setattr(upstream, "generate_content", slow_generate)
	req = main.ChatCompletionRequest(
		model="gemini-4-hydrogen",
		messages=[first, r1, message("slow turn 2")],
	)
	spec = main.resolve_model_spec(req.model)

	async def scenario():
		first_task = asyncio.create_task(
			main.create_catchup_completion(req, spec, "fake-test-key", "c1", 1, "http://127.0.0.1:18081")
		)
		await entered.wait()
		# 模拟客户端 1 超时断开
		first_task.cancel()
		with pytest.raises(asyncio.CancelledError):
			await first_task
		# 客户端 2 在后台任务还在跑时重试进来，直接等待同一结果，不发第二遍
		second_task = asyncio.create_task(
			main.create_catchup_completion(req, spec, "fake-test-key", "c2", 2, "http://127.0.0.1:18081")
		)
		await asyncio.sleep(0.02)
		release.set()
		res2 = await second_task
		assert res2["choices"][0]["message"]["content"] == "reply 2"
		assert len(upstream.calls) == 2
		# 任务结束后再次重发，直接走本地 receipt 幂等返回
		res3 = await main.create_catchup_completion(req, spec, "fake-test-key", "c3", 3, "http://127.0.0.1:18081")
		assert res3["choices"][0]["message"]["content"] == "reply 2"
		assert len(upstream.calls) == 2

	asyncio.run(scenario())


def test_http_self_heals_divergence_conflict_ambiguous_pending_and_missing_history(relay, monkeypatch):
	client, upstream = relay
	t1 = [message("turn 1")]
	r1 = complete(client, t1, model="gemini-4-hydrogen").json()["choices"][0]["message"]
	t2 = [*t1, r1, message("turn 2")]

	async def fail_once(prompt, files=None, model=None, gem=None, chat=None,
						temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		raise RuntimeError("dropped")

	async def recover_r2(client_obj, metadata, prompt_digest):
		return [metadata[0], "rid-2", "rcid-2"], "recovered turn 2"

	orig_generate = upstream.generate_content
	monkeypatch.setattr(upstream, "generate_content", fail_once)
	monkeypatch.setattr("task_catchup.completed_turn", recover_r2)
	# turn 2 断流后由 _recover 在本轮直接捞回；现在制造一次未立即捞回并跳过的分叉场景
	async def fail_readback(client_obj, metadata, prompt_digest):
		raise TimeoutError("temporary")

	monkeypatch.setattr("task_catchup.completed_turn", fail_readback)
	assert complete(client, t2, model="gemini-4-hydrogen").status_code == 503

	# 客户端跳过 turn 2 回复直接发 turn 3，同时库里把 turn 2 捞回并提交：分叉后自动新开会话返回 200
	monkeypatch.setattr(upstream, "generate_content", orig_generate)
	monkeypatch.setattr("task_catchup.completed_turn", recover_r2)
	diverged = complete(client, [*t2, message("turn 3")], model="gemini-4-hydrogen")
	assert diverged.status_code == 200
	assert upstream.calls[-1][1] == ["", "", ""]

	# history_conflict（整段早期历史被替换且锚点不足）不再 409，直接降级新开会话返回 200
	conflicted = complete(
		client,
		[message("changed 1"), {"role": "assistant", "content": "changed r"}, message("turn 4")],
		model="gemini-4-hydrogen",
	)
	assert conflicted.status_code == 200

	# ambiguous_pending（本地库存在多条相同 request_hash pending）自动选最新并清理多余记录，不报 409
	store = main.get_task_session_store(main.TASK_CATCHUP_DB)
	dup_req = [message("dup question")]
	from task_transcript import Transcript, digest as tdigest
	import hmac, hashlib
	scope = hmac.new(b"fake-test-key", b"gemi2api/task-catchup/v1", hashlib.sha256).hexdigest()
	spec = main.resolve_model_spec("gemini-4-hydrogen")
	req_hash = tdigest([
		"gemini-4-hydrogen", spec.hex_id, spec.mode, spec.feature, spec.think_wire,
		dup_req, None, None, {"tool_calls": False, "task": False},
	])
	input_hash = tdigest([s.to_json() for s in Transcript(dup_req).stamps])
	for idx in range(2):
		store.save(
			session_key=f"dup-key-{idx}",
			pool_scope=scope,
			account_fingerprint=tdigest("account-A"),
			metadata=["cid-dup", f"rid-dup-{idx}", f"rcid-dup-{idx}"],
			tail=[],
			configuration={},
			pending={
				"request_hash": req_hash,
				"input_hash": input_hash,
				"prompt_digest": tdigest("Human: dup question\n\nAssistant: "),
				"model": "gemini-4-hydrogen",
				"reply_options": {"tool_calls": False, "task": False},
				"configuration": {},
				"tail": [],
			},
		)
	monkeypatch.setattr("task_catchup.completed_turn", lambda *a: asyncio.sleep(0, result=(["cid-dup", "rid-ok", "rcid-ok"], "deduped")))
	dedup = complete(client, dup_req, model="gemini-4-hydrogen")
	assert dedup.status_code == 200
	assert dedup.json()["choices"][0]["message"]["content"] == "deduped"

	# missing_history 映射为 400 而非 409
	missing = complete(client, [message("only cursor")], model="gemini-4-hydrogen", previous_response_id="resp_123")
	assert missing.status_code == 400
	assert missing.json()["detail"]["code"] == "missing_history"


def test_http_pa_task_post_send_timeout_preserves_pending_and_reports_cause(relay, monkeypatch):
	client, upstream = relay
	monkeypatch.setattr(main, "COOKIE_STALL_TIMEOUT", 120.0)
	first = message("task step 1")
	r1 = complete(client, [first], model="gemini-4-hydrogen-task")
	assert r1.status_code == 200

	async def pa_timeout_after_send(self, prompt, **kwargs):
		assert max(120, main.COOKIE_STALL_TIMEOUT + 45) == 165
		assert kwargs.get("timeout") == 160.0
		upstream.calls.append((prompt, list(self.metadata) or ["", "", ""], 40))
		if kwargs.get("on_sent"):
			kwargs["on_sent"]()
		raise asyncio.TimeoutError()

	async def fail_readback(client_obj, metadata, prompt_digest):
		raise RuntimeError("readback unavailable")

	monkeypatch.setattr(main.PaTaskSession, "send_message", pa_timeout_after_send)
	monkeypatch.setattr("task_catchup.completed_turn", fail_readback)
	turn2 = [first, r1.json()["choices"][0]["message"], message("task step 2")]
	res = complete(client, turn2, model="gemini-4-hydrogen-task")
	assert res.status_code == 503
	detail = res.json()["detail"]
	assert detail["code"] == "upstream_unconfirmed"
	assert detail["cause"] == "TimeoutError"

	# 原断点挂账仍在，恢复回读后重试同一请求直接捞回 200
	async def ok_readback(client_obj, metadata, prompt_digest):
		return ["cid-1", "rid-2", "rcid-2"], "recovered task reply"

	monkeypatch.setattr("task_catchup.completed_turn", ok_readback)
	res2 = complete(client, turn2, model="gemini-4-hydrogen-task")
	assert res2.status_code == 200
	assert res2.json()["choices"][0]["message"]["content"] == "recovered task reply"


def test_http_tool_turn_suffix_includes_bottom_reminder(relay):
	client, upstream = relay
	upstream.replies.extend([TOOL_REPLY, {"text": "done"}])
	first = [{"role": "system", "content": "sys"}, message("go")]
	r1 = complete(client, first, tools=TOOLS).json()["choices"][0]["message"]
	assert "<caller_tool_interface_reminder>" in upstream.calls[-1][0]
	result = {"role": "tool", "tool_call_id": r1["tool_calls"][0]["id"], "content": "ok"}
	r2 = complete(client, [*first, r1, result], tools=TOOLS)
	assert r2.status_code == 200
	assert "<caller_tool_interface_reminder>" in upstream.calls[-1][0]
	assert upstream.calls[-1][0].endswith("</caller_tool_interface_reminder>\n\nAssistant: ")


def test_http_pa_task_replays_oversized_history_via_file(relay):
	client, upstream = relay
	big_turn = message("old task context " + "x" * main.MAX_HTTP_FRESH_REPLAY_BYTES)
	intro = complete(client, [big_turn], model="gemini-4-hydrogen-task").json()["choices"][0]["message"]
	reopened = complete(
		client,
		[message("rewritten task " + "x" * main.MAX_HTTP_FRESH_REPLAY_BYTES), intro, message("latest task step")],
		model="gemini-4-hydrogen-task",
	)
	assert reopened.status_code == 200, reopened.text
	assert len(upstream.uploaded_files) == 1
	name, body, raw_path = upstream.uploaded_files[0][0]
	assert name == "conversation_history.txt"
	assert "rewritten task" in body and "latest task step" not in body
	assert "latest task step" in upstream.calls[-1][0]
	assert not Path(raw_path).exists()


def test_http_task_catchup_routes_inline_image_to_pa(monkeypatch, tmp_path):
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "chat.sqlite"))
	monkeypatch.setattr(main, "API_KEY", "test-key")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	request = main.ChatCompletionRequest.model_validate({
		"model": "gemini-4-hydrogen-task",
		"messages": [{"role": "user", "content": [
			{"type": "text", "text": "这张图里有什么？"},
			{"type": "image_url", "image_url": {"url": "data:image/png;base64,aW1hZ2U="}},
		]}],
	})
	spec = main.resolve_model_spec(request.model)
	assert spec is not None
	assert main.use_chat_catchup(request, spec, "test-key") is True

	bad_request = main.ChatCompletionRequest.model_validate({
		"model": "gemini-4-hydrogen-task",
		"messages": [{"role": "user", "content": [
			{"type": "image_url", "image_url": {"url": "https://example.invalid/image.png"}},
		]}],
	})
	with pytest.raises(main.HTTPException) as error:
		main.use_chat_catchup(bad_request, spec, "test-key")
	assert error.value.status_code == 400

	system_attachment = main.ChatCompletionRequest.model_validate({
		"model": "gemini-4-hydrogen-task",
		"messages": [
			{"role": "system", "content": [
				{"type": "image_url", "image_url": {"url": "data:image/png;base64,aW1hZ2U="}},
			]},
			message("看图"),
		],
	})
	with pytest.raises(main.HTTPException) as error:
		main.use_chat_catchup(system_attachment, spec, "test-key")
	assert error.value.status_code == 400


def test_http_task_catchup_uploads_only_new_inline_attachments(relay):
	client, upstream = relay
	old_image = {
		"role": "user",
		"content": [
			{"type": "text", "text": "这张图里有什么？"},
			{"type": "image_url", "image_url": {
				"url": "data:image/png;base64,b2xkLWltYWdl", "filename": "old.png"}},
		],
	}
	first_messages = [message("下面会附一张图"), old_image]
	first = complete(client, first_messages)
	assert first.status_code == 200, first.text
	first_answer = first.json()["choices"][0]["message"]
	assert len(upstream.uploaded_files) == 1
	assert upstream.uploaded_files[0][0][0] == "old.png"
	assert "old-image" in upstream.uploaded_files[0][0][1]
	assert not Path(upstream.uploaded_files[0][0][2]).exists()
	assert upstream.calls[-1][1] == ["", "", ""]

	# 完全相同的图文重试命中 receipt，不重新上传或生成。
	first_replay = complete(client, first_messages)
	assert first_replay.status_code == 200
	assert first_replay.json()["choices"][0]["message"] == first_answer
	assert len(upstream.uploaded_files) == 1 and len(upstream.calls) == 1

	# 客户端继续回传整段历史（包括旧图），但这轮只问文字：旧图不应再次上传。
	second = complete(client, [*first_messages, first_answer, message("左下角是什么？")])
	assert second.status_code == 200, second.text
	assert upstream.calls[-1][1][0] == "cid-1"
	assert len(upstream.uploaded_files) == 1

	new_image = {
		"role": "user",
		"content": [
			{"type": "text", "text": "再看这张图"},
			{"type": "image_url", "image_url": {
				"url": "data:image/png;base64,bmV3LWltYWdl", "filename": "new.png"}},
		],
	}
	third = complete(client, [*first_messages, first_answer, message("左下角是什么？"),
		second.json()["choices"][0]["message"], new_image])
	assert third.status_code == 200, third.text
	assert upstream.calls[-1][1][0] == "cid-1"
	assert len(upstream.uploaded_files) == 2
	assert upstream.uploaded_files[-1][0][0] == "new.png"
	assert "new-image" in upstream.uploaded_files[-1][0][1]


def test_pa_task_post_send_failure_waits_then_replays_once_in_fresh_session(relay, monkeypatch):
	import task_catchup

	client, upstream = relay
	sent = []
	original_send = main.PaTaskSession.send_message

	async def fail_after_send(self, prompt, files=None, **kwargs):
		if "提交后断开" not in prompt:
			return await original_send(self, prompt, files=files, **kwargs)
		on_sent = kwargs.get("on_sent")
		assert callable(on_sent)
		on_sent()
		sent.append(prompt)
		upstream.calls.append((prompt, list(self.metadata), 40))
		raise ConnectionError("PA response disconnected after submit")

	monkeypatch.setattr(main.PaTaskSession, "send_message", fail_after_send)
	request_messages = [message("提交后断开只允许挂起，不可重复执行")]
	first = complete(client, request_messages)
	assert first.status_code == 503, first.text
	store = main.get_task_session_store(main.TASK_CATCHUP_DB)
	rows = store.list_scope(main.hmac.new(b"fake-test-key", b"gemi2api/task-catchup/v1", main.hashlib.sha256).hexdigest())
	assert len(rows) == 1
	assert rows[0]["pending"].get("sent") is True
	assert len(sent) == 1

	second = complete(client, request_messages)
	assert second.status_code == 503, second.text
	assert second.json()["detail"]["code"] == "upstream_unconfirmed_no_cid"
	assert second.json()["detail"]["retry_after_seconds"] > 0
	assert second.headers["retry-after"] == str(second.json()["detail"]["retry_after_seconds"])
	assert len(sent) == 1
	assert len(upstream.calls) == 1

	# Treat the wait window as elapsed: reserve one retry and submit the same history
	# into a fresh chat. Its uncertain result exhausts the one-shot retry budget.
	monkeypatch.setattr(task_catchup, "UNKNOWN_CID_RETRY_SECONDS", 0)
	retry = complete(client, request_messages)
	assert retry.status_code == 502, retry.text
	assert retry.json()["detail"]["code"] == "unknown_cid_retry_exhausted"
	assert len(sent) == 2
	assert len(upstream.calls) == 2
	assert all(not call[1] for call in upstream.calls)

	final = complete(client, request_messages)
	assert final.status_code == 502, final.text
	assert final.json()["detail"]["code"] == "unknown_cid_retry_exhausted"
	assert len(sent) == 2
	assert len(upstream.calls) == 2

	# 相同请求仍被保护；不同请求使用独立会话，不被这条未知结果挂账挡住。
	third = complete(client, [message("这是另一个独立请求")])
	assert third.status_code == 200, third.text
	assert len(sent) == 2
	assert len(upstream.calls) == 3


def test_reserved_unknown_cid_retry_survives_pre_submit_failure(relay, monkeypatch):
	import task_catchup

	client, upstream = relay
	original_send = main.PaTaskSession.send_message
	phase = {"value": "initial"}
	actual_submissions = []

	async def fail_at_phase(self, prompt, files=None, **kwargs):
		on_sent = kwargs["on_sent"]
		if phase["value"] == "pre_submit":
			phase["value"] = "post_submit"
			raise ConnectionError("failed before Task submit")
		on_sent()
		actual_submissions.append(list(self.metadata))
		upstream.calls.append((prompt, list(self.metadata), 40))
		raise ConnectionError("Task response disconnected after submit")

	monkeypatch.setattr(main.PaTaskSession, "send_message", fail_at_phase)
	monkeypatch.setattr(task_catchup, "UNKNOWN_CID_RETRY_SECONDS", 0)
	request_messages = [message("恢复重试预留后仍只允许提交一次")]
	first = complete(client, request_messages)
	assert first.status_code == 503
	assert first.json()["detail"]["code"] == "upstream_unconfirmed_no_cid"
	assert len(actual_submissions) == 1

	phase["value"] = "pre_submit"
	second = complete(client, request_messages)
	assert second.status_code == 502
	assert second.json()["detail"]["code"] == "not_sent"
	store = main.get_task_session_store(main.TASK_CATCHUP_DB)
	scope = main.hmac.new(b"fake-test-key", b"gemi2api/task-catchup/v1", main.hashlib.sha256).hexdigest()
	pending = next(row["pending"] for row in store.list_scope(scope) if row["pending"])
	assert pending["sent"] is False
	assert pending["new_session_retry_count"] == 1
	assert len(actual_submissions) == 1

	phase["value"] = "post_submit"
	third = complete(client, request_messages)
	assert third.status_code == 502
	assert third.json()["detail"]["code"] == "unknown_cid_retry_exhausted"
	assert len(actual_submissions) == 2
	assert all(not metadata for metadata in actual_submissions)


def test_task_request_ignores_unrelated_legacy_qa_pending(relay):
	client, upstream = relay
	store = main.get_task_session_store(main.TASK_CATCHUP_DB)
	scope = main.hmac.new(b"fake-test-key", b"gemi2api/task-catchup/v1", main.hashlib.sha256).hexdigest()
	request_messages = [message("当前 Task 应正常发出")]
	from task_transcript import Transcript
	input_hash = main.transcript_digest([
		stamp.to_json(include_link_label=False) for stamp in Transcript(request_messages).stamps
	])
	store.save(
		session_key="legacy-qa-without-metadata",
		pool_scope=scope,
		account_fingerprint=main.transcript_digest("account-A"),
		metadata=None,
		tail=[],
		configuration={},
		pending={
			"request_hash": "legacy-qa-request",
			"input_hash": input_hash,
			"prompt_digest": "legacy-qa-prompt",
			"model": "gemini-4-hydrogen",
			"created_at": 1,
			"reply_options": {"tool_calls": False, "task": False},
			"configuration": {},
			"tail": [],
		},
	)

	response = complete(client, request_messages)
	assert response.status_code == 200, response.text
	assert len(upstream.calls) == 1
	assert store.list_scope(scope)[0]["pending"]["model"] == "gemini-4-hydrogen"


@pytest.mark.parametrize("raw, expect_tool_call", [
	(TOOL_REPLY["text"], True),
	("尝试调用工具：\n```tool_call\n{broken json\n```", False),
])
def test_task_stream_buffered_reply_parses_or_records_tool_fence(
		relay, monkeypatch, tmp_path, raw, expect_tool_call):
	client, upstream = relay
	# 关闭 catchup，直接覆盖 Task + stream 的一次性回包路径。
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", "")
	monkeypatch.setattr(main, "API_KEY", "")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	monkeypatch.setenv("GEMINI_UNPARSED_TOOL_CALL_LOG", str(tmp_path / "unparsed.jsonl"))

	async def fake_task(client_obj, prompt, model_spec, *, files=None, gem=""):
		if files:
			upstream.uploaded_files.append([
				(Path(f).name, Path(f).read_bytes().decode("utf-8", errors="replace"), str(f))
				for f in files
			])
		return SimpleNamespace(text=raw, thoughts="", metadata=["buffered-cid"], images=[])

	monkeypatch.setattr(main, "_generate_task_for_client", fake_task)
	upstream.replies.clear()
	response = complete(client, [message(f"请执行工具-{expect_tool_call}")], tools=TOOLS, stream=True)
	result = read_stream(response)
	if expect_tool_call:
		assert result.get("tool_calls")
		assert result["tool_calls"][0]["function"]["name"] == "bash"
		assert "```tool_call" not in result["content"]
	else:
		log_file = tmp_path / "unparsed.jsonl"
		assert log_file.exists()
		entry = json.loads(log_file.read_text(encoding="utf-8").splitlines()[-1])
		assert entry["source"] == "stream_buffered"
		assert raw in entry["raw_text"]


def test_pa_transport_repeated_files_and_session_forwarding(tmp_path, monkeypatch):
	import pa_task_transport as pa
	import pa_task_client as pc

	inner = pa.build_task_inner(
		"zh-CN", 1, 1, "REQ-1", "CTX-1",
		files=[("/contrib_service/ttl_1d/aaa", "a.txt"), ("/contrib_service/ttl_1d/bbb", "b.png")],
	)
	encoded = pa.encode_jspb(inner[0])
	# field 4 (wire tag 0x22) 出现两次，分别对应两个附件
	assert encoded.count(b"/contrib_service/ttl_1d/") == 2
	assert b"a.txt" in encoded and b"b.png" in encoded

	f1 = tmp_path / "note.txt"
	f1.write_text("hello", encoding="utf-8")
	uploaded_calls = []

	async def fake_upload(file_arg, client, push_id, filename=None):
		uploaded_calls.append((Path(file_arg).name, push_id, filename))
		return f"/contrib_service/ttl_1d/{filename}"

	captured = {}

	class FakeChannel:
		async def send(self, msgs, *, on_submit=None):
			captured["msgs"] = msgs
			if on_submit is not None:
				on_submit()
		async def iter_pages(self, timeout=10):
			yield [[0, None]]
		async def end(self):
			return None
		async def terminate(self):
			return None

	monkeypatch.setattr(pc, "upload_file", fake_upload)
	monkeypatch.setattr(pc, "ensure_task_ready", lambda c: asyncio.sleep(0))
	monkeypatch.setattr(pc, "page_credentials", lambda s: asyncio.sleep(0, result=("k", "t")))
	monkeypatch.setattr(pc, "open_channel", lambda *a, **kw: asyncio.sleep(0, result=FakeChannel()))
	monkeypatch.setattr(pa, "frame_kind", lambda _v: ("end", None))

	async def fake_read_back(client, cid, delays, text, thoughts, rid=""):
		return "done", "", cid or "cid-x", []

	monkeypatch.setattr(pc, "_read_back", fake_read_back)
	fake_client = SimpleNamespace(
		client=object(),
		_live_client=object(),
		push_id="push-123",
		language="zh-CN",
		build_label="bl",
		usage_info={"tier": {"label": "PRO"}},
	)
	sess = main.PaTaskSession(fake_client, model_hash="56fdd199312815e2")
	out = asyncio.run(sess.send_message("check file", files=[str(f1)]))
	assert out.text == "done"
	assert uploaded_calls == [("note.txt", "push-123", "note.txt")]
	inner_sent = captured["msgs"][0][0][7][4][0]
	assert list(inner_sent[0][3]) == [[["/contrib_service/ttl_1d/note.txt"], "note.txt"]]


def test_http_upstream_unconfirmed_clean_none_keeps_pending_and_recovers_without_resend(relay, monkeypatch):
	client, upstream = relay
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	async def timeout_generate(prompt, files=None, model=None, gem=None, chat=None,
							   temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		raise TimeoutError()

	readback_calls = 0

	async def generating_then_done(client_obj, metadata, prompt_digest):
		nonlocal readback_calls
		readback_calls += 1
		if readback_calls <= 4:
			# 上游仍在生成中，completed_turn 返回 None（不是没发出去）
			return None
		return [metadata[0], "rid-2", "rcid-2"], "slow turn 2 reply"

	monkeypatch.setattr(upstream, "generate_content", timeout_generate)
	monkeypatch.setattr("task_catchup.completed_turn", generating_then_done)

	# 第 1 次超时：readback_delays 轮询 2 次均返回 None -> 保留挂账，返回 503
	first_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert first_503.status_code == 503
	assert first_503.json()["detail"]["code"] == "upstream_unconfirmed"
	assert len(upstream.calls) == 2

	# 第 2 次重试：依然还在生成（readback_calls 3、4 均返回 None）-> 仍保留挂账且不重发
	second_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert second_503.status_code == 503
	assert second_503.json()["detail"]["code"] == "upstream_unconfirmed"
	assert len(upstream.calls) == 2

	# 第 3 次重试：上游已生成完 -> 直接捞回 200，全程只发过一次 turn 2
	recovered = complete(client, turn2, model="gemini-4-hydrogen")
	assert recovered.status_code == 200
	assert recovered.json()["choices"][0]["message"]["content"] == "slow turn 2 reply"
	assert len(upstream.calls) == 2


def test_http_upstream_thinking_does_not_auto_resend_after_timeout(relay, monkeypatch):
	client, upstream = relay
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	async def timeout_generate(prompt, files=None, model=None, gem=None, chat=None,
						   temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		raise TimeoutError()

	async def still_thinking(client_obj, metadata, prompt_digest):
		return None

	monkeypatch.setattr(upstream, "generate_content", timeout_generate)
	monkeypatch.setattr("task_catchup.completed_turn", still_thinking)
	monkeypatch.setattr(main.ChatCatchupRequest, "readback_delays", (0.0, 0.0))

	first_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert first_503.status_code == 503
	assert len(upstream.calls) == 2

	# 时间经过也不能证明上游没收到：同一请求继续读回，不能再提交一次。
	second_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert second_503.status_code == 503
	assert len(upstream.calls) == 2

def test_pa_task_retries_uplink_502_before_on_sent_and_never_resends_after(monkeypatch):
	import pa_task_client as pc
	import pa_task_transport as pa

	attempts = 0
	sent_marks = 0

	async def fake_once(client, prompt, **kwargs):
		nonlocal attempts
		attempts += 1
		if attempts == 1:
			raise pa.PaError("processSession 握手 HTTP 502")
		if kwargs.get("on_sent"):
			kwargs["on_sent"]()
		return SimpleNamespace(text="pa ok", thoughts="", images=[], metadata=["cid-1", "rid-1", "rcid-1"])

	monkeypatch.setattr(pc, "_generate_task_once", fake_once)
	fake_client = SimpleNamespace(client=SimpleNamespace(cookies={}), auto_refresh=False)
	pc._PAGE_CREDENTIALS[pc._session_cache_key(fake_client.client)] = (0.0, "k", "t")

	def _mark():
		nonlocal sent_marks
		sent_marks += 1

	out = asyncio.run(pc.generate_task(fake_client, "hello", on_sent=_mark))
	assert out.text == "pa ok"
	assert attempts == 2
	assert sent_marks == 1
	assert pc._session_cache_key(fake_client.client) in pc._PAGE_CREDENTIALS

	# 若 on_sent 已触发后才抛 502/断连，绝不重投（交给上层回读）
	post_send_attempts = 0

	async def fail_after_sent(client, prompt, **kwargs):
		nonlocal post_send_attempts
		post_send_attempts += 1
		if kwargs.get("on_sent"):
			kwargs["on_sent"]()
		raise pa.PaError("processSession 下行 HTTP 502")

	monkeypatch.setattr(pc, "_generate_task_once", fail_after_sent)
	with pytest.raises(pa.PaError, match="下行 HTTP 502"):
		asyncio.run(pc.generate_task(fake_client, "hello", on_sent=_mark))
	assert post_send_attempts == 1


def test_http_stream_emits_keepalive_and_recovers_in_stream_without_503(relay, monkeypatch):
	client, upstream = relay
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	monkeypatch.setattr(main, "STREAM_PREBUFFER_SECONDS", 0.02)
	monkeypatch.setattr(main, "STREAM_MAX_PREBUFFER_SECONDS", 0.05)
	monkeypatch.setattr(main, "STREAM_KEEPALIVE_INTERVAL", 0.02)
	monkeypatch.setattr(main, "STREAM_RECOVERY_WINDOW", 2.0)

	# 模拟首轮生成直接超时（upstream_unconfirmed），但后台挂账保留，流内自动心跳捞回
	async def slow_timeout_generate(prompt, files=None, model=None, gem=None, chat=None,
									temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		await asyncio.sleep(0.08)
		raise TimeoutError()

	poll_count = 0

	async def slow_then_ready(client_obj, metadata, prompt_digest):
		nonlocal poll_count
		poll_count += 1
		if poll_count <= 2:
			return None
		return [metadata[0], "rid-2", "rcid-2"], "stream recovered reply"

	monkeypatch.setattr(upstream, "generate_content", slow_timeout_generate)
	monkeypatch.setattr("task_catchup.completed_turn", slow_then_ready)

	res = complete(client, turn2, model="gemini-4-hydrogen", stream=True)
	assert res.status_code == 200
	assert ": keepalive" in res.text
	parsed = read_stream(res)
	assert parsed["content"] == "stream recovered reply"
	assert len(upstream.calls) == 2


def test_stream_does_not_loop_when_upstream_unconfirmed_discarded_pending(relay, monkeypatch):
	client, upstream = relay
	monkeypatch.setattr(main, "STREAM_PREBUFFER_SECONDS", 0.01)
	monkeypatch.setattr(main, "STREAM_MAX_PREBUFFER_SECONDS", 0.02)
	monkeypatch.setattr(main, "STREAM_KEEPALIVE_INTERVAL", 0.02)
	monkeypatch.setattr(main, "STREAM_RECOVERY_WINDOW", 2.0)

	calls = 0

	async def first_turn_timeout(prompt, files=None, model=None, gem=None, chat=None,
								 temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		nonlocal calls
		calls += 1
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		await asyncio.sleep(0.05)
		raise TimeoutError()

	monkeypatch.setattr(upstream, "generate_content", first_turn_timeout)
	res = complete(client, [message("hello")], model="gemini-4-hydrogen", stream=True)
	assert res.status_code == 200
	assert '"code": "upstream_unconfirmed"' in res.text
	assert calls == 1


def test_not_sent_timeout_drops_wedged_client_without_cooling_slot(monkeypatch, tmp_path):
	import cookie_pool
	from cookie_pool import CookieEntry, CookiePool

	class _WedgedThenOkClient:
		instances = []

		def __init__(self, psid, psidts, *args, **kwargs):
			self.psid = psid
			self.psidts = psidts
			self.closed = False
			self.timeout = 450.0
			self.watchdog_timeout = 120.0
			self.auto_refresh = False
			self.account_status = type("S", (), {"name": "AVAILABLE"})()
			self.client = type("HTTP", (), {"stream": lambda *a, **kw: None})()
			_WedgedThenOkClient.instances.append(self)

		async def init(self, timeout=None, **kwargs):
			return None

		async def close(self):
			self.closed = True

		def start_chat(self, model=None, metadata=None):
			parent = self

			class _Chat:
				def __init__(self):
					self.metadata = list(metadata or [None, None, None])
					self.cid = self.metadata[0]

				async def send_message(self, prompt, **kwargs):
					raise TimeoutError("wedged before StreamGenerate")

			return _Chat()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _WedgedThenOkClient)
	monkeypatch.setattr(main, "install_wire_shim", lambda client: True)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=1.0)

	async def run():
		worker = main.ChatCatchupRequest(main.get_task_session_store(str(tmp_path / "c.sqlite")), "http://test")
		worker.pool = pool
		try:
			await worker._send(
				[{"role": "user", "content": "hi"}],
				pool_scope="scope",
				model="gemini-4-hydrogen",
				spec=main.resolve_model_spec("gemini-4-hydrogen"),
				tools=None,
				tool_choice=None,
				requires_history=False,
				generation_timeout=5.0,
			)
		except TimeoutError:
			pass

	asyncio.run(run())

	assert pool.slots[0].client is None
	assert pool.slots[0].failures == 0
	assert pool.slots[0].cooldown_until == 0.0
	assert _WedgedThenOkClient.instances[0].closed


def test_compact_tool_definitions_omit_pretty_indentation():
	from gemini_tools import build_tools_instruction

	tools = [{
		"type": "function",
		"function": {
			"name": "read_file",
			"description": "Read a file",
			"parameters": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]},
		},
	}]
	top, _ = build_tools_instruction(tools)
	assert '{"name":"read_file"' in top
	assert '\n  "name"' not in top


def test_fresh_replay_over_inline_limit_uses_file_upload_and_single_turn_falls_back(tmp_path, monkeypatch):
	from contextlib import contextmanager
	from cookie_pool import CookieEntry, CookiePool
	import cookie_pool

	sent_calls = []
	current_verify = [None]

	@contextmanager
	def _fake_observe(fn):
		prev = current_verify[0]
		current_verify[0] = fn
		try:
			yield
		finally:
			current_verify[0] = prev

	class _OkClient:
		account_status = type("S", (), {"name": "AUTHENTICATED"})()
		auto_refresh = False

		def __init__(self, *a, **kw): pass
		async def init(self, **kw): return None
		async def close(self): return None
		def start_chat(self, model=None, metadata=None):
			class _Chat:
				def __init__(self):
					self.metadata = list(metadata or [None, None, None])
					self.cid = self.metadata[0]
				async def send_message(self, prompt, files=None, **kw):
					sent_calls.append((prompt, list(files or ())))
					payload = json.dumps([None, json.dumps([[prompt], None, list(self.metadata[:3]), *([None] * 47)])])
					header = json.dumps([None, None, None, None, main.resolve_model_spec("gemini-4-hydrogen").hex_id])
					if current_verify[0]:
						current_verify[0]({"data": {"f.req": payload}, "headers": {main.MODEL_HEADER_KEY: header}})
					self.metadata = ["c_ok", "r_ok", "rc_ok"]
					self.cid = "c_ok"
					return type("Out", (), {"text": "ok", "thoughts": "", "metadata": list(self.metadata), "images": []})()
			return _Chat()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _OkClient)
	monkeypatch.setattr(main, "install_wire_shim", lambda client: True)
	monkeypatch.setattr(main, "observe_generation", _fake_observe)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=1.0)
	store = main.get_task_session_store(str(tmp_path / "c.sqlite"))

	async def run():
		# 1) Multi-turn > 64KB triggers conversation_history.txt upload
		w1 = main.ChatCatchupRequest(store, "http://test")
		w1.pool = pool
		msgs = []
		for i in range(10):
			msgs.append({"role": "user", "content": f"u{i}: " + ("a" * 4000)})
			msgs.append({"role": "assistant", "content": f"a{i}: " + ("b" * 4000)})
		msgs.append({"role": "user", "content": "latest"})
		await w1._send(msgs, pool_scope="s1", model="gemini-4-hydrogen", spec=main.resolve_model_spec("gemini-4-hydrogen"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert w1.stats.get("replay_via_file") is True
		assert sent_calls[-1][1] and sent_calls[-1][1][0].endswith("conversation_history.txt")

		# 2) Single-turn > 64KB but <= 256KB falls back cleanly to inline without 413
		w2 = main.ChatCatchupRequest(store, "http://test")
		w2.pool = pool
		await w2._send([{"role": "user", "content": "solo " + ("z" * 70000)}], pool_scope="s2", model="gemini-4-hydrogen", spec=main.resolve_model_spec("gemini-4-hydrogen"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert not w2.stats.get("replay_via_file")
		assert sent_calls[-1][1] == []

	asyncio.run(run())


def test_upstream_soft_error_retries_and_never_poisons_checkpoint(tmp_path, monkeypatch):
	from contextlib import contextmanager
	from cookie_pool import CookieEntry, CookiePool
	import cookie_pool

	current_verify = [None]
	replies = [
		"I'm having a hard time fulfilling your request. Can I help you with something else instead?",
		"real answer",
		"I seem to be encountering an error. Can I try something else for you?",
		"Sorry, something went wrong. Please try your request again.",
	]

	@contextmanager
	def _fake_observe(fn):
		prev = current_verify[0]
		current_verify[0] = fn
		try:
			yield
		finally:
			current_verify[0] = prev

	class _SoftErrClient:
		account_status = type("S", (), {"name": "AUTHENTICATED"})()
		auto_refresh = False

		def __init__(self, *a, **kw): pass
		async def init(self, **kw): return None
		async def close(self): return None
		def start_chat(self, model=None, metadata=None):
			class _Chat:
				def __init__(self):
					self.metadata = list(metadata or [None, None, None])
					self.cid = self.metadata[0]
				async def send_message(self, prompt, **kw):
					payload = json.dumps([None, json.dumps([[prompt], None, list(self.metadata[:3]), *([None] * 47)])])
					header = json.dumps([None, None, None, None, main.resolve_model_spec("gemini-4-hydrogen").hex_id])
					if current_verify[0]:
						current_verify[0]({"data": {"f.req": payload}, "headers": {main.MODEL_HEADER_KEY: header}})
					text = replies.pop(0)
					self.metadata = ["c_poison", "r_1", "rc_1"]
					self.cid = "c_poison"
					return type("Out", (), {"text": text, "thoughts": "", "metadata": list(self.metadata), "images": []})()
			return _Chat()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _SoftErrClient)
	monkeypatch.setattr(main, "install_wire_shim", lambda client: True)
	monkeypatch.setattr(main, "observe_generation", _fake_observe)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a")], init_timeout=1.0)
	store = main.get_task_session_store(str(tmp_path / "c.sqlite"))

	async def run():
		# 1) First attempt soft-errors, retry succeeds -> returns real answer
		w1 = main.ChatCatchupRequest(store, "http://test")
		w1.pool = pool
		out = await w1._send([{"role": "user", "content": "hi"}], pool_scope="s1", model="gemini-4-hydrogen", spec=main.resolve_model_spec("gemini-4-hydrogen"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert out["choices"][0]["message"]["content"] == "real answer"

		from task_catchup import UpstreamSoftError
		# 2) Both attempts soft-error -> raises, drops client, does not commit receipt
		w2 = main.ChatCatchupRequest(store, "http://test")
		w2.pool = pool
		with pytest.raises(UpstreamSoftError, match="Upstream soft error"):
			await w2._send([{"role": "user", "content": "hi2"}], pool_scope="s2", model="gemini-4-hydrogen", spec=main.resolve_model_spec("gemini-4-hydrogen"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert pool.slots[0].client is None
		assert store.list_scope("s2") == []

	asyncio.run(run())


def test_quota_exhausted_switches_account_and_replays_fresh_session(tmp_path, monkeypatch):
	import time
	from contextlib import contextmanager
	from gemini_webapi.exceptions import UsageLimitExceededError
	from cookie_pool import CookieEntry, CookiePool, CookiePoolUnavailable
	import cookie_pool

	current_verify = [None]
	sent_calls = []

	@contextmanager
	def _fake_observe(fn):
		prev = current_verify[0]
		current_verify[0] = fn
		try:
			yield
		finally:
			current_verify[0] = prev

	class _MultiClient:
		account_status = type("S", (), {"name": "AUTHENTICATED"})()
		auto_refresh = False

		def __init__(self, psid, *a, **kw):
			self.psid = psid
		async def init(self, **kw): return None
		async def close(self): return None
		def start_chat(self, model=None, metadata=None):
			psid = self.psid
			class _Chat:
				def __init__(self):
					self.metadata = list(metadata or [None, None, None])
					self.cid = self.metadata[0]
				async def send_message(self, prompt, files=None, **kw):
					sent_calls.append((psid, prompt, list(files or ())))
					payload = json.dumps([None, json.dumps([[prompt], None, list(self.metadata[:3]), *([None] * 47)])])
					header = json.dumps([None, None, None, None, main.resolve_model_spec("gemini-4-hydrogen").hex_id])
					if current_verify[0]:
						current_verify[0]({"data": {"f.req": payload}, "headers": {main.MODEL_HEADER_KEY: header}})
					# psid-a 第一轮成功建断点，第二轮命中额度满
					if psid == "psid-a" and self.metadata[0] is not None:
						raise UsageLimitExceededError("Usage limit exceeded for flash")
					cid = f"c_{psid}"
					rid = f"r_{len(sent_calls)}"
					self.metadata = [cid, rid, f"rc_{len(sent_calls)}"]
					self.cid = cid
					return type("Out", (), {"text": f"reply from {psid}", "thoughts": "", "metadata": list(self.metadata), "images": []})()
			return _Chat()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _MultiClient)
	monkeypatch.setattr(main, "install_wire_shim", lambda client: True)
	monkeypatch.setattr(main, "observe_generation", _fake_observe)
	monkeypatch.setattr(main, "HYDROGEN_FREE_ONLY", True)
	pool = CookiePool([CookieEntry("psid-a", "ts-a", "a"), CookieEntry("psid-b", "ts-b", "b")], init_timeout=1.0, cooldown_wait=0.0)
	pool.slots[0].tier = "free"
	pool.slots[1].tier = "free"
	store = main.get_task_session_store(str(tmp_path / "q.sqlite"))
	spec = main.resolve_model_spec("gemini-4-hydrogen")

	async def run():
		# Turn 1 lands on psid-a
		w1 = main.ChatCatchupRequest(store, "http://test")
		w1.pool = pool
		out1 = await w1._send([{"role": "user", "content": "turn 1"}], pool_scope="s1", model="gemini-4-hydrogen", spec=spec, tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert out1["choices"][0]["message"]["content"] == "reply from psid-a"

		# Turn 2 hits quota on psid-a -> cools psid-a, discards pending, switches to psid-b and replays full history
		w2 = main.ChatCatchupRequest(store, "http://test")
		w2.pool = pool
		msgs2 = [
			{"role": "user", "content": "turn 1"},
			{"role": "assistant", "content": "reply from psid-a"},
			{"role": "user", "content": "turn 2"},
		]
		out2 = await w2._send(msgs2, pool_scope="s1", model="gemini-4-hydrogen", spec=spec, tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert out2["choices"][0]["message"]["content"] == "reply from psid-b"
		assert pool.slots[0].quota_cooldown_for("flash") > time.time()
		assert "turn 1" in sent_calls[-1][1] and "turn 2" in sent_calls[-1][1]

		# Turn 3 continues on psid-b via suffix (no error)
		w3 = main.ChatCatchupRequest(store, "http://test")
		w3.pool = pool
		msgs3 = [*msgs2, {"role": "assistant", "content": "reply from psid-b"}, {"role": "user", "content": "turn 3"}]
		out3 = await w3._send(msgs3, pool_scope="s1", model="gemini-4-hydrogen", spec=spec, tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert out3["choices"][0]["message"]["content"] == "reply from psid-b"
		assert w3.stats.get("send_mode") == "suffix"

	asyncio.run(run())


def test_quota_exhausted_free_only_does_not_leak_to_paid_account(tmp_path, monkeypatch):
	from contextlib import contextmanager
	from gemini_webapi.exceptions import UsageLimitExceededError
	from cookie_pool import CookieEntry, CookiePool, CookiePoolUnavailable
	import cookie_pool

	current_verify = [None]

	@contextmanager
	def _fake_observe(fn):
		prev = current_verify[0]
		current_verify[0] = fn
		try:
			yield
		finally:
			current_verify[0] = prev

	called_psids = []

	class _TieredClient:
		account_status = type("S", (), {"name": "AUTHENTICATED"})()
		auto_refresh = False

		def __init__(self, psid, *a, **kw):
			self.psid = psid
		async def init(self, **kw): return None
		async def close(self): return None
		def start_chat(self, model=None, metadata=None):
			psid = self.psid
			class _Chat:
				def __init__(self):
					self.metadata = list(metadata or [None, None, None])
					self.cid = self.metadata[0]
				async def send_message(self, prompt, **kw):
					called_psids.append(psid)
					payload = json.dumps([None, json.dumps([[prompt], None, list(self.metadata[:3]), *([None] * 47)])])
					header = json.dumps([None, None, None, None, main.resolve_model_spec("gemini-4-hydrogen").hex_id])
					if current_verify[0]:
						current_verify[0]({"data": {"f.req": payload}, "headers": {main.MODEL_HEADER_KEY: header}})
					raise UsageLimitExceededError("Usage limit exceeded")
			return _Chat()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _TieredClient)
	monkeypatch.setattr(main, "install_wire_shim", lambda client: True)
	monkeypatch.setattr(main, "observe_generation", _fake_observe)
	monkeypatch.setattr(main, "HYDROGEN_FREE_ONLY", True)
	pool = CookiePool([CookieEntry("psid-free", "ts-f", "free"), CookieEntry("psid-paid", "ts-p", "paid")], init_timeout=1.0, cooldown_wait=0.0)
	pool.slots[0].tier = "free"
	pool.slots[1].tier = "paid"
	store = main.get_task_session_store(str(tmp_path / "q2.sqlite"))

	async def run():
		w = main.ChatCatchupRequest(store, "http://test")
		w.pool = pool
		with pytest.raises(CookiePoolUnavailable):
			await w._send([{"role": "user", "content": "hi"}], pool_scope="s1", model="gemini-4-hydrogen", spec=main.resolve_model_spec("gemini-4-hydrogen"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert called_psids == ["psid-free"]
		assert w.stats.get("session_reason") == "quota_exhausted"

	asyncio.run(run())


def test_hydrogen_task_pa_429_switches_from_free_to_paid(tmp_path, monkeypatch):
	import time
	from cookie_pool import CookieEntry, CookiePool
	import cookie_pool
	import pa_task_transport as pa

	class _PaClient:
		account_status = type("S", (), {"name": "AUTHENTICATED"})()
		auto_refresh = False

		def __init__(self, psid, *a, **kw):
			self.psid = psid
		async def init(self, **kw): return None
		async def close(self): return None

	async def fake_pa_send(self, prompt, **kwargs):
		on_sent = kwargs.get("on_sent")
		if callable(on_sent):
			on_sent()
		if self.geminiclient.psid == "psid-free":
			raise pa.PaError("Task 通道返回状态 429: RESOURCE_EXHAUSTED")
		rid = f"rid-paid-{len(self._metadata)}-{int(time.time() * 1000)}"
		self._metadata = ["cid-paid", rid, "rcid-paid"]
		return type("Out", (), {"text": "task ok on paid", "thoughts": "", "metadata": list(self.metadata), "images": []})()

	monkeypatch.setattr(cookie_pool, "GeminiClient", _PaClient)
	monkeypatch.setattr(main, "ensure_task_ready", lambda client: asyncio.sleep(0))
	monkeypatch.setattr(main.PaTaskSession, "send_message", fake_pa_send)
	monkeypatch.setattr(main, "HYDROGEN_FREE_ONLY", True)
	pool = CookiePool([CookieEntry("psid-free", "ts-f", "free"), CookieEntry("psid-paid", "ts-p", "paid")], init_timeout=1.0, cooldown_wait=0.0)
	pool.slots[0].tier = "free"
	pool.slots[1].tier = "paid"
	store = main.get_task_session_store(str(tmp_path / "q3.sqlite"))

	async def run():
		w = main.ChatCatchupRequest(store, "http://test")
		w.pool = pool
		out = await w._send([{"role": "user", "content": "run task"}], pool_scope="s1", model="gemini-4-hydrogen-task", spec=main.resolve_model_spec("gemini-4-hydrogen-task"), tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0)
		assert out["choices"][0]["message"]["content"] == "task ok on paid"
		assert pool.slots[0].quota_cooldown_for("flash") > time.time()
		assert store.list_scope("s1")[0]["metadata"][0] == "cid-paid"

		# Next continuation after original account is already in quota cooldown skips straight to paid
		w2 = main.ChatCatchupRequest(store, "http://test")
		w2.pool = pool
		out2 = await w2._send(
			[{"role": "user", "content": "run task"}, {"role": "assistant", "content": "task ok on paid"}, {"role": "user", "content": "next"}],
			pool_scope="s1", model="gemini-4-hydrogen-task", spec=main.resolve_model_spec("gemini-4-hydrogen-task"),
			tools=None, tool_choice=None, requires_history=False, generation_timeout=5.0,
		)
		assert out2["choices"][0]["message"]["content"] == "task ok on paid"

	asyncio.run(run())


def test_unparseable_tool_call_returns_raw_records_log_and_resumes(relay, monkeypatch, tmp_path):
	log_file = tmp_path / "unparsed.jsonl"
	monkeypatch.setenv("GEMINI_UNPARSED_TOOL_CALL_LOG", str(log_file))
	client, upstream = relay
	bad_raw = "我试试：\n```tool_call\n{completely broken not json\n```"
	upstream.replies[:] = [{"text": bad_raw}, {"text": "收到，我重写。"}]

	first = [message("写个文件")]
	res1 = complete(client, first, tools=TOOLS)
	assert res1.status_code == 200, res1.text
	msg1 = res1.json()["choices"][0]["message"]
	assert "completely broken not json" in msg1["content"]
	assert "tool_calls" not in msg1
	assert log_file.exists()
	records = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
	assert len(records) == 1 and records[0]["raw_text"] == bad_raw

	# 客户端对退回的原文做了首尾去空/换行折叠微调后继续追问，依然命中同一条原会话 cid-1
	tweaked_msg1 = {"role": "assistant", "content": "  " + msg1["content"].replace("\n", "  \n ") + "  "}
	res2 = complete(client, [*first, tweaked_msg1, message("格式不对，重发")], tools=TOOLS)
	assert res2.status_code == 200, res2.text
	assert res2.json()["choices"][0]["message"]["content"] == "收到，我重写。"
	assert upstream.calls[-1][1][0] == "cid-1"


def test_empty_readback_discards_pending_and_reports_502_not_prior_unconfirmed(relay, monkeypatch):
	import hashlib, hmac
	client, upstream = relay
	first = [message("第一轮")]
	r1 = complete(client, first, model="gemini-4-hydrogen").json()["choices"][0]["message"]

	async def drop_generate(prompt, files=None, model=None, gem=None, chat=None,
							temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		inner = [None] * 81
		inner[0], inner[2] = [prompt], list(chat.metadata)
		upstream.client.stream(
			"POST", "https://gemini.google.com/StreamGenerate",
			data={"f.req": json.dumps([None, json.dumps(inner)])},
			headers={main.MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
		)
		raise RuntimeError("dropped")

	async def empty_completed_turn(client_obj, metadata, prompt_digest):
		return [metadata[0], "rid-empty", "rcid-empty"], ""

	monkeypatch.setattr(upstream, "generate_content", drop_generate)
	monkeypatch.setattr("task_catchup.completed_turn", empty_completed_turn)
	turn2 = [*first, r1, message("第二轮")]
	resp = complete(client, turn2, model="gemini-4-hydrogen")
	assert resp.status_code == 502
	assert resp.json()["detail"]["code"] == "empty_upstream_response"

	# 挂账已清理：后续不会永久卡死在 prior_request_unconfirmed
	scope = hmac.new(b"fake-test-key", b"gemi2api/task-catchup/v1", hashlib.sha256).hexdigest()
	store = main.get_task_session_store(str(main.TASK_CATCHUP_DB))
	heads = store.list_scope(scope)
	assert all(h["pending"] is None for h in heads)


@pytest.mark.parametrize('receipt_version', ['placeholder', 'domain', 'path'])
@pytest.mark.parametrize('history_version', ['placeholder', 'domain', 'path'])
def test_link_label_receipt_and_followup_keep_original_cid(relay, monkeypatch, receipt_version, history_version):
	import task_transcript

	client, upstream = relay
	url = 'https://docs.example.org/guide?q=1#top'
	versions = {kind: f'查阅 [{label}]({url})。' for kind, label in (
		('placeholder', 'invalid URL'), ('domain', 'docs.example.org'), ('path', 'guide'),
	)}
	upstream.replies[:] = [{'text': '你好'}, {'text': versions['placeholder']}, {'text': '接着讲'}]
	first = [message('你好')]
	intro = complete(client, first).json()['choices'][0]['message']
	second = [*first, intro, message('给我资料链接')]

	with monkeypatch.context() as previous:
		if receipt_version != 'path':
			previous.setattr(main, 'postprocess_text', lambda text: versions[receipt_version])
			previous.setattr(main, 'repair_link_labels', lambda text: text)
			previous.setattr(task_transcript, 'link_label_variants', lambda text: ())
		response = complete(client, second)
		assert response.status_code == 200, response.text
		assert response.json()['choices'][0]['message']['content'] == versions[receipt_version]

	replayed = read_stream(complete(client, second, stream=True))
	assert replayed['content'] == versions['domain' if receipt_version == 'domain' else 'path']
	assert len(upstream.calls) == 2

	history = {**replayed, 'content': versions[history_version]}
	reply = read_stream(complete(client, [*second, history, message('请接着讲')], stream=True))
	assert reply['content'] == '接着讲'
	assert len(upstream.calls) == 3
	assert upstream.calls[-1][1][0] == 'cid-1'
	assert '给我资料链接' not in upstream.calls[-1][0]


def test_local_path_link_label_and_catchup(relay):
	client, upstream = relay
	path = '/mnt/data/code/namehere/aiway/2api-kit/gateway/config.py'
	old = f'[invalid URL]({path})'
	upstream.replies[:] = [{'text': old}, {'text': '配置说明'}]
	first = [message('配置文件在哪？')]
	reply = read_stream(complete(client, first, stream=True))
	assert reply['content'] == f'[config.py]({path})'
	assert read_stream(complete(client, [*first, {**reply, 'content': old}, message('解释一下')], stream=True))['content'] == '配置说明'
	assert [call[1][0] for call in upstream.calls] == ['', 'cid-1']


@pytest.mark.parametrize('tools', [None, TOOLS])
@pytest.mark.parametrize('url, label', [('https://docs.example.org/guide?q=%2F&v=2', 'guide'), ('gateway/app.py', 'app.py')])
def test_direct_stream_repairs_link_label_split_across_chunks(relay, monkeypatch, tools, url, label):
	client, upstream = relay
	monkeypatch.setattr(main, 'TASK_CATCHUP_DB', '')
	prefix = '前文 ' * 200

	async def generate_stream(*args, **kwargs):
		for piece in (f'{prefix}[inval', f'id URL]({url[:10]}', f'{url[10:]})。'):
			yield SimpleNamespace(text_delta=piece, metadata=['cid-1', 'rid-1', 'rcid-1'])

	monkeypatch.setattr(upstream, 'generate_content_stream', generate_stream)
	response = complete(client, [message('帮我找资料')], model='gemini-4-hydrogen', stream=True, tools=tools)
	assert read_stream(response)['content'] == f'{prefix}[{label}]({url})。'


def test_completed_turn_distinguishes_absent_vs_thinking():
	import task_readback
	from task_transcript import digest

	assert main.ChatCatchupRequest is not None
	import task_catchup
	assert task_catchup.PENDING_STALE_SECONDS == 180.0

	def _rpc_response(turns):
		inner = json.dumps([turns])
		outer = [["wrb.fr", "hNvQHb", inner]]
		return SimpleNamespace(text=")]}'\n" + json.dumps(outer))

	class _FakeClient:
		def __init__(self, turns):
			self._turns = turns

		async def _batch_execute(self, *args, **kwargs):
			return _rpc_response(self._turns)

		def _parse_candidate(self, candidate, cid, rid, rcid):
			return "done reply", []

	prompt = "hello turn 2"
	p_digest = digest(prompt)
	prev = ["cid-1", "rid-1", "rcid-1"]

	# 1) 最新一轮仍是旧 rid-1 -> 确认提问压根没送进去 -> ABSENT
	old_turn = [["cid-1", "rid-1"], None, [["first"]], [[["rcid-1"]]]]
	res_absent = asyncio.run(task_readback.completed_turn(_FakeClient([old_turn]), prev, p_digest))
	assert res_absent is task_readback.ABSENT

	# 2) 新提问已落进会话但候选尚未完结（正在思考） -> None
	thinking_turn = [["cid-1", "rid-2"], None, [[prompt]], [[["rcid-2", None, None, None, None, None, None, None, [1]]]]]
	res_thinking = asyncio.run(task_readback.completed_turn(_FakeClient([thinking_turn, old_turn]), prev, p_digest))
	assert res_thinking is None

	# 3) 候选已完结（status == 2） -> 返回结果
	done_turn = [["cid-1", "rid-2"], None, [[prompt]], [[["rcid-2", None, None, None, None, None, None, None, [2]]]]]
	res_done = asyncio.run(task_readback.completed_turn(_FakeClient([done_turn, old_turn]), prev, p_digest))
	assert res_done == ([["cid-1", "rid-2", "rcid-2"][0], "rid-2", "rcid-2"], "done reply")


def test_http_upstream_unconfirmed_absent_resends_immediately_on_same_session(relay, monkeypatch):
	import task_catchup
	import task_readback

	client, upstream = relay
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	original_generate = upstream.generate_content
	fail_once = True

	async def timeout_once(prompt, files=None, model=None, gem=None, chat=None,
						 temporary=False, deep_research=False, extended_thinking=False, **kwargs):
		nonlocal fail_once
		if fail_once:
			fail_once = False
			inner = [None] * 81
			inner[0], inner[2] = [prompt], list(chat.metadata)
			upstream.client.stream(
				"POST", "https://gemini.google.com/StreamGenerate",
				data={"f.req": json.dumps([None, json.dumps(inner)])},
				headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
			)
			raise TimeoutError()
		return await original_generate(
			prompt, files=files, model=model, gem=gem, chat=chat,
			temporary=temporary, deep_research=deep_research, extended_thinking=extended_thinking, **kwargs,
		)

	async def always_absent(client_obj, metadata, prompt_digest):
		return task_readback.ABSENT

	monkeypatch.setattr(upstream, "generate_content", timeout_once)
	monkeypatch.setattr("task_catchup.completed_turn", always_absent)
	monkeypatch.setattr(task_catchup, "PENDING_STALE_SECONDS", 180.0)

	# 180s 未过期，但 completed_turn 明确返回 ABSENT -> 当场清掉挂账，重试直接在原 cid-1 重发
	first_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert first_503.status_code == 503
	resent = complete(client, turn2, model="gemini-4-hydrogen")
	assert resent.status_code == 200
	assert len(upstream.calls) == 3
	assert upstream.calls[-1][1][0] == "cid-1"


def test_http_upstream_unconfirmed_stale_thinking_switches_account_and_rebuilds_session(monkeypatch, tmp_path):
	import task_catchup

	def _make_upstream(tag):
		class _Upstream:
			def __init__(self):
				self.tag = tag
				self.calls = []
				self.client = SimpleNamespace(stream=self.send)
				self.account_status = SimpleNamespace(name="AVAILABLE")
				self.deleted = []

			def start_chat(self, **kwargs):
				return ChatSession(self, **kwargs)

			def send(self, method, url, **kwargs):
				inner = json.loads(json.loads(kwargs["data"]["f.req"])[1])
				self.calls.append((inner[0][0], inner[2][:3]))

			async def delete_chat(self, cid):
				self.deleted.append(cid)

			async def generate_content(self, prompt, files=None, model=None, gem=None, chat=None,
									   temporary=False, deep_research=False, extended_thinking=False, **kwargs):
				if chat is None:
					chat = self.start_chat(model=model)
				inner = [None] * 81
				inner[0], inner[2] = [prompt], list(chat.metadata)
				self.client.stream(
					"POST", "https://gemini.google.com/StreamGenerate",
					data={"f.req": json.dumps([None, json.dumps(inner)])},
					headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
				)
				if self.tag == "A" and len(self.calls) == 2:
					raise TimeoutError()
				number = len(self.calls)
				chat.metadata = [chat.cid or f"cid-{self.tag}-{number}", f"rid-{self.tag}-{number}", f"rcid-{self.tag}-{number}"]
				return SimpleNamespace(metadata=chat.metadata, text=f"reply-{self.tag}-{number}")
		return _Upstream()

	up_a = _make_upstream("A")
	up_b = _make_upstream("B")
	clients = {"account-A": up_a, "account-B": up_b}

	async def acquire(exclude, requires_paid=False, requires_free=False):
		for psid, up in clients.items():
			if psid not in exclude:
				return SimpleNamespace(
					client=up, psid=psid, label=psid,
					release=lambda: None, succeed=lambda: None, fail=lambda e: None,
				)
		raise task_catchup.CookiePoolUnavailable("none")

	async def pool():
		return SimpleNamespace(
			slots=[SimpleNamespace(entry=SimpleNamespace(psid="account-A")),
				   SimpleNamespace(entry=SimpleNamespace(psid="account-B"))],
			acquire=acquire,
			retry_budget=2,
		)

	async def always_none(client_obj, metadata, prompt_digest):
		return None

	monkeypatch.setattr(main, "API_KEY", "fake-test-key")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "chat.sqlite"))
	monkeypatch.setattr(main, "get_gemini_pool", pool)
	monkeypatch.setattr("task_catchup.completed_turn", always_none)
	monkeypatch.setattr(main.ChatCatchupRequest, "readback_delays", (0.0, 0.01))
	monkeypatch.setattr(task_catchup, "PENDING_STALE_SECONDS", 180.0)

	client = TestClient(main.app, headers={"Authorization": "Bearer fake-test-key"})
	first = message("turn 1")
	seed = complete(client, [first], model="gemini-4-hydrogen").json()["choices"][0]["message"]
	turn2 = [first, seed, message("turn 2")]

	# account-A 的 turn 2 卡死超时（未满 180s）-> 保留挂账并返回 503
	first_503 = complete(client, turn2, model="gemini-4-hydrogen")
	assert first_503.status_code == 503

	# 模拟经过 3 分钟（超过 stale TTL）后再重试 -> 避开 account-A、换 account-B 重建新会话（且不删旧会话）
	monkeypatch.setattr(task_catchup, "PENDING_STALE_SECONDS", 0.0)
	resent = complete(client, turn2, model="gemini-4-hydrogen")
	assert resent.status_code == 200
	assert resent.json()["choices"][0]["message"]["content"] == "reply-B-1"
	assert len(up_a.calls) == 2
	assert up_a.deleted == []
	assert len(up_b.calls) == 1
	assert up_b.calls[0][1] == ["", "", ""]


def test_http_task_catchup_accepts_openai_input_audio(monkeypatch, tmp_path):
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "chat.sqlite"))
	monkeypatch.setattr(main, "API_KEY", "test-key")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	request = main.ChatCompletionRequest.model_validate({
		"model": "gemini-4-hydrogen-task",
		"messages": [{"role": "user", "content": [
			{"type": "text", "text": "这段音频说了什么？"},
			{"type": "input_audio", "input_audio": {"data": "YXVkaW8=", "format": "wav"}},
		]}],
	})
	spec = main.resolve_model_spec(request.model)
	assert spec is not None
	assert main.use_chat_catchup(request, spec, "test-key") is True

	empty = main.ChatCompletionRequest.model_validate({
		"model": "gemini-4-hydrogen-task",
		"messages": [{"role": "user", "content": [
			{"type": "input_audio", "input_audio": {"format": "wav"}},
		]}],
	})
	with pytest.raises(main.HTTPException) as error:
		main.use_chat_catchup(empty, spec, "test-key")
	assert error.value.status_code == 400


def test_relay_path_writes_input_audio_to_temp_file():
	import base64 as _b64
	import os

	text, files = main._message_content_to_text([
		main.ContentItem.model_validate({"type": "text", "text": "听"}),
		main.ContentItem.model_validate({"type": "input_audio", "input_audio": {"data": "YXVkaW8=", "format": "mp3"}}),
	], [])
	assert len(files) == 1 and files[0].endswith(".mp3")
	try:
		assert open(files[0], "rb").read() == _b64.b64decode("YXVkaW8=")
	finally:
		os.unlink(files[0])
	assert "听" in text and "[附件：audio.mp3]" in text


@pytest.mark.parametrize(("item", "expected_mime", "expected_suffix"), [
	({"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,aW1hZ2U="}}, "image/jpeg", ".jpg"),
	({"type": "image_url", "image_url": {"url": "data:image/png;base64,aW1hZ2U="}}, "image/png", ".png"),
	({"type": "file", "file": {"filename": "photo", "file_data": "data:image/jpeg;base64,aW1hZ2U="}}, "image/jpeg", ".jpg"),
	({"type": "document", "document": {"filename": "report", "data": "data:application/pdf;base64,aW1hZ2U="}}, "application/pdf", ".pdf"),
])
def test_data_url_attachments_keep_mime_in_temp_file_suffix(item, expected_mime, expected_suffix):
	import mimetypes
	import os

	_, files = main._message_content_to_text([main.ContentItem.model_validate(item)], [])
	assert len(files) == 1
	try:
		assert files[0].endswith(expected_suffix)
		assert mimetypes.guess_type(files[0])[0] == expected_mime
	finally:
		os.unlink(files[0])
