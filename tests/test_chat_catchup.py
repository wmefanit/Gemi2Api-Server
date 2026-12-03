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
		number = len(upstream.calls) + 1
		# 和 StreamGenerate 的记录格式对齐：新建会话时 metadata 是空的
		upstream.calls.append((prompt, list(self.metadata) or ["", "", ""], 40))
		if files:
			upstream.uploaded_files.append([(Path(f).name, Path(f).read_text(encoding="utf-8"), str(f)) for f in files])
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
	first = message("task step 1")
	r1 = complete(client, [first], model="gemini-4-hydrogen-task")
	assert r1.status_code == 200

	async def pa_timeout_after_send(self, prompt, **kwargs):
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
		async def send(self, msgs):
			captured["msgs"] = msgs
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
