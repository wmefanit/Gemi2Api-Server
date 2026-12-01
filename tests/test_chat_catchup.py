"""HTTP 接线回归，复用 SDK 的 ChatSession 和服务发包检查，替换网络传输。"""

import json
import logging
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

	async def acquire(exclude):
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

	async def pa_send_message(self, prompt, **kwargs):
		# 测试里 PA 通道复用假 Upstream：只记录调用并推进 metadata
		number = len(upstream.calls) + 1
		# 和 StreamGenerate 的记录格式对齐：新建会话时 metadata 是空的
		upstream.calls.append((prompt, list(self.metadata) or ["", "", ""], 40))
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
	assert (blocked.status_code, blocked.json()["detail"]["code"]) == (409, "replay_limit")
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
