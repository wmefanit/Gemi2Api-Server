"""HTTP 接线回归，复用 SDK 的 ChatSession 和服务发包检查，替换网络传输。"""

import json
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
			self.client = SimpleNamespace(stream=self.send)
			self.account_status = SimpleNamespace(name="AVAILABLE")

		def start_chat(self, **kwargs):
			return ChatSession(self, **kwargs)

		def send(self, method, url, **kwargs):
			inner = json.loads(json.loads(kwargs["data"]["f.req"])[1])
			self.calls.append((inner[0][0], inner[2][:3], inner[49]))

		async def generate_content(self, prompt, chat, model, temporary, current_retry, **kwargs):
			assert not temporary and current_retry == 0
			inner = [None] * 81
			inner[0], inner[2] = [prompt], list(chat.metadata)
			self.client.stream(
				"POST", "https://gemini.google.com/StreamGenerate",
				data={"f.req": json.dumps([None, json.dumps(inner)])},
				headers={MODEL_HEADER_KEY: model["model_header"][MODEL_HEADER_KEY]},
			)
			number = len(self.calls)
			chat.metadata = [chat.cid or f"cid-{number}", f"rid-{number}", f"rcid-{number}"]
			return SimpleNamespace(metadata=chat.metadata, text=f"reply {number}")

	upstream = Upstream()

	async def acquire(exclude):
		assert "account-A" not in exclude
		return SimpleNamespace(
			client=upstream, psid="account-A", release=lambda: None, succeed=lambda: None,
		)

	async def pool():
		return SimpleNamespace(slots=[SimpleNamespace(entry=SimpleNamespace(psid="account-A"))], acquire=acquire)

	async def ready(client):
		assert client is upstream

	monkeypatch.setattr(main, "API_KEY", "fake-test-key")
	monkeypatch.setattr(main, "TEMPORARY_CHAT", False)
	monkeypatch.setattr(main, "GEM_ID", "")
	monkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "chat.sqlite"))
	monkeypatch.setattr(main, "get_gemini_pool", pool)
	monkeypatch.setattr(main, "ensure_task_ready", ready)
	return TestClient(main.app, headers={"Authorization": "Bearer fake-test-key"}), upstream


def message(text):
	return {"role": "user", "content": text}


def complete(client, messages, **kwargs):
	return client.post("/v1/chat/completions", json={"model": "gemini-4-hydrogen-task", "messages": messages, **kwargs})


def test_http_resumes_same_chat_and_logs_short_fallback(relay, caplog):
	client, upstream = relay
	first = message("prior dialogue")
	seed = complete(client, [first])
	assert seed.status_code == 200, seed.text
	transcript = [first, seed.json()["choices"][0]["message"], message("new suffix")]
	resumed = complete(client, transcript, model="gemini-4-neon", stream=True)
	assert resumed.status_code == 200 and "text/event-stream" in resumed.headers["content-type"]
	assert '"content": "reply 2"' in resumed.text and "data: [DONE]" in resumed.text
	assert upstream.calls == [
		("Human: prior dialogue\n\nAssistant: ", ["", "", ""], 40),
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
