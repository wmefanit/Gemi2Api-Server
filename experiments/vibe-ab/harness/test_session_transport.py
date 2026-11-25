import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from curl_cffi.requests import AsyncSession
from gemini_webapi import ChatSession

import main
from gemini_models import MODEL_HEADER_KEY, build_model_arg
from gemini_wire import active_spec, install
from session_probe import WireTap, fp, metadata_summary
from session_transport import DirectTransport


MODEL = 'gemini-4-hydrogen-task'
START = [
    {'role': 'system', 'content': 'External client bridge'},
    {'role': 'user', 'content': 'A baseline task that must not be resent'},
]
NEXT = START + [
    {'role': 'assistant', 'content': None, 'tool_calls': [
        {'id': '1', 'function': {'name': 'read_file', 'arguments': '{"path":"README.md"}'}},
        {'id': '2', 'function': {'name': 'run_command', 'arguments': '{"command":"pytest"}'}},
    ]},
    {'role': 'tool', 'tool_call_id': '1', 'name': 'read_file', 'content': 'Readme body'},
    {'role': 'tool', 'tool_call_id': '2', 'name': 'run_command', 'content': 'Exit code: 1\nOutput:\nactual traceback'},
]


class StubClient:
    def __init__(self, tap, spec, fork=False):
        self.calls = []
        self.account_status = SimpleNamespace(name='OFFLINE')
        self.tap = tap
        self.spec = spec
        self.wire_feature = spec.feature
        self.fork = fork

    async def generate_content(self, prompt, chat=None, **kwargs):
        before = list(chat.metadata[:3]) if chat else None
        self.calls.append((prompt, before, kwargs))
        self.tap.frames[:] = [{'upstream_http': 200, 'feature': self.wire_feature,
                               'model_hex': self.spec.hex_id, 'temporary': kwargs['temporary'],
                               'prompt_hash': fp(prompt), 'metadata': metadata_summary(before)}]
        n = len(self.calls)
        cid = f'new-{n}' if chat is None or self.fork else 'kept'
        metadata = [cid, f'R{n}', f'RC{n}']
        if chat is not None:
            chat.metadata = metadata
        return SimpleNamespace(text='stub', metadata=metadata)


def stub_transport(mode, fork=False):
    tr = object.__new__(DirectTransport)
    tr.mode, tr.model = mode, MODEL
    tr.spec = main.resolve_model_spec(MODEL)
    tr.tap = WireTap()
    client = StubClient(tr.tap, tr.spec, fork)
    tr.lease = SimpleNamespace(client=client)
    tr.chat = ChatSession(client, model=build_model_arg(tr.spec)) if mode == 'delta' else None
    return tr, client


def test_first_prompt_identical_then_only_tool_batch_on_delta():
    delta, delta_client = stub_transport('delta')
    replay, replay_client = stub_transport('replay')

    async def exercise():
        for tr in (delta, replay):
            await tr._send(START)
            await tr._send(NEXT)

    asyncio.run(exercise())
    assert delta_client.calls[0][0] == replay_client.calls[0][0]
    assert delta_client.calls[1][1] == ['kept', 'R1', 'RC1']
    assert replay_client.calls[1][1] is None
    sent = delta_client.calls[1][0]
    assert replay_client.calls[1][0].endswith(sent)
    assert 'Readme body' in sent and 'actual traceback' in sent and 'Exit code: 1' in sent
    assert all(s not in sent for s in ('External client bridge', 'baseline task', '```tool_call'))
    assert delta.stats['sent_prompt_bytes'] < replay.stats['sent_prompt_bytes']


def test_delta_sends_only_latest_verifier_feedback():
    delta, client = stub_transport('delta')
    feedback = {'role': 'user', 'content': 'Independent acceptance failed. Fix the regression.'}

    async def exercise():
        await delta._send(START)
        await delta._send(NEXT)
        await delta._send([*NEXT, {'role': 'assistant', 'content': 'Done'}, feedback])

    asyncio.run(exercise())
    prompt, metadata, options = client.calls[-1]
    expected, attachments = main.prepare_conversation([main.Message(**feedback)])
    assert not attachments and prompt == expected
    assert metadata == ['kept', 'R2', 'RC2']
    assert options['current_retry'] == 0


def test_transport_rejects_silent_task_downgrade():
    delta, client = stub_transport('delta')
    client.wire_feature = None
    with pytest.raises(RuntimeError, match='Unexpected upstream request identity'):
        asyncio.run(delta._send(START))


def test_delta_rejects_changed_cid():
    delta, _ = stub_transport('delta', fork=True)

    async def exercise():
        await delta._send(START)
        await delta._send(NEXT)

    with pytest.raises(RuntimeError, match='conversation changed'):
        asyncio.run(exercise())


def wire_input():
    inner = [None] * 81
    inner[0] = ['only new result']
    inner[2] = ['cid', 'rid', 'rcid']
    return {'headers': {MODEL_HEADER_KEY: '[]'}, 'data': {'f.req': json.dumps([None, json.dumps(inner)])}}


def test_wire_tap_captures_task_and_metadata_across_http_replacement(monkeypatch):
    @asynccontextmanager
    async def no_network(self, method, url, **kwargs):
        yield SimpleNamespace(status_code=200)

    monkeypatch.setattr(AsyncSession, 'stream', no_network)
    tap = WireTap()
    spec = main.resolve_model_spec(MODEL)

    async def exercise():
        with tap.installed(), active_spec(spec):
            for connection in (object(), object()):
                async with AsyncSession.stream(connection, 'POST', '/StreamGenerate', **wire_input()):
                    pass

    asyncio.run(exercise())
    assert len(tap.frames) == 2
    for frame in tap.frames:
        assert frame['feature'] == 40 and frame['model_hex'] == spec.hex_id
        assert frame['metadata'] == metadata_summary(['cid', 'rid', 'rcid'])
        assert frame['upstream_http'] == 200 and not frame['temporary']
    assert AsyncSession.stream is no_network


def test_installed_instance_shim_does_not_follow_a_replaced_session():
    class Http:
        def stream(self, method, url, **kwargs):
            return json.loads(json.loads(kwargs['data']['f.req'])[1])[49]

    client = SimpleNamespace(client=Http())
    assert install(client)
    with active_spec(main.resolve_model_spec(MODEL)):
        assert client.client.stream('POST', '/StreamGenerate', **wire_input()) == 40
        client.client = Http()
        assert client.client.stream('POST', '/StreamGenerate', **wire_input()) is None
