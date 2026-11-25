import asyncio
import json
from contextlib import asynccontextmanager
from copy import deepcopy
from io import StringIO
from types import SimpleNamespace

import pytest
from curl_cffi.requests import AsyncSession
from gemini_webapi import ChatSession

import main
from gateway_catchup import CatchupTransport
from gateway_catchup_probe import record_step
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
        self.reply_text = 'stub'
        self.fork = fork

    def start_chat(self, **kwargs):
        return ChatSession(self, **kwargs)

    async def generate_content(self, prompt, chat=None, **kwargs):
        before = list(chat.metadata[:3]) if chat else None
        self.calls.append((prompt, before, kwargs))
        self.tap.frames.append({'upstream_http': 200, 'feature': self.wire_feature,
                                'model_hex': self.spec.hex_id, 'temporary': kwargs['temporary'],
                                'prompt_hash': fp(prompt), 'metadata': metadata_summary(before)})
        n = len(self.calls)
        if chat is not None and not self.fork:
            cid = chat.cid or ('kept' if n == 1 else f'fresh-{n}')
        else:
            cid = f'new-{n}'
        metadata = [cid, f'R{n}', f'RC{n}']
        if chat is not None:
            chat.metadata = metadata
        return SimpleNamespace(text=self.reply_text, metadata=metadata)


def stub_transport(mode, fork=False, transport_class=DirectTransport):
    tr = object.__new__(transport_class)
    tr.mode, tr.model = mode, MODEL
    tr.stats = {}
    tr.spec = main.resolve_model_spec(MODEL)
    tr.tap = WireTap()
    client = StubClient(tr.tap, tr.spec, fork)
    tr.lease = SimpleNamespace(client=client)
    tr.chat = client.start_chat(model=build_model_arg(tr.spec)) if mode == 'delta' else None
    return tr, client


def stub_catchup():
    transport, client = stub_transport('delta', transport_class=CatchupTransport)
    transport.checkpoint = None
    transport.uncertain = False
    return transport, client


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


def test_catchup_imports_both_missing_turns_then_sends_only_the_next_user_message():
    transport, client = stub_catchup()
    gap = [
        {'role': 'user', 'content': 'A note sent to gateway B'},
        {'role': 'assistant', 'content': 'B recorded the note'},
        {'role': 'user', 'content': 'B should inspect the workspace'},
        *NEXT[len(START):],
        {'role': 'assistant', 'content': 'B saw the read and test results'},
        {'role': 'user', 'content': 'A should continue from the test results'},
    ]
    next_user = {'role': 'user', 'content': 'Confirm the next step'}

    async def exercise():
        seed = await transport._send(START)
        assert transport.stats['session_event'] == 'started'
        assert transport.stats['session_reason'] == 'cold_start'
        assert transport.stats['previous_cid'] is None and transport.stats['session_cid'] == fp('kept')
        messages = [*START, seed['choices'][0]['message'], *gap]
        resumed = await transport._send(messages)
        assert transport.stats['session_event'] == 'resumed'
        assert transport.stats['session_reason'] == 'checkpoint_match'
        assert transport.stats['previous_cid'] == transport.stats['session_cid'] == fp('kept')
        assert transport.stats['skipped_messages'] == len(START) + 1
        assert transport.stats['sent_roles'] == [message['role'] for message in gap]
        assert transport.stats['sent_prompt_bytes'] < transport.stats['full_prompt_bytes']
        await transport._send([*messages, resumed['choices'][0]['message'], next_user])

    asyncio.run(exercise())
    expected, _ = main.prepare_conversation([main.Message(**message) for message in gap])
    assert client.calls[1][:2] == (expected, ['kept', 'R1', 'RC1'])
    assert 'A baseline task' not in client.calls[1][0]
    assert '```tool_call' in client.calls[1][0] and 'actual traceback' in client.calls[1][0]
    expected, _ = main.prepare_conversation([main.Message(**next_user)])
    assert client.calls[2][:2] == (expected, ['kept', 'R2', 'RC2'])


def test_catchup_returns_tool_call_and_continues_with_only_its_result():
    transport, client = stub_catchup()
    client.reply_text = '```tool_call\n{"name":"read_file","arguments":{"path":"README.md"}}\n```'

    async def exercise():
        seed = await transport._send(START)
        choice, = seed['choices']
        assert choice['finish_reason'] == 'tool_calls'
        call, = choice['message']['tool_calls']
        tool = {'role': 'tool', 'name': 'read_file', 'tool_call_id': call['id'], 'content': 'real output'}
        client.reply_text = 'ACK'
        await transport._send([*START, choice['message'], tool])
        assert transport.stats['sent_roles'] == ['tool']
        expected, _ = main.prepare_conversation([main.Message(**tool)])
        assert client.calls[1][:2] == (expected, ['kept', 'R1', 'RC1'])

    asyncio.run(exercise())


@pytest.mark.parametrize(('mismatch', 'reason'), [
    ('edited_prefix', 'prefix_mismatch'),
    ('no_new_messages', 'insufficient_history'),
    ('different_reply_id', 'metadata_mismatch'),
    ('no_checkpoint', 'checkpoint_missing'),
])
def test_catchup_falls_back_to_a_fresh_chat_if_checkpoint_does_not_match(mismatch, reason, capsys):
    transport, client = stub_catchup()

    async def exercise():
        seed = await transport._send(START)
        messages = [*deepcopy(START), seed['choices'][0]['message'], {'role': 'user', 'content': 'Continue'}]
        if mismatch == 'edited_prefix':
            messages[0]['content'] = 'Edited instruction'
        elif mismatch == 'no_new_messages':
            messages = deepcopy(START)
        elif mismatch == 'different_reply_id':
            transport.chat.rid = 'different-rid'
        else:
            transport.checkpoint = None
        await transport._send(messages)
        expected, _ = main.prepare_conversation([main.Message(**message) for message in messages])
        prompt, before, _ = client.calls[-1]
        assert prompt == expected and metadata_summary(before) == [None, None, None]
        assert transport.stats['send_mode'] == 'full' and transport.stats['skipped_messages'] == 0
        assert transport.chat.cid == 'fresh-2'

    asyncio.run(exercise())
    log = StringIO()
    record_step(log, 'fallback', status=200, **transport.stats)
    row = json.loads(log.getvalue())
    assert row['session_event'] == 'replaced' and row['session_reason'] == reason
    assert row['previous_cid'] == fp('kept') and row['session_cid'] == fp('fresh-2')
    assert capsys.readouterr().out == (
        f'fallback 200 session=replaced reason={reason} cid={fp("kept")}->{fp("fresh-2")}\n'
    )


def test_catchup_does_not_advance_or_resend_after_an_unverified_reply():
    transport, client = stub_catchup()

    async def exercise():
        seed = await transport._send(START)
        checkpoint = transport.checkpoint
        messages = [*START, seed['choices'][0]['message'], {'role': 'user', 'content': 'Continue'}]
        client.wire_feature = None
        with pytest.raises(RuntimeError, match='Unexpected upstream request identity'):
            await transport._send(messages)
        assert transport.checkpoint == checkpoint
        assert transport.stats['session_event'] == 'unconfirmed'
        assert transport.stats['previous_cid'] == fp('kept') and transport.stats['session_cid'] is None
        with pytest.raises(RuntimeError, match='needs reconciliation'):
            await transport._send(messages)
        assert len(client.calls) == 2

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
