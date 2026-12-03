import asyncio
import json
from copy import deepcopy
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from gemini_webapi import ChatSession

import gateway_catchup
import task_catchup
import task_readback
from cookie_pool import CookiePoolUnavailable
from gateway_catchup import MODEL, RoutedCatchupTransport
from gateway_catchup_probe import record_step
from safeledger_catchup import CatchupRun
from session_probe import fp, metadata_summary
from task_session_store import StoreBusy, TaskSessionStore
from task_transcript import Transcript, _visible, digest, locate_tail


EVIDENCE = Path(__file__).resolve().parent.parent / 'evidence'


def test_earlier_live_catchup_evidence():
    *turns, verdict = map(json.loads, (EVIDENCE / 'task_gateway_catchup.jsonl').read_text().splitlines())
    seed, b_seed, *_, catchup = turns
    assert seed['metadata_after'][0] != b_seed['metadata_after'][0]
    assert catchup['metadata_before'] == seed['metadata_after']
    assert catchup['metadata_after'][0] == seed['metadata_after'][0]
    for row in turns:
        frame, = row['wire']
        assert frame['upstream_http'] == 200 and frame['feature'] == 40
        assert frame['metadata'] == row['metadata_before']
        assert frame['prompt_hash'] == row['expected_prompt_hash']
    assert catchup['sent_prompt_bytes'] < catchup['full_prompt_bytes']
    assert verdict['a_seed_absent_from_catchup'] and verdict['read_file_executions'] == 1
    assert set(verdict['matches']) == {'A_SEED', 'B_NOTE', 'B_FILE'}
    assert verdict['all_values_match'] and all(verdict['matches'].values())
    assert verdict['expected_value_hashes'] == verdict['recovered_value_hashes']


def user(text):
    return {'role': 'user', 'content': text}


def assistant(text):
    return {'role': 'assistant', 'content': text}


def head(key, *messages):
    return {'session_key': key, 'tail': Transcript(messages).stamps}


def test_anchor_needs_multiple_messages_and_matches_only_confirmed_tail():
    # 思考块的几种写法都要能剥掉，正文中间的 <think> 不能动。
    for raw in ('<think>\nplan\n</think>\n\nACK', '<think>\nplan\n</think>\nACK',
                '<think> plan </think>ACK', '<think>\nplan\n\nACK'):
        assert _visible(raw) == 'ACK', raw
    assert _visible('ACK\n\n<think>literal</think>') == 'ACK\n\n<think>literal</think>'

    saved = head('a', user('first'), assistant('ACK'), user('last'), assistant('done'))
    for messages in ([assistant('done'), user('next')],
                     [user('first'), assistant('ACK'), user('next')]):
        selected, offset, count, _ = locate_tail(Transcript(messages), [saved])
        assert (selected, offset, count) == (None, 0, 0)
    incoming = [user('last'), assistant('done'), user('one'), assistant('two'), user('next')]
    assert locate_tail(Transcript(incoming), [saved]) == (saved, 2, 2, 'tail_match')


def test_repeated_pairs_extend_until_unique_or_block():
    shared = [assistant('ACK'), user('continue'), assistant('ACK')]
    a, b = (head(key, user(key), *shared) for key in ('a', 'b'))
    assert locate_tail(Transcript([*shared, user('next')]), [a, b]) == (None, 0, 3, 'ambiguous_anchor')
    assert locate_tail(Transcript([user('a'), *shared, user('next')]), [a, b]) == (a, 4, 4, 'tail_match')
    repeat = [*shared, *shared, user('next')]
    assert locate_tail(Transcript(repeat), [a]) == (None, 0, 3, 'ambiguous_anchor')
    repeated_suffix = [user('a'), *shared, user('gap'), *shared, user('next')]
    assert locate_tail(Transcript(repeated_suffix), [a, b]) == (a, 4, 4, 'tail_match')


def test_rewritten_earlier_turns_still_resume_from_the_unique_tail():
    a = head('a', user('old'), assistant('OK'), user('keep'), assistant('ACK'))
    edited = [user('edited'), assistant('OK'), user('keep'), assistant('ACK'), user('next')]
    assert locate_tail(Transcript(edited), [a]) == (a, 4, 3, 'history_conflict')
    b = head('b', *edited[1:-1])
    assert locate_tail(Transcript(edited), [a, b]) == (b, 4, 3, 'tail_match')


def test_conflicting_tails_that_cannot_be_told_apart_are_not_guessed():
    shared = [assistant('ACK'), user('keep'), assistant('done')]
    a, b = (head(key, user(key), *shared) for key in ('a', 'b'))
    ambiguous = [user('edited'), *shared, user('next')]
    assert locate_tail(Transcript(ambiguous), [a, b]) == (None, 0, 3, 'ambiguous_anchor')
    # 只有两轮吻合不足以确认改写过的历史，交给上层另开会话而不是猜。
    short = head('only', user('old'), assistant('ACK'), user('mid'))
    assert locate_tail(Transcript([user('rewritten'), assistant('ACK'), user('mid'), user('go')]), [short]) == (
        None, 0, 2, 'history_conflict')


def test_conflicting_head_does_not_hide_an_earlier_compatible_checkpoint():
    earlier = head('older', user('real task'), assistant('ready'))
    repeated = [user('continue'), assistant('ok'), user('more'), assistant('done')]
    unrelated = head('other', user('different task'), assistant('ready'), *repeated)
    current = Transcript([user('real task'), assistant('ready'), *repeated, user('next')])
    assert locate_tail(current, [unrelated, earlier]) == (earlier, 2, 2, 'tail_match')


def test_tool_anchor_matches_rewritten_ids_without_equalizing_swapped_results():
    calls = [{'id': f'call-{i}', 'function': {'name': 'read_file', 'arguments': json.dumps({'path': str(i), 'n': i})}}
             for i in range(2)]
    messages = [user('read both'), {**assistant(None), 'tool_calls': calls},
                {'role': 'tool', 'tool_call_id': 'call-0', 'content': 'result-A'},
                {'role': 'tool', 'tool_call_id': 'call-1', 'content': 'result-B'}, assistant('ACK')]
    a = head('a', *messages)
    copied = deepcopy(messages)
    for i, call in enumerate(copied[1]['tool_calls']):
        call.update(id=f'new-{i}')
        call['function']['arguments'] = json.dumps({'n': i, 'path': str(i)}, indent=2)
        copied[2 + i]['tool_call_id'] = f'new-{i}'
    assert locate_tail(Transcript([*copied, user('next')]), [a]) == (a, 5, 5, 'tail_match')
    copied[2]['tool_call_id'], copied[3]['tool_call_id'] = copied[3]['tool_call_id'], copied[2]['tool_call_id']
    assert locate_tail(Transcript([*copied, user('next')]), [a])[0] is None


class FakePool:
    def __init__(self, transport, account, status):
        client = self.client = SimpleNamespace(account_status=SimpleNamespace(name=status))
        client.start_chat = lambda **kwargs: ChatSession(client, **kwargs)
        client.generate_content = self.generate
        self.transport = transport
        self.account = account
        self.slots = [SimpleNamespace(entry=SimpleNamespace(psid=account))]
        self.calls = []
        self.error = None
        self.text = 'ACK'
        self.open = 0

    async def acquire(self, exclude=None, **kwargs):
        assert self.account not in (exclude or set())
        self.open += 1

        def release():
            self.open -= 1

        return SimpleNamespace(client=self.client, psid=self.account, release=release)

    async def close(self):
        assert self.open == 0

    async def generate(self, prompt, chat, temporary, current_retry, **kwargs):
        assert current_retry == 0
        t = self.transport
        frame = {'feature': t.spec.feature or None, 'model_hex': t.spec.hex_id, 'temporary': temporary,
                 'prompt_hash': fp(prompt), 'metadata': metadata_summary(chat.metadata)}
        t.tap.request_observer(frame)
        t.tap.frames.append(frame)
        self.calls.append((prompt, list(chat.metadata[:3]), frame))
        number = len(self.calls)
        if self.error:
            frame['upstream_http'] = 502
            raise self.error
        frame['upstream_http'] = 200
        chat.metadata = [chat.cid or f'{self.account}-{number}',
                         f'{chat.rid or "r"}-{number}-new', f'rc-{number}-new']
        return SimpleNamespace(metadata=chat.metadata, text=self.text)


@pytest.fixture
def transports(tmp_path, monkeypatch):
    # Each fixture worker has an independent SDK fake; no outgoing connection is possible.
    monkeypatch.setattr(task_catchup.CatchupRequest, 'readback_delays', (0.0, 0.01))

    async def pa_send_message(self, prompt, files=None, temporary=False, **kwargs):
        return await self.geminiclient.generate_content(
            prompt, chat=self, temporary=temporary, current_retry=0
        )

    monkeypatch.setattr(task_catchup.PaTaskSession, 'send_message', pa_send_message)
    workers = []

    def create(name='a', account='account-A', status='OFFLINE'):
        transport = RoutedCatchupTransport(tmp_path / f'{name}.sqlite', max_replay_bytes=1200)
        workers.append(transport)
        transport.pool = FakePool(transport, account, status)
        return transport, transport.pool

    yield create
    for worker in reversed(workers):
        worker.close()


def send(worker, messages, **kwargs):
    return worker.send(messages, timeout=10, pool_scope=kwargs.pop('pool_scope', 'project'), **kwargs)


def accepted(worker, messages, **options):
    status, data, stats = send(worker, messages, **options)
    assert status == 200, (data, stats)
    return data['choices'][0]['message'], stats


def test_restart_selects_first_chat_and_sends_only_gap_with_changed_model_tools(transports):
    a, pool = transports()
    source = [user('initial private marker that must not replay')]
    reply, initial = accepted(a, source, model='gemini-4-hydrogen')
    source += [reply, user('keep marker')]
    reply, _ = accepted(a, source, model='gemini-4-hydrogen')
    source.append(reply)
    _, other = accepted(a, [user('decoy chat')], model='gemini-4-hydrogen')
    assert other['session_cid'] != initial['session_cid']

    a, pool = transports()  # reopen SQLite with a fresh worker and SDK client
    tool = {'type': 'function', 'function': {'name': 'read_file'}}
    gap = [user('missing question'), {'role': 'assistant', 'content': None, 'tool_calls': [
        {'id': 'old', 'function': {'name': 'read_file', 'arguments': '{"path":"README.md"}'}},
        {'id': 'old-two', 'function': {'name': 'read_file', 'arguments': '{"path":"ledger.py"}'}},
    ]}, {'role': 'tool', 'tool_call_id': 'old', 'content': 'readme result'},
        {'role': 'tool', 'tool_call_id': 'old-two', 'content': 'ledger result'}, user('next input')]
    _, stats = accepted(a, [*source[2:], *gap], model='gemini-4-neon', tools=[tool], tool_choice='auto')
    assert stats['session_cid'] == initial['session_cid'] and stats['session_event'] == 'resumed'
    assert stats['anchor_messages'] == stats['skipped_messages'] == 2
    assert stats['sent_roles'] == [m['role'] for m in gap]
    prompt, metadata, frame = pool.calls[-1]
    assert metadata[0] == 'account-A-1' and frame['feature'] is None and frame['model_hex'] == 'e6fa609c3fa255c0'
    assert 'initial private marker' not in prompt and 'keep marker' not in prompt
    assert all(s in prompt for s in ('Current client tools', 'missing question', 'readme result', 'ledger result'))

    receipt = a.store.list_scope('project')
    matched = next(item for item in receipt if item['metadata'][0] == 'account-A-1')
    assert matched['pending'] is None
    assert matched['receipt']['response']['choices'][0]['message'] == assistant('ACK')


def test_scope_isolation_short_fallback_is_logged_and_long_history_is_blocked(transports, capsys):
    a, _ = transports()
    source = [user('seed')]
    reply, first = accepted(a, source)
    source += [reply, user('next')]
    _, separate = accepted(a, source, pool_scope='another-project')
    assert separate['session_event'] == 'started' and separate['session_cid'] != first['session_cid']

    a, pool = transports(account='account-B')
    status, _, blocked = send(a, [*source[:-1], user('x' * 5000)])
    assert status == 0 and pool.calls == []
    assert (blocked['session_event'], blocked['session_reason'], blocked['fallback_trigger']) == (
        'blocked', 'replay_limit', 'original_account_missing')
    _, fallback = accepted(a, source)
    assert fallback['session_event'] == 'replaced' and fallback['session_reason'] == 'original_account_missing'
    assert fallback['previous_cid'] == first['session_cid'] != fallback['session_cid']
    assert fallback['send_mode'] == 'full' and fallback['wire'][0]['metadata'] == [None] * 3
    stream = StringIO()
    record_step(stream, 'fallback', status=200, **fallback)
    assert json.loads(stream.getvalue())['fallback_trigger'] == 'original_account_missing'
    assert 'session=replaced' in capsys.readouterr().out


@pytest.mark.parametrize(('primary_status', 'trigger'), [
    ('missing', 'original_account_missing'),
    ('unavailable', 'original_account_unavailable'),
    ('UNAUTHENTICATED', 'upstream_unauthenticated'),
])
def test_uses_an_accessible_older_checkpoint_before_full_replay(transports, primary_status, trigger):
    a, _ = transports()
    source = [user('first')]
    reply, _ = accepted(a, source)
    source += [reply, user('second')]
    reply, primary = accepted(a, source)
    source += [reply, user('third')]
    b, _ = transports('b', account='account-B')
    _, fallback = accepted(b, source[:1])
    (older,) = b.store.list_scope('project')
    a.store.save(**a._fields(older))

    worker, alternate_pool = transports(account='account-B')
    if primary_status != 'missing':
        failed_pool = FakePool(worker, 'account-A', primary_status)

        async def acquire(exclude, **kwargs):
            if 'account-A' not in exclude:
                if primary_status == 'unavailable':
                    raise CookiePoolUnavailable('Primary account is cooling down')
                return await failed_pool.acquire(exclude=exclude)
            return await alternate_pool.acquire(exclude=exclude)

        worker.pool = SimpleNamespace(slots=[*failed_pool.slots, *alternate_pool.slots],
                                      acquire=acquire, close=alternate_pool.close)
    _, stats = accepted(worker, source)
    assert stats['session_reason'] == 'alternate_checkpoint'
    assert stats['send_mode'] == 'suffix' and stats['skipped_messages'] == 2
    assert stats['fallback_trigger'] == trigger
    assert stats['unavailable_cid'] == primary['session_cid']
    assert stats['previous_cid'] == stats['session_cid'] == fallback['session_cid']
    assert len(alternate_pool.calls) == 1
    if primary_status != 'missing':
        assert failed_pool.open == 0 and not failed_pool.calls


def test_unavailable_checkpoint_without_an_alternate_is_not_replayed(transports):
    a, _ = transports()
    reply, seed = accepted(a, [user('first')])
    a, pool = transports(status='UNAUTHENTICATED')
    status, _, stats = send(a, [user('first'), reply, user('next')])
    assert status == 0 and stats['send_mode'] == 'none'
    assert stats['session_reason'] == stats['fallback_trigger'] == 'upstream_unauthenticated'
    assert stats['unavailable_cid'] == seed['session_cid']
    assert not pool.calls and not pool.open


def test_unknown_external_cursor_needs_history(transports):
    a, pool = transports()
    status, _, stats = send(a, [user('next')], requires_history=True)
    assert status == 0 and stats['session_reason'] == 'missing_history' and not pool.calls


def test_expired_account_does_not_send_generation(transports, monkeypatch):
    a, pool = transports(status='UNAUTHENTICATED')
    a.pool = None
    pool.install_shim = pool.validator = object()

    async def get_pool():
        return pool

    monkeypatch.setattr(gateway_catchup.main, 'get_gemini_pool', get_pool)
    status, _, stats = send(a, [user('first')])
    assert status == 0 and stats['session_reason'] == 'upstream_unauthenticated'
    assert pool.install_shim is None and pool.validator is None
    assert not pool.calls and stats['wire'] == [] and not a.store.list_scope('project')


def test_second_worker_reuses_shared_checkpoint_across_model_and_tool_unload(transports):
    a, _ = transports()
    tools = [{'type': 'function', 'function': {'name': 'read_file'}}]
    reply, first = accepted(a, [user('keep earlier context')], model='gemini-4-hydrogen', tools=tools)
    b, pool = transports()
    _, row = accepted(b, [user('keep earlier context'), reply, user('next')],
                      model='gemini-4-neon', tools=[], tool_choice='none')
    sent, metadata, frame = pool.calls[0]
    assert row['session_event'] == 'resumed' and row['session_cid'] == first['session_cid']
    assert row['sent_roles'] == ['user'] and metadata_summary(metadata) == first['metadata_after']
    assert frame['model_hex'] == 'e6fa609c3fa255c0'
    assert '"tool_choice": "none"' in sent and '"tools": []' in sent
    assert 'keep earlier context' not in sent and 'read_file' not in sent


def test_502_readback_then_receipt_does_not_generate_twice(transports, monkeypatch):
    a, pool = transports()
    reply, seed = accepted(a, [user('first')])
    messages = [user('first'), reply, user('next')]
    pool.error = RuntimeError('upstream 502')
    text = '```tool_call\n{"name":"read_file","arguments":{"path":"README.md"}}\n```'

    async def readback(client, previous, prompt_digest):
        assert client is pool.client and previous == ['account-A-1', 'r-1-new', 'rc-1-new']
        assert prompt_digest == digest(pool.calls[-1][0])
        return [previous[0], 'r-readback', 'rc-readback'], text

    monkeypatch.setattr(task_catchup, 'completed_turn', readback)
    recovered, stats = accepted(a, messages)
    assert stats['wire'][0]['upstream_http'] == 502
    assert stats['session_reason'] == 'reconciled' and stats['session_cid'] == seed['session_cid']
    assert len(pool.calls) == 2

    a, pool = transports()
    retry, stats = accepted(a, messages)
    assert stats['send_mode'] == 'receipt' and not pool.calls
    assert retry == recovered and retry['tool_calls'][0]['id'].startswith('call_')


def test_unconfirmed_request_blocks_equivalent_resume_after_worker_restart(transports, monkeypatch):
    a, pool = transports()
    reply, _ = accepted(a, [user('first')])
    messages = [user('first'), reply, user('next')]
    pool.error = RuntimeError('upstream 502')

    async def no_readback(*args):
        return None

    monkeypatch.setattr(task_catchup, 'completed_turn', no_readback)
    status, _, stats = send(a, messages)
    assert status == 0 and stats['session_reason'] == 'upstream_unconfirmed'
    a, pool = transports()
    # 上游确认未落地时已清理卡点，允许重试（换普通模型时按隔离策略新开会话）
    status, _, stats = send(a, messages, model='gemini-4-hydrogen')
    assert status == 200 and stats['session_event'] == 'replaced'


def test_shared_store_queues_one_conversation_and_runs_another_in_parallel(tmp_path):
    first = TaskSessionStore(tmp_path / 'shared.sqlite')
    second = TaskSessionStore(first.path)

    async def run():
        order = []
        async with first.session_locked('conversation', timeout=5):
            order.append('first')
            with pytest.raises(StoreBusy):
                async with second.session_locked('conversation', timeout=0.1):
                    pytest.fail('等待超时后不应再拿到锁')
            # 另一段对话不受这把锁影响
            async with second.session_locked('other-conversation', timeout=1):
                order.append('parallel')
        async with second.session_locked('conversation', timeout=1):
            order.append('second')
        return order

    assert asyncio.run(run()) == ['first', 'parallel', 'second']
    assert second.list_scope('project') == []


def test_unconfirmed_continuation_does_not_block_the_conversation(transports):
    a, pool = transports()
    reply, _ = accepted(a, [user('first')])
    pool.error = RuntimeError('upstream 502')
    status, _, stats = send(a, [user('first'), reply, user('second')])
    assert status == 0 and stats['session_reason'] == 'upstream_unconfirmed'
    # 客户端没拿到回复，直接带着新问题继续；不该被 409 卡死
    pool.error = None
    reply2, stats2 = accepted(a, [user('first'), reply, user('second'), user('third')])
    assert stats2['session_event'] == 'resumed' and stats2.get('unconfirmed_continued')
    assert reply2['content']


def test_unconfirmed_first_prompt_does_not_get_resent_with_changed_config(transports):
    a, pool = transports()
    pool.error = RuntimeError('first request failed')
    assert send(a, [user('first')])[2]['session_reason'] == 'upstream_unconfirmed'
    assert not a.store.list_scope('project')
    a, pool = transports()
    status, _, stats = send(a, [user('first')], model='gemini-4-neon', tools=[])
    assert status == 200 and stats['session_event'] == 'started'
    assert len(pool.calls) == 1


@pytest.mark.parametrize('change', [None, 'prompt', 'parent', 'incomplete', 'wrong_chat', 'branched'])
def test_readback_requires_exact_finalized_successor(change):
    def candidate(rcid, status):
        return [rcid, 'done', None, None, None, None, None, None, [status]]

    parents = [candidate('rc1', 2)]
    if change == 'branched':
        parents.append(candidate('other', 2))
    latest = [['other' if change == 'wrong_chat' else 'cid', 'r2'], None,
              [['different' if change == 'prompt' else 'sent']], [[candidate('rc2', 1 if change == 'incomplete' else 2)]]]
    previous = [['cid', 'other' if change == 'parent' else 'r1'], None, [['old']], [parents]]
    raw = json.dumps([['wrb.fr', 'response', json.dumps([[latest, previous]])]])

    async def batch(payload, **kwargs):
        assert len(payload) == 1 and kwargs['current_retry'] == 0
        return SimpleNamespace(text=raw)

    client = SimpleNamespace(_batch_execute=batch, _parse_candidate=lambda item, *ids: (item[1],))
    result = asyncio.run(task_readback.completed_turn(client, ['cid', 'r1', 'rc1'], digest('sent')))
    assert result == ((['cid', 'r2', 'rc2'], 'done') if change is None else None)


def test_tool_journal_returns_result_without_reexecuting_or_guessing(tmp_path):
    run = CatchupRun(tmp_path, None, offline=True)
    executed = []

    def tool(name, args):
        executed.append((name, args))
        return 'real result'

    args = {'path': 'README.md'}
    assert run.execute_once('cid', 'call-1', 'read_file', args, tool) == ('real result', True)
    assert run.execute_once('cid', 'call-1', 'read_file', args, tool) == ('real result', False)
    with pytest.raises(RuntimeError, match='identity changed'):
        run.execute_once('cid', 'call-1', 'read_file', {'path': 'other'}, tool)
    assert executed == [('read_file', args)]
