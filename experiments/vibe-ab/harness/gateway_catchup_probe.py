"""Run A → B → A against Task with independent gateway processes and SDK chats."""
import argparse
import json
import logging
import os
import re
import secrets
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from multiprocessing import Pipe
from multiprocessing.connection import Connection
from pathlib import Path


MODEL = 'gemini-4-hydrogen-task'
CONTROL = 'gemini-4-hydrogen'
REQUEST_TIMEOUT = 85
TOOL_PATH = '/workspace/proof.txt'
TOOLS = [{'type': 'function', 'function': {'name': 'read_file', 'parameters': {
    'type': 'object', 'properties': {'path': {'type': 'string'}}, 'required': ['path'],
}}}]


def quiet_logs():
    from loguru import logger

    logger.remove()
    logging.disable(logging.CRITICAL)


def serve(conn, cookie_file, store_path, grants, replies):
    quiet_logs()
    from gateway_catchup import MODELS, RoutedCatchupTransport
    from main import ChatCompletionRequest

    pool = None
    if replies is not None:
        from recorded_gateway import RecordedPool

        pool = RecordedPool(replies)
    else:
        from cookie_override import install

        install(cookie_file)
    try:
        transport = RoutedCatchupTransport(store_path)
        transport.pool = pool
        try:
            while (envelope := conn.recv()) is not None:
                credential, raw, timeout = envelope
                scope = grants.get(credential)
                if scope is None:
                    conn.send((401, 'unauthorized', {}))
                    continue
                try:
                    request = ChatCompletionRequest.model_validate(raw)
                except ValueError:
                    missing = isinstance(raw, dict) and raw.get('previous_response_id') and not raw.get('messages')
                    conn.send((400, 'missing_history' if missing else 'invalid_request', {}))
                    continue
                if request.model not in MODELS or request.stream or request.n != 1:
                    conn.send((400, 'unsupported_request', {}))
                    continue
                messages = [message.model_dump(mode='json', exclude_none=True) for message in request.messages]
                conn.send(transport.send(messages, timeout=min(timeout, REQUEST_TIMEOUT), pool_scope=scope,
                                         model=request.model, tools=request.tools, tool_choice=request.tool_choice,
                                         requires_history=bool(getattr(request, 'previous_response_id', None))))
        finally:
            transport.close()
    finally:
        if pool is not None:
            pool.restore_stream()


@contextmanager
def gateway(cookie_file, store_path, grants, *, replies=None):
    if (cookie_file is None) == (replies is None):
        raise ValueError('An isolated gateway needs either explicit cookies or recorded replies')
    client, server = Pipe()
    with server:
        fd = server.fileno()
        process = subprocess.Popen([sys.executable, __file__, '--worker-fd', str(fd)],
                                   stdin=subprocess.DEVNULL, pass_fds=(fd,))
    try:
        client.send((str(cookie_file) if cookie_file is not None else None, str(store_path), grants, replies))
        yield client
    finally:
        with client:
            if process.poll() is None:
                try:
                    client.send(None)
                except (BrokenPipeError, EOFError):
                    pass
        try:
            process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def user(text):
    return {'role': 'user', 'content': text}


def request(conn, credential, payload, timeout=REQUEST_TIMEOUT):
    conn.send((credential, payload, timeout))
    if not conn.poll(timeout + 5):
        raise TimeoutError('Gateway exceeded the request deadline')
    return conn.recv()


def trial(start_a, b, credentials, file, record):
    from main import resolve_model_spec
    from session_probe import fp
    from task_transcript import Transcript

    def send(conn, step, messages, offset, before, *, model=MODEL, tools=None, rotated=False, overlay=False):
        payload = {'model': model, 'messages': messages, 'tools': tools,
                   'tool_choice': 'auto' if tools is not None else None}
        status, response, stats = request(conn, credentials[rotated], payload)
        transcript = Transcript(messages)
        config = ('Current client tools (replaces the previous list): '
                  + json.dumps({'tools': tools or [], 'tool_choice': payload['tool_choice']},
                               ensure_ascii=False, sort_keys=True)
                  + '\nUse the established tool_call fence for available tools only. '
                    'Past tool calls and results are history, not requests to run again.')
        expected_prompt = transcript.render(offset, configuration=[config] if overlay else [])
        record(step, status=status, expected_prompt_hash=fp(expected_prompt), **stats)
        if status != 200:
            raise RuntimeError(f'{step} failed: {response}')

        assert stats['skipped_messages'] == offset
        assert stats['send_mode'] == ('suffix' if offset else 'full')
        assert (stats['anchor_messages'] >= 2) == bool(offset)
        assert stats['session_event'] == ('resumed' if offset else 'started')
        assert stats['sent_roles'] == [message['role'] for message in messages[offset:]]
        assert stats['full_prompt_bytes'] == len(transcript.render(
            configuration=[config] if tools is not None else [], validate=False).encode())
        assert stats['sent_prompt_bytes'] == len(expected_prompt.encode())
        frame, = stats['wire']
        spec = resolve_model_spec(model)
        assert frame['feature'] == (spec.feature or None) and frame['model_hex'] == spec.hex_id
        assert frame['upstream_http'] == 200 and frame['prompt_hash'] == fp(expected_prompt)
        assert frame['metadata'] == before and not frame['temporary']
        assert all(stats['metadata_after'])
        if offset:
            assert stats['metadata_after'][0] == before[0]
        return response['choices'][0]['message'], stats['metadata_after']

    expected = {key: secrets.token_hex(12).upper() for key in ('A_SEED', 'B_NOTE', 'B_FILE')}
    file.write_text(f'B_FILE={expected["B_FILE"]}\n', encoding='utf-8')
    messages = [
        {'role': 'system', 'content': (
            'This is a text-only conversation and tool check. Keep exact literal field values from the history. '
            'The client runs tools and sends the real output. To read a file, reply with a tool_call fence '
            'containing a JSON object, for example:\n```tool_call\n'
            '{"name":"read_file","arguments":{"path":"/workspace/example.txt"}}\n```'
        )},
        user(f'Record A_SEED={expected["A_SEED"]} for later. Reply ACK only.'),
    ]
    empty = [None, None, None]
    with start_a() as a:
        reply, a_head = send(a, 'a_seed', messages, 0, empty)
        assert reply['content'].strip() == 'ACK' and not reply.get('tool_calls')
        messages.append(reply)
        messages.append(user(f'Keep the recorded value. Reply ACK only. Marker {secrets.token_hex(8)}.'))
        reply, a_head = send(a, 'a_checkpoint', messages, 3, a_head)
        assert reply['content'].strip() == 'ACK' and not reply.get('tool_calls')
        messages.append(reply)
        a_offset = len(messages)

        other = [messages[0], user(f'Unrelated conversation {secrets.token_hex(12)}. Reply ACK only.')]
        reply, other_head = send(a, 'a_other_seed', other, 0, empty)
        assert reply['content'].strip() == 'ACK' and not reply.get('tool_calls')
        assert other_head[0] != a_head[0]

    messages.append(user(f'Record B_NOTE={expected["B_NOTE"]} for later. Reply ACK only.'))
    reply, b_head = send(b, 'b_note', messages, 0, empty, model=CONTROL)
    assert a_head[0] != b_head[0]
    assert reply['content'].strip() == 'ACK' and not reply.get('tool_calls')
    messages.append(reply)

    b_offset = len(messages)
    messages.append(user(f'Read {TOOL_PATH} using the client tool. Record B_FILE from the result, then reply ACK only.'))
    reply, b_head = send(b, 'b_read', messages, b_offset, b_head, model=CONTROL, tools=TOOLS, overlay=True)
    call, = reply['tool_calls']
    assert call['function']['name'] == 'read_file'
    assert json.loads(call['function']['arguments']) == {'path': TOOL_PATH}
    messages.append(reply)
    b_offset = len(messages)
    messages.append({'role': 'tool', 'name': 'read_file', 'tool_call_id': call['id'],
                     'content': file.read_text(encoding='utf-8')})
    reply, b_head = send(b, 'b_result', messages, b_offset, b_head, model=MODEL, tools=TOOLS)
    assert reply['content'].strip() == 'ACK' and not reply.get('tool_calls')
    messages.append(reply)

    query = ('Return a JSON object with exactly the keys A_SEED, B_NOTE, B_FILE and the exact recorded values. '
             'Use null for a value you have not seen. Answer only with the JSON object. Do not call tools.')
    messages.append(user(query))
    # Drop the original seed and its reply from the client input, not only from the wire suffix.
    clipped = messages[3:]
    clipped_offset = a_offset - 3
    suffix = Transcript(clipped).render(clipped_offset)
    assert expected['A_SEED'] not in suffix
    assert all(expected[key] in suffix for key in ('B_NOTE', 'B_FILE'))
    assert all(value not in query for value in expected.values())
    with start_a() as a:
        reply, a_head = send(a, 'a_catchup', clipped, clipped_offset, a_head, rotated=True)
    assert not reply.get('tool_calls')
    text = (reply['content'] or '').strip()
    fence = re.fullmatch(r'```(?:json)?\s*(.*?)\s*```', text, re.DOTALL)
    recovered = json.loads(fence[1] if fence else text)
    assert isinstance(recovered, dict) and recovered.keys() == expected.keys()
    matches = {key: recovered[key] == value for key, value in expected.items()}
    record('verdict', all_values_match=all(matches.values()), matches=matches,
           expected_value_hashes={key: fp(value) for key, value in expected.items()},
           recovered_value_hashes={key: fp(recovered[key]) for key in expected},
           distinct_gateway_chats=a_head[0] != b_head[0], a_seed_absent_from_catchup=True,
           original_a_selected=a_head[0] != other_head[0], seed_absent_from_client=True,
           a_restarted=True, credential_rotated=True, b_switched_model_in_same_chat=True,
           read_file_executions=1)
    assert all(matches.values())


def record_step(log, step, **facts):
    log.write(json.dumps({'step': step, **facts}, ensure_ascii=False) + '\n')
    log.flush()
    status = facts.get('status', facts.get('all_values_match', ''))
    event = facts.get('session_event')
    if event:
        previous = facts['previous_cid'] or '-'
        current = facts['session_cid'] or '-'
        decision = facts.get('routing_decision')
        route = f' route={decision}' if decision else ''
        trigger = facts.get('fallback_trigger')
        fallback = f' mode={facts["send_mode"]} fallback={trigger}' if trigger else ''
        print(f'{step} {status} session={event} reason={facts["session_reason"]} cid={previous}->{current}{route}{fallback}',
              flush=True)
    else:
        print(f'{step} {status}', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--out', type=Path)
    mode.add_argument('--worker-fd', type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker_fd is not None:
        with Connection(args.worker_fd) as conn:
            serve(conn, *conn.recv())
        return
    cookie_file = Path(os.environ['VIBE_COOKIE_FILE']).resolve(strict=True)
    quiet_logs()
    with os.fdopen(os.open(args.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w', encoding='utf-8') as log:
        def record(step, **facts):
            record_step(log, step, **facts)

        with tempfile.TemporaryDirectory(prefix='task-catchup-') as workspace:
            root = Path(workspace)
            keys = tuple(secrets.token_urlsafe(18) for _ in range(2))
            grants = dict.fromkeys(keys, 'probe-pool')
            with gateway(cookie_file, root / 'b.sqlite', grants) as b:
                trial(lambda: gateway(cookie_file, root / 'a.sqlite', grants), b, keys, root / 'proof.txt', record)


if __name__ == '__main__':
    main()
