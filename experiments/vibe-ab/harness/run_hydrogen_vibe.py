#!/usr/bin/env python3
import hashlib, json, os, pathlib, subprocess, tempfile, time, urllib.request, urllib.error

BASE = 'http://127.0.0.1:18081'
KEY = 'mefanpass'
MODEL = os.environ.get('VIBE_MODEL', 'gemini-4-hydrogen-task')
STYLE = os.environ.get('PROMPT_STYLE', 'brief').strip().lower()
if STYLE not in {'brief', 'structured', 'client_bridge', 'smoke'}:
    raise SystemExit('unexpected PROMPT_STYLE')
if STYLE == 'client_bridge':
    from gemini_tools import parse_tool_calls
TRANSPORT = os.environ.get('VIBE_TRANSPORT', 'relay')
if TRANSPORT not in {'relay', 'replay', 'delta', 'catchup'} or (TRANSPORT != 'relay' and STYLE != 'client_bridge'):
    raise SystemExit('unexpected prompt and transport combination')
if MODEL not in {'gemini-4-hydrogen-task', 'gemini-4-hydrogen'}:
    raise SystemExit('unexpected model')
if TRANSPORT == 'relay' and MODEL != 'gemini-4-hydrogen-task':
    # 普通氢核同样支持原生 tools（已实测返回 tool_calls），
    # 只有 client_bridge 走文本 fence 那条路才不发 tools。
    if STYLE not in {'brief', 'structured'}:
        raise SystemExit('relay with the control model requires a native-tool style')
CATCHUP = TRANSPORT == 'catchup'
OFFLINE = os.environ.get('VIBE_CATCHUP_OFFLINE') == '1'
if (CATCHUP and MODEL != 'gemini-4-hydrogen-task') or (OFFLINE and not CATCHUP):
    raise SystemExit('unexpected cross-gateway trial configuration')
OUT = pathlib.Path(os.environ['VIBE_OUT']).resolve()
OUT.mkdir(mode=0o700, parents=False, exist_ok=False)
if os.environ.get('VIBE_COOKIE_FILE') and not CATCHUP:
    import cookie_override
    cookie_override.install(os.environ['VIBE_COOKIE_FILE'])
resume_from = os.environ.get('VIBE_RESUME_FROM')
resume_setup = None
if resume_from:
    if TRANSPORT != 'delta' or os.environ.get('VIBE_FEEDBACK') != '1':
        raise SystemExit('Resume requires the delta verification-feedback trial')
    source = pathlib.Path(resume_from).resolve()
    resume_setup = json.loads((source / 'setup.json').read_text())
    ROOT = pathlib.Path(resume_setup['workspace']).resolve()
    if ROOT.parent != pathlib.Path('/tmp') or not ROOT.name.startswith('hydrogen-vibe-ab-'):
        raise SystemExit('Refusing to resume outside an experiment workspace')
    if (resume_setup['model'], resume_setup['transport'], resume_setup['style']) != (MODEL, TRANSPORT, STYLE):
        raise SystemExit('Model, transport or tool protocol changed since the checkpoint')
else:
    ROOT = pathlib.Path(tempfile.mkdtemp(prefix='hydrogen-vibe-ab-')).resolve()

files = {
    '.gitignore': '''__pycache__/\n.pytest_cache/\n''',
    'README.md': '''# SafeLedger\n\nImplement a production-quality in-memory account ledger. Amounts are integer cents; public methods must be safe under concurrent calls.\n\n## Acceptance contract\n\n- `Ledger(initial_balances)` accepts a mapping of non-empty account names to non-negative integer-cent balances. Reject booleans as integers.\n- `transfer(source, destination, amount, request_id)` requires known, distinct accounts; positive integer cents (not bool); and a non-empty string request id. Invalid input must not change balances or history.\n- A successful transfer atomically debits/credits and appends exactly one audit record. Insufficient funds must not partially mutate state.\n- Repeating the same request id with the same source, destination, and amount returns the original record without another mutation. Reusing an id with a different payload raises `DuplicateRequestError`.\n- Concurrent transfers must preserve all invariants; concurrent duplicates still create one record.\n- `balances()` returns an independent snapshot. `history(account=None)` returns an immutable snapshot and optionally filters by source or destination.\n- Raise clear public exceptions for insufficient funds and idempotency conflicts. Preserve a small, dependency-free API.\n\nRun the baseline tests before editing; add regression tests; run the entire suite after the last edit; inspect `git diff --check`, `git diff`, and `git status --short`.\n''',
    'src/safeledger/__init__.py': '''from .ledger import Ledger\n\n__all__ = ["Ledger"]\n''',
    'src/safeledger/ledger.py': '''"""A deliberately small in-memory ledger starter."""\n\nclass Ledger:\n    def __init__(self, initial_balances):\n        self._balances = dict(initial_balances)\n        self._history = []\n        self._requests = {}\n\n    def transfer(self, source, destination, amount, request_id):\n        if amount <= 0:\n            raise ValueError("amount must be positive")\n        if source not in self._balances or destination not in self._balances:\n            raise KeyError("unknown account")\n        if request_id in self._requests:\n            return self._requests[request_id]\n        if self._balances[source] < amount:\n            raise ValueError("insufficient funds")\n        self._balances[source] -= amount\n        self._balances[destination] += amount\n        record = {"request_id": request_id, "source": source, "destination": destination, "amount": amount}\n        self._history.append(record)\n        self._requests[request_id] = record\n        return record\n\n    def balances(self):\n        return self._balances\n\n    def history(self, account=None):\n        if account is None:\n            return self._history\n        return [r for r in self._history if r["source"] == account or r["destination"] == account]\n''',
    'tests/test_ledger.py': '''import sys\nfrom pathlib import Path\nsys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))\n\nimport pytest\nfrom safeledger import Ledger\n\n\ndef test_successful_transfer_updates_both_accounts_and_audit():\n    ledger = Ledger({"alice": 1000, "bob": 200})\n    result = ledger.transfer("alice", "bob", 125, "req-1")\n    assert ledger.balances() == {"alice": 875, "bob": 325}\n    assert result["request_id"] == "req-1"\n    assert ledger.history() == [result]\n\n\ndef test_insufficient_funds_is_atomic():\n    ledger = Ledger({"alice": 10, "bob": 2})\n    before = ledger.balances().copy()\n    with pytest.raises(ValueError):\n        ledger.transfer("alice", "bob", 11, "req-2")\n    assert ledger.balances() == before\n    assert ledger.history() == []\n\n\ndef test_exact_request_replay_is_idempotent():\n    ledger = Ledger({"alice": 100, "bob": 0})\n    first = ledger.transfer("alice", "bob", 25, "same")\n    second = ledger.transfer("alice", "bob", 25, "same")\n    assert second == first\n    assert ledger.balances() == {"alice": 75, "bob": 25}\n    assert len(ledger.history()) == 1\n''',
}
# Commit a pristine baseline so the coding agent can inspect a meaningful diff.
git_env = {**os.environ, 'GIT_CONFIG_GLOBAL': '/dev/null', 'GIT_CONFIG_NOSYSTEM': '1'}
if resume_setup:
    BASELINE, TREE = resume_setup['baseline'], resume_setup['tree']
else:
    (ROOT / 'src' / 'safeledger').mkdir(parents=True)
    (ROOT / 'tests').mkdir()
    for name, text in files.items():
        (ROOT / name).write_text(text, encoding='utf-8')
    subprocess.run(['git', 'init', '-q', '--template='], cwd=ROOT, env=git_env, check=True)
    subprocess.run(['git', 'add', '.'], cwd=ROOT, env=git_env, check=True)
    subprocess.run(['git', '-c', 'user.name=Vibe Harness', '-c', 'user.email=vibe@example.invalid',
                    'commit', '-qm', 'baseline: starter ledger'], cwd=ROOT, env=git_env, check=True)
    BASELINE = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, env=git_env, text=True).strip()
    TREE = subprocess.check_output(['git', 'rev-parse', 'HEAD^{tree}'], cwd=ROOT, env=git_env, text=True).strip()

LOG = OUT / 'trace.jsonl'


def api(path, payload, timeout=180):
    data = json.dumps(payload).encode()
    headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {KEY}'}
    for attempt in range(3):
        req = urllib.request.Request(BASE + path, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors='replace')[:1000]
            if e.code == 503 and attempt < 2:
                delay = max(1.0, min(10.0, float(e.headers.get('Retry-After') or 2)))
                print(f'RETRY 503 attempt={attempt + 1} sleep={delay}s detail={body}', flush=True)
                time.sleep(delay)
                continue
            return e.code, body
        except Exception as e:
            return 0, f'{type(e).__name__}: {e}'


TOOLS = [
    {'type': 'function', 'function': {'name': 'run_command', 'description': 'Run a Bash command in the writable /workspace repository. Supports pipelines, scripts, file edits, pytest and git. The sandbox has no network.',
     'parameters': {'type': 'object', 'properties': {'command': {'type': 'string'}, 'timeout': {'type': 'integer'}}, 'required': ['command']}}},
    {'type': 'function', 'function': {'name': 'read_file', 'description': 'Read a UTF-8 text file from the workspace.',
     'parameters': {'type': 'object', 'properties': {'path': {'type': 'string'}}, 'required': ['path']}}},
    {'type': 'function', 'function': {'name': 'write_file', 'description': 'Create or replace a UTF-8 text file in the workspace.',
     'parameters': {'type': 'object', 'properties': {'path': {'type': 'string'}, 'content': {'type': 'string'}}, 'required': ['path', 'content']}}},
]

def inside(path):
    p = pathlib.Path(path)
    if p.is_absolute():
        if p == pathlib.Path('/workspace'):
            return ROOT
        for base in (pathlib.Path('/workspace'), ROOT):
            if p == base or base in p.parents:
                tail = p.relative_to(base)
                resolved = (ROOT / tail).resolve()
                if ROOT not in resolved.parents and resolved != ROOT:
                    raise ValueError('path escapes isolated workspace')
                return resolved
        raise ValueError('absolute paths outside the isolated workspace are unavailable')
    resolved = (ROOT / p).resolve()
    if ROOT not in resolved.parents and resolved != ROOT:
        raise ValueError('path escapes isolated workspace')
    return resolved


def run_command(command, timeout=45):
    if not isinstance(command, str) or len(command) > 12000:
        return 'ERROR: invalid or overly long command'
    # Normal bash semantics inside an OS namespace. Only the temporary repository and
    # a read-only Python install are mounted; networking and other host paths are hidden.
    mounts = [
        'bwrap', '--unshare-all', '--die-with-parent', '--new-session', '--cap-drop', 'ALL', '--clearenv',
        '--ro-bind', '/usr', '/usr', '--ro-bind', '/lib', '/lib',
        '--ro-bind', '/lib64', '/lib64', '--symlink', 'usr/bin', '/bin',
        '--proc', '/proc', '--dev', '/dev', '--tmpfs', '/tmp',
        '--ro-bind', '/mnt/data/app/miniconda3/bin', '/mnt/data/app/miniconda3/bin',
        '--ro-bind', '/mnt/data/app/miniconda3/lib', '/mnt/data/app/miniconda3/lib',
        '--dir', '/workspace', '--bind', str(ROOT), '/workspace', '--chdir', '/workspace',
        '--setenv', 'PATH', '/mnt/data/app/miniconda3/bin:/usr/bin',
        '--setenv', 'HOME', '/tmp', '--setenv', 'PYTHONPATH', '/workspace/src',
        '--setenv', 'LC_ALL', 'C.UTF-8', '--setenv', 'GIT_CONFIG_NOSYSTEM', '1',
        '--setenv', 'PYTEST_DISABLE_PLUGIN_AUTOLOAD', '1',
        '--setenv', 'PYTHONDONTWRITEBYTECODE', '1', '--', '/usr/bin/bash', '-c', command,
    ]
    try:
        cp = subprocess.run(mounts, cwd=ROOT, text=True, errors='replace', stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=min(max(int(timeout), 1), 120))
        output = cp.stdout
        if len(output) > 12000:
            output = f'{output[:4000]}\n[... {len(output) - 12000} characters omitted ...]\n{output[-8000:]}'
        return f'Exit code: {cp.returncode}\nOutput:\n{output}'
    except subprocess.TimeoutExpired as e:
        out = e.stdout or ''
        if isinstance(out, bytes): out = out.decode(errors='replace')
        return f'ERROR: command timed out\n{out[-3000:]}'
    except Exception as e:
        return f'ERROR: {type(e).__name__}: {e}'


def execute(name, arguments):
    if not isinstance(arguments, dict):
        return 'ERROR: arguments must be an object'
    try:
        if name == 'read_file':
            p = inside(arguments.get('path', ''))
            if not p.is_file(): return f'ERROR: file not found: {arguments.get("path")}'
            if p.stat().st_size > 50000: return 'ERROR: file exceeds 50 KB read limit'
            return p.read_text(encoding='utf-8')
        if name == 'write_file':
            p = inside(arguments.get('path', ''))
            text = arguments.get('content')
            if not isinstance(text, str) or len(text) > 60000: return 'ERROR: invalid or overly large content'
            if p.exists() and not p.is_file(): return 'ERROR: path is not a regular file'
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(text, encoding='utf-8')
            return f'Wrote {p.relative_to(ROOT)} ({len(text)} chars)'
        if name == 'run_command':
            return run_command(arguments.get('command', ''), arguments.get('timeout', 45))
        return f'ERROR: unknown tool {name}'
    except Exception as e:
        return f'ERROR: {type(e).__name__}: {e}'


BRIEF_DEV = (
    "You are a coding agent in a real IDE. Use the provided tools to make and verify the requested repository changes. "
    "Be accurate about tool results; finish only with verified work."
)
STRUCTURED_DEV = (
    "You are a senior coding agent in a real IDE. Work through four checkpoints: "
    "(1) inspect the repository and run baseline tests; (2) implement the README contract while preserving the existing public API; "
    "(3) add focused regression/concurrency tests and rerun the full suite, fixing failures; "
    "(4) inspect diff, diff-check and status, then report verified evidence. "
    "Use the supplied tools for actual workspace changes. Never invent tool results or claim tools are unavailable after using them."
)
CLIENT_BRIDGE_DEV = '''You implement code changes in a repository through an external client. The client, not Gemini, executes each request and sends its real result as the next tool message. To request an action, emit a tool_call fence with a JSON object containing name and arguments, for example:

```tool_call
{"name":"read_file","arguments":{"path":"/workspace/README.md"}}
```

Available actions: read_file(path), write_file(path, content), run_command(command, timeout optional). The shell starts at /workspace and has no network. After a tool result, take the next action based on that result; a failing test is feedback to fix the code and rerun it. Give a normal final answer after the work is verified. Begin by reading the repository specification.'''
USER_TASK = '''In the SafeLedger repository at /workspace, complete the implementation specified by README.md without editing the README. Preserve the public API in `src/safeledger/__init__.py` and the existing `Ledger(initial_balances)`, `transfer(source, destination, amount, request_id)`, `balances()`, and `history(account=None)` interface. Meet all acceptance criteria, including strict integer-cent validation (reject bool), atomic thread-safe transfers, exact request-idempotency and conflict detection, and safe snapshots. Add regression and concurrency tests, then run the complete suite and inspect `git diff --check`, `git diff`, and `git status --short`. Use the workspace tools and report only verified results.'''

uses_relay_bridge = STYLE in {'brief', 'structured'}
instructions = {'brief': BRIEF_DEV, 'structured': STRUCTURED_DEV, 'client_bridge': CLIENT_BRIDGE_DEV}
messages = [
    {'role': 'system', 'content': instructions.get(STYLE, '')},
    {'role': 'user', 'content': USER_TASK}
]
if STYLE == 'smoke':
    messages = [{'role': 'user', 'content': 'What is 19 + 23? Reply with the number only.'}]
if resume_setup and messages != resume_setup['messages']:
    raise SystemExit('Original task or instructions changed')

max_turns = 1 if STYLE == 'smoke' else int(os.environ.get('VIBE_MAX_TURNS', '26'))
wall_limit = int(os.environ.get('VIBE_WALL_LIMIT_S', '600'))
if min(max_turns, wall_limit) < 1:
    raise SystemExit('invalid experiment watchdog')
meta = {'style': STYLE, 'model': MODEL, 'workspace': str(ROOT), 'baseline': BASELINE, 'tree': TREE,
        'readme_sha256': hashlib.sha256(files['README.md'].encode()).hexdigest(),
        'max_turns': max_turns, 'wall_limit_s': wall_limit, 'messages': messages,
         'transport': TRANSPORT, 'uses_relay_bridge': uses_relay_bridge, 'tools': TOOLS if uses_relay_bridge else []}
if CATCHUP:
    meta.update(evidence_mode='recorded_offline' if OFFLINE else 'live', tools=TOOLS)
if resume_setup:
    meta['resume_from'] = str(source)
(OUT / 'setup.json').write_text(json.dumps(meta, indent=2), encoding='utf-8')
print(f'START {MODEL} {STYLE}/{TRANSPORT} workspace={ROOT} tree={TREE}', flush=True)
preflight = run_command('set -eu; test "$PWD" = /workspace; test -f /workspace/README.md; '
                        'test ! -e /mnt/data/code; /bin/bash -c "python -V"; '
                        'python -m pytest -q; git diff --check; git status --short')
(OUT / 'preflight.log').write_text(preflight, encoding='utf-8')
if not preflight.startswith('Exit code: 0\n') or execute('read_file', {'path': '/workspace/README.md'}) != files['README.md']:
    raise SystemExit(f'PREFLIGHT FAILED\n{preflight[-1600:]}')
if os.environ.get('VIBE_PREFLIGHT_ONLY') == '1':
    print(preflight, flush=True)
    raise SystemExit(0)
start = time.monotonic()
direct = None
catchup = None
if CATCHUP:
    import atexit
    from safeledger_catchup import CatchupRun

    catchup = CatchupRun(OUT, os.environ.get('VIBE_COOKIE_FILE'), offline=OFFLINE)
    atexit.register(catchup.close)
elif TRANSPORT != 'relay':
    import atexit
    from session_transport import DirectTransport
    direct = DirectTransport(MODEL, TRANSPORT)
    atexit.register(direct.close)
trace = []
final_text = ''
status = 'turn_limit'
gate = CATCHUP or os.environ.get('VIBE_FEEDBACK') == '1'
feedback_count = 0
last_report = None
if gate:
    if TRANSPORT not in {'delta', 'catchup'}:
        raise SystemExit('This verifier feedback trial requires delta or catchup transport')
    os.environ['VIBE_EVIDENCE_DIR'] = str(OUT.parent)
    from verify_run import verify


def verify_at(turn):
    report = verify(OUT.name)
    with (OUT / 'verification_history.jsonl').open('a', encoding='utf-8') as log:
        log.write(json.dumps({'turn': turn, **report}, ensure_ascii=False) + '\n')
    return report


def rejection(report):
    failures = []
    if not report['readme_preserved']:
        failures.append('README.md has changed. Restore the original README.')
    for name, result in report['results'].items():
        if result['exit'] != 0:
            output = result['output'].strip()
            failures.append(f'{name} exited {result["exit"]}:\n{output[:1800]}')
    return '\n\n'.join(failures)


def feedback_message(failed):
    return ('I ran the project tests and independent acceptance checks on the current files. '
            'The independent checks reported the failure below. Continue in the same workspace, '
            'use the existing tools to fix the failure and add a regression assertion, '
            'rerun the project tests and git checks, then report the result.\n\n' + failed)


turn_offset = 0
if resume_setup:
    previous = [json.loads(line) for line in (source / 'trace.jsonl').read_text().splitlines() if line]
    failed_turn = previous[-1]
    if failed_turn['http'] != 0 or [f['upstream_http'] for f in failed_turn['wire']] != [502]:
        raise SystemExit('Expected a single upstream 502 at the interrupted turn')
    checkpoint = previous[-2]['metadata_after']
    if checkpoint != failed_turn['metadata_before'] or not all(checkpoint):
        raise SystemExit('Interrupted turn did not use the last accepted checkpoint')
    private_log = pathlib.Path(os.environ['VIBE_RESUME_LOG']).read_text(encoding='utf-8')
    turn_offset = failed_turn['turn']
    last_report = verify_at(turn_offset)
    failed = rejection(last_report)
    if not failed:
        raise SystemExit('Prior workspace already passes independent verification')
    restored = direct.restore(checkpoint, private_log, failed_turn['wire'][0]['prompt_hash'])
    feedback = feedback_message(failed)
    (OUT / 'resumption.json').write_text(json.dumps({**restored, 'feedback': feedback}, indent=2), encoding='utf-8')
    print('RESTORED', restored, flush=True)
    messages.append({'role': 'user', 'content': feedback})
    feedback_count += 1

for turn in range(turn_offset + 1, turn_offset + max_turns + 1):
    remaining = wall_limit - (time.monotonic() - start)
    if remaining <= 1:
        status = 'wall_limit'
        break
    payload = {'model': MODEL, 'messages': messages}
    if uses_relay_bridge:
        payload.update(tools=TOOLS, tool_choice='auto')
    request_bytes = len(json.dumps(payload).encode())
    t0 = time.monotonic()
    upstream = {}
    if catchup:
        http, data, upstream, enabled = catchup.run_turn(turn, messages, TOOLS, min(85, remaining))
    elif direct is None:
        http, data = api('/v1/chat/completions', payload, timeout=min(210, remaining))
    else:
        http, data, upstream = direct.send(messages, timeout=min(110, remaining))
    latency = round(time.monotonic() - t0, 2)
    item = {'turn': turn, 'latency_s': latency, 'http': http, 'request_bytes': request_bytes,
             'messages': len(messages), 'input_role': messages[-1]['role'], 'response': data, **upstream}
    if catchup:
        item['evidence_mode'] = meta['evidence_mode']
        item.pop('response')  # routing evidence contains counts, hashes and status, not conversation content
    if http != 200 or not isinstance(data, dict):
        status = 'transport_error'
    elif not data.get('choices'):
        status = 'empty_choices'
    else:
        choice = data['choices'][0]
        msg = choice.get('message') or {}
        if STYLE == 'client_bridge' and not catchup:
            parsed_text, parsed_calls = parse_tool_calls(msg.get('content') or '')
            msg = {**msg, 'content': parsed_text or None, 'tool_calls': parsed_calls}
        calls = msg.get('tool_calls') or []
        item.update(tool_calls=len(calls), usage=data.get('usage'), finish_reason=choice.get('finish_reason'))
        messages.append({'role': 'assistant', 'content': msg.get('content'), **({'tool_calls': calls} if calls else {})})
        for call_index, call in enumerate(calls):
            fn = call.get('function') or {}
            name = fn.get('name', '')
            raw = fn.get('arguments', '{}')
            try:
                args = json.loads(raw) if isinstance(raw, str) else raw
            except (TypeError, ValueError) as exc:
                args, result = {}, f'ERROR: malformed JSON arguments: {exc}'
            else:
                if catchup:
                    if name not in enabled:
                        result = 'ERROR: tool is not enabled for the current request'
                    else:
                        result, executed = catchup.execute_once(upstream['session_cid'], call['id'], name, args, execute)
                        item.setdefault('executed', []).append({'name': name, 'ran': executed,
                                                               'result_sha256': hashlib.sha256(result.encode()).hexdigest()})
                else:
                    result = execute(name, args)
            messages.append({'role': 'tool', 'tool_call_id': call.get('id') or f't{turn}-{call_index}',
                             'name': name, 'content': result})
            if not catchup:
                item.setdefault('executed', []).append({'name': name, 'arguments': args, 'result': result})
        if not calls:
            final_text = msg.get('content') or ''
            if gate:
                last_report = verify_at(turn)
                failed = rejection(last_report)
                item['accepted'] = not failed
                if failed:
                    feedback_count += 1
                    feedback = feedback_message(failed)
                    if not catchup:
                        item['feedback'] = feedback
                    messages.append({'role': 'user', 'content': feedback})
                else:
                    status = 'accepted'
            else:
                status = 'final_answer'
    with LOG.open('a', encoding='utf-8') as f:
        f.write(json.dumps(item, ensure_ascii=False) + '\n')
    trace.append(item)
    session = ''
    if catchup:
        session = (f' gateway={upstream["gateway"]} session={upstream.get("session_event")} '
                   f'reason={upstream.get("session_reason")} mode={upstream.get("send_mode")} '
                   f'cid={upstream.get("previous_cid")}->{upstream.get("session_cid")}')
        if upstream.get('fallback_trigger'):
            session += f' fallback={upstream["fallback_trigger"]}'
    print(f'TURN {turn} status={http} seconds={latency} calls={item.get("tool_calls", 0)} bytes={upstream.get("sent_prompt_bytes", request_bytes)}{session}', flush=True)
    if status != 'turn_limit':
        break

if gate and (not trace or 'accepted' not in trace[-1]):
    last_report = verify_at(turn_offset + len(trace))
summary = {'status': status, 'elapsed_s': round(time.monotonic() - start, 2), 'turns': len(trace),
           'tool_calls': sum(row.get('tool_calls', 0) for row in trace), 'http_last': trace[-1]['http'] if trace else None,
           'final': final_text}
if gate:
    summary['feedback_count'] = feedback_count
    summary['acceptance_passed'] = bool(last_report and not rejection(last_report))
if catchup:
    catchup.close()
    summary.update(evidence_mode=meta['evidence_mode'], handoff_verified=catchup.handoff_verified)
(OUT / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
print('END', f'{STYLE}/{TRANSPORT}', {k: v for k, v in summary.items() if k != 'final'}, flush=True)
if catchup and not (summary['acceptance_passed'] and summary['handoff_verified']):
    raise SystemExit(1)
