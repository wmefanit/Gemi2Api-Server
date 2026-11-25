"""Drive the SafeLedger client through A → B → restarted A, without a relay."""
import secrets
import sqlite3
from contextlib import ExitStack, closing

from gateway_catchup_probe import MODEL, gateway, request
from task_transcript import digest


CONTROL = 'gemini-4-neon'
SWITCH_BACK = 6


class CatchupRun:
    def __init__(self, out, cookie_file, *, offline=False):
        if not offline and not cookie_file:
            raise ValueError('Live catch-up requires an explicit VIBE_COOKIE_FILE')
        self.out = out
        self.cookie_file = None if offline else cookie_file
        self.replies = {}
        if offline:
            from recorded_gateway import safeledger_replies

            self.replies = safeledger_replies()
        self.keys = tuple(secrets.token_urlsafe(18) for _ in range(2))
        self.grants = dict.fromkeys(self.keys, 'safeledger-project')
        self.stack = ExitStack()
        self.worker = None
        self.a_cid = self.b_cid = None
        self.a_metadata = None
        self.a_head = self.clip = 0
        self.handoff_verified = False
        self.journal = out / 'tool_results.sqlite'
        with closing(sqlite3.connect(self.journal)) as db:
            self.journal.chmod(0o600)
            db.execute('''CREATE TABLE tool_results (
                call_id TEXT PRIMARY KEY, identity TEXT NOT NULL, result TEXT
            )''')

    def _switch(self, name, stage):
        self.stack.close()
        self.worker = self.stack.enter_context(gateway(
            self.cookie_file, self.out / f'{name}.sqlite', self.grants, replies=self.replies.get(stage)))

    def close(self):
        self.stack.close()

    def run_turn(self, turn, messages, tools, timeout):
        if turn == 1:
            self._switch('a', 'a_start')
        elif turn == 3:
            self._switch('b', 'b')
        elif turn == SWITCH_BACK:
            self._switch('a', 'a_resume')
        clipped = self.clip if turn >= SWITCH_BACK else 0
        is_b = 3 <= turn < SWITCH_BACK
        count = 1 if turn == 1 else len(tools) if turn >= SWITCH_BACK else 2
        # The original list is command/read/write. Load read first, then command, then write.
        loaded = (tools[1], tools[0], *tools[2:])[:count]
        payload = {'messages': messages[clipped:], 'model': CONTROL if is_b else MODEL,
                   'tools': list(loaded), 'tool_choice': 'auto'}
        status, data, stats = request(self.worker, self.keys[1 if turn >= SWITCH_BACK else 0], payload, timeout)
        enabled = {item['function']['name'] for item in loaded}
        stats.update(gateway='B' if is_b else 'A', client_messages=len(payload['messages']),
                     client_trimmed_messages=clipped, enabled_tools=sorted(enabled))
        if status == 200:
            cid = stats['session_cid']
            if turn == 1:
                self.a_cid, self.clip = cid, len(messages) + 1
            elif turn == 2:
                assert self.a_cid == cid and stats['session_event'] == 'resumed'
                self.a_head = len(messages) + 1  # include this reply, not the tool results about to be executed
                self.a_metadata = stats['metadata_after']
            elif turn == 3:
                assert cid != self.a_cid and stats['session_event'] == 'started'
                self.b_cid = cid
            elif is_b:
                assert self.b_cid == cid and stats['session_event'] == 'resumed'
            elif turn >= SWITCH_BACK:
                assert self.a_cid == cid and stats['session_event'] == 'resumed'
                if turn == SWITCH_BACK:
                    offset = self.a_head - clipped
                    assert stats['send_mode'] == 'suffix' and stats['skipped_messages'] == offset
                    assert stats['anchor_messages'] >= 2
                    assert stats['sent_roles'] == [message['role'] for message in payload['messages'][offset:]]
                    assert stats['metadata_before'] == self.a_metadata
                    frame, = stats['wire']
                    assert frame['metadata'] == self.a_metadata
                    assert frame['prompt_bytes'] == stats['sent_prompt_bytes']
                    self.handoff_verified = True
                    stats['handoff_verified'] = True
            for frame in stats['wire']:
                assert frame['feature'] == (None if is_b else 40)
        return status, data, stats, enabled

    def execute_once(self, session, call_id, name, args, execute):
        identity = digest([session, name, args])
        with closing(sqlite3.connect(self.journal)) as db:
            db.execute('BEGIN IMMEDIATE')
            prior = db.execute('SELECT identity,result FROM tool_results WHERE call_id=?', (call_id,)).fetchone()
            if prior is not None:
                if prior[0] != identity or prior[1] is None:
                    raise RuntimeError('Tool result is pending or the call identity changed; will not execute again')
                return prior[1], False
            db.execute('INSERT INTO tool_results VALUES (?, ?, NULL)', (call_id, identity))
            db.commit()
            result = execute(name, args)
            db.execute('UPDATE tool_results SET result=? WHERE call_id=?', (result, call_id))
            db.commit()
            return result, True
