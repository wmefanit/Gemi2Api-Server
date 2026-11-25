"""Private SQLite index for confirmed Task conversation checkpoints."""
import fcntl
import json
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from task_transcript import MAX_STORED_MESSAGES, Stamp


class TaskSessionStore:
    def __init__(self, path):
        self.path = Path(path).expanduser().resolve()
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        old_umask = os.umask(0o077)
        try:
            self._init()
        finally:
            os.umask(old_umask)
        self.path.chmod(0o600)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=20)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA busy_timeout=20000')
        db.execute('PRAGMA foreign_keys=ON')
        return db

    def _init(self):
        with closing(self._connect()) as db, db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('''CREATE TABLE IF NOT EXISTS task_checkpoints (
                session_key TEXT PRIMARY KEY,
                pool_scope TEXT NOT NULL,
                account_fingerprint TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                tail_json TEXT NOT NULL,
                configuration_json TEXT NOT NULL,
                pending_json TEXT,
                receipt_json TEXT,
                updated_at REAL NOT NULL
            )''')
            db.execute('CREATE INDEX IF NOT EXISTS task_checkpoints_scope ON task_checkpoints(pool_scope)')

    @contextmanager
    def serialized(self):
        fd = os.open(self.path.with_suffix(self.path.suffix + '.lock'), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
        finally:
            os.close(fd)

    def list_scope(self, pool_scope):
        with closing(self._connect()) as db:
            rows = db.execute('SELECT * FROM task_checkpoints WHERE pool_scope=?', (pool_scope,)).fetchall()
        result = []
        for row in rows:
            result.append({
                'session_key': row['session_key'],
                'pool_scope': row['pool_scope'],
                'account_fingerprint': row['account_fingerprint'],
                'metadata': json.loads(row['metadata_json']),
                'tail': [Stamp.from_json(item) for item in json.loads(row['tail_json'])],
                'configuration': json.loads(row['configuration_json']),
                'pending': json.loads(row['pending_json']) if row['pending_json'] else None,
                'receipt': json.loads(row['receipt_json']) if row['receipt_json'] else None,
                'updated_at': row['updated_at'],
            })
        return result

    def save(self, *, session_key, pool_scope, account_fingerprint, metadata, tail, configuration,
             pending=None, receipt=None):
        if not session_key or (metadata is None and pending is None) or (
                metadata is not None and (len(metadata) != 3 or not all(metadata))):
            raise ValueError('Only a complete confirmed Gemini chat metadata checkpoint may be stored')
        tail = list(tail)[-MAX_STORED_MESSAGES:]
        with closing(self._connect()) as db, db:
            db.execute('''INSERT INTO task_checkpoints
                (session_key,pool_scope,account_fingerprint,metadata_json,tail_json,configuration_json,
                 pending_json,receipt_json,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?)
                ON CONFLICT(session_key) DO UPDATE SET
                    metadata_json=excluded.metadata_json,
                    tail_json=excluded.tail_json,
                    configuration_json=excluded.configuration_json,
                    pending_json=excluded.pending_json,
                    receipt_json=excluded.receipt_json,
                    updated_at=excluded.updated_at''', (
                session_key, pool_scope, account_fingerprint, json.dumps(metadata, separators=(',', ':')),
                json.dumps([stamp.to_json() for stamp in tail], separators=(',', ':')),
                json.dumps(configuration, separators=(',', ':')),
                json.dumps(pending, separators=(',', ':')) if pending else None,
                json.dumps(receipt, separators=(',', ':')) if receipt else None, time.time(),
            ))

    def discard_pending(self, checkpoint):
        if checkpoint['metadata'] is not None:
            self.save(**{key: checkpoint[key] for key in (
                'session_key', 'pool_scope', 'account_fingerprint', 'metadata', 'tail', 'configuration', 'receipt')})
        else:
            with closing(self._connect()) as db, db:
                db.execute('DELETE FROM task_checkpoints WHERE session_key=?', (checkpoint['session_key'],))
