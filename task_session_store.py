"""Task 会话断点的私有 SQLite 存储。"""
import fcntl
import hashlib
import json
import logging
import os
import sqlite3
import time
import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path

from task_transcript import MAX_STORED_MESSAGES, Stamp, Transcript

logger = logging.getLogger(__name__)


class StoreBusy(RuntimeError):
    """等待其它请求释放会话库超时。"""


# 一次请求会占着会话库直到上游返回。并发请求应当排队等待，
# 而不是一撞锁就报 503；等待上限略大于一次生成的最长耗时。
STORE_WAIT = float(os.environ.get('TASK_CATCHUP_STORE_WAIT', '240') or 240)

# 同一进程内按会话排队；跨进程靠每个会话一个 flock 文件。
_LOCKS = {}
DEFAULT_TASK_CATCHUP_TTL_DAYS = 7
PRUNE_INTERVAL_SECONDS = 3600.0


def task_catchup_ttl_days() -> int:
    raw = os.environ.get('TASK_CATCHUP_TTL_DAYS', str(DEFAULT_TASK_CATCHUP_TTL_DAYS))
    try:
        return max(0, int(str(raw).strip() or DEFAULT_TASK_CATCHUP_TTL_DAYS))
    except (TypeError, ValueError):
        return DEFAULT_TASK_CATCHUP_TTL_DAYS


def _read_tail(raw_tail, receipt):
    saved = json.loads(raw_tail)
    tail = [Stamp.from_json(item) for item in saved]
    if not tail or 'link_aliases' in saved[-1] or not receipt:
        return tail
    choices = (receipt.get('response') or {}).get('choices') or []
    if choices:
        reply = choices[0]['message']
        text = reply.get('content') or ''
        if isinstance(text, str) and '](' in text:
            stamp = Transcript([reply]).stamps[0]
            # 确认回执是尾轮后，从旧回执补出新旧显示名对应的指纹。
            if stamp.link_aliases and stamp.semantic == tail[-1].semantic:
                aliases = tuple(dict.fromkeys((*tail[-1].link_aliases, *stamp.link_aliases)))
                tail[-1] = replace(tail[-1], link_aliases=aliases)
    return tail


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
        self._last_prune_at = 0.0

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

    @asynccontextmanager
    async def session_locked(self, key, timeout=None):
        """只锁一个会话：不同会话并行，同一会话排队。

        会话内认不出归属时（冷启动、歧义）传 scope: 前缀的 key，让建会话这件事串行。
        等待必须让出事件循环，否则同一进程里持有者永远跑不完。
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + (STORE_WAIT if timeout is None else timeout)
        guard = _LOCKS.setdefault((str(self.path), key), asyncio.Lock())
        try:
            await asyncio.wait_for(guard.acquire(), max(0.001, deadline - loop.time()))
        except (asyncio.TimeoutError, TimeoutError):
            raise StoreBusy('同一个会话仍在生成')
        try:
            name = hashlib.sha256(key.encode()).hexdigest()[:32] + '.lock'
            fd = os.open(self._lock_dir() / name, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                waited = False
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            raise StoreBusy('另一个进程仍持有同一个会话')
                        if not waited:
                            waited = True
                            logger.info('会话 %s 正在生成，排队等待', key[:8])
                        await asyncio.sleep(min(0.05, remaining))
                yield
            finally:
                os.close(fd)
        finally:
            guard.release()

    def _lock_dir(self):
        path = self.path.with_suffix(self.path.suffix + '.locks')
        path.mkdir(mode=0o700, exist_ok=True)
        return path

    def prune_expired(self, ttl_days=None, *, now=None, force=False):
        days = task_catchup_ttl_days() if ttl_days is None else max(0, int(ttl_days))
        if days <= 0:
            return 0
        ts = time.time() if now is None else float(now)
        if not force and (ts - self._last_prune_at) < PRUNE_INTERVAL_SECONDS:
            return 0
        self._last_prune_at = ts
        cutoff = ts - days * 86400.0
        with closing(self._connect()) as db, db:
            cur = db.execute(
                "DELETE FROM task_checkpoints WHERE updated_at < ? AND (pending_json IS NULL OR pending_json = '')",
                (cutoff,),
            )
            deleted = int(cur.rowcount or 0)
        if deleted > 0:
            logger.info('已清理 %d 条超过 %d 天的过期 Task 会话断点', deleted, days)
        return deleted

    def list_scope(self, pool_scope):
        self.prune_expired()
        with closing(self._connect()) as db:
            rows = db.execute('SELECT * FROM task_checkpoints WHERE pool_scope=?', (pool_scope,)).fetchall()
        result = []
        for row in rows:
            receipt = json.loads(row['receipt_json']) if row['receipt_json'] else None
            result.append({
                'session_key': row['session_key'],
                'pool_scope': row['pool_scope'],
                'account_fingerprint': row['account_fingerprint'],
                'metadata': json.loads(row['metadata_json']),
                'tail': _read_tail(row['tail_json'], receipt),
                'configuration': json.loads(row['configuration_json']),
                'pending': json.loads(row['pending_json']) if row['pending_json'] else None,
                'receipt': receipt,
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
                    account_fingerprint=excluded.account_fingerprint,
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

    def recent_account_session_counts(self, window_seconds=1800.0, *, now=None):
        window = float(window_seconds or 0)
        if window <= 0:
            return {}
        cutoff = (time.time() if now is None else float(now)) - window
        with closing(self._connect()) as db:
            rows = db.execute(
                'SELECT account_fingerprint, COUNT(*) AS cnt FROM task_checkpoints WHERE updated_at >= ? GROUP BY account_fingerprint',
                (cutoff,),
            ).fetchall()
        return {row['account_fingerprint']: int(row['cnt']) for row in rows if row['account_fingerprint']}
