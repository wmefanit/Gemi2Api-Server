"""Network-free upstream for replaying previously recorded SafeLedger responses."""
import json
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

from curl_cffi.requests import AsyncSession
from gemini_webapi import ChatSession

from gemini_models import MODEL_HEADER_KEY


def safeledger_replies():
    evidence = Path(__file__).resolve().parent.parent / 'evidence'

    def replies(case):
        with (evidence / case / 'trace.jsonl').open() as stream:
            for row in map(json.loads, stream):
                if row['http'] == 200:
                    yield row['response']['choices'][0]['message']['content']

    before = list(replies('task_feedback_gated'))
    after = list(replies('task_feedback_resumed'))
    if (len(before), len(after)) != (10, 4):
        raise ValueError('Recorded SafeLedger fixture has unexpected turn counts')
    checkpoint = 'Offline replay checkpoint; run the independent verifier on the current workspace.'
    return {'a_start': before[:2], 'b': before[2:5], 'a_resume': [*before[5:], checkpoint, *after, checkpoint]}


class RecordedPool:
    """Drive the same SDK ChatSession and wire rewrite; never open an HTTP connection."""

    def __init__(self, replies):
        self.replies = iter(replies)
        self.account = 'offline-safeledger'
        self.slots = [SimpleNamespace(entry=SimpleNamespace(psid=self.account))]
        self.account_status = SimpleNamespace(name='OFFLINE_REPLAY')
        self.original_stream = AsyncSession.stream

        @asynccontextmanager
        async def offline_stream(*args, **kwargs):
            yield SimpleNamespace(status_code=200)

        # Install before the worker's WireTap and restore after its close.
        AsyncSession.stream = offline_stream

    async def acquire(self, exclude=None):
        if self.account in (exclude or ()):
            raise RuntimeError('Offline account excluded')
        return SimpleNamespace(client=self, psid=self.account, release=lambda: None)

    async def close(self):
        pass

    def restore_stream(self):
        AsyncSession.stream = self.original_stream

    def start_chat(self, **options):
        return ChatSession(self, **options)

    async def generate_content(self, prompt, *, chat, model, temporary, current_retry, **kwargs):
        assert current_retry == 0
        text = next(self.replies, None)
        if text is None:
            raise RuntimeError('Offline fixture exhausted')
        inner = [None] * 81
        inner[0], inner[2], inner[45] = [prompt], chat.metadata, int(temporary)
        async with AsyncSession.stream(None, 'POST', '/StreamGenerate',
                                       headers={MODEL_HEADER_KEY: '[]'},
                                       data={'f.req': json.dumps([None, json.dumps(inner)])}):
            pass
        metadata = [chat.cid or 'offline-' + uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex]
        chat.metadata = metadata
        return SimpleNamespace(text=text, metadata=metadata)
