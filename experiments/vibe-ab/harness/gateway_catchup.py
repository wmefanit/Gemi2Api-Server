"""Use a single gateway's verified Task checkpoint to send a missing message suffix."""
import asyncio
import hashlib
import json
from dataclasses import dataclass

import main
from gemini_models import build_model_arg
from gemini_tools import parse_tool_calls
from session_probe import fp
from session_transport import DirectTransport
from task_catchup import MODEL, MODELS, MAX_REPLAY_BYTES, CatchupRequest
from task_session_store import TaskSessionStore


def transcript_digest(messages):
    normalized = [main.Message(**message).model_dump(mode='json', exclude_none=True)
                  for message in messages]
    encoded = json.dumps(normalized, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(encoded.encode()).hexdigest()


def validate_transcript(messages):
    if not messages or messages[-1]['role'] not in {'user', 'tool'}:
        raise ValueError('Expected a transcript ending in a user message or tool result')
    if any(message.get('content') is not None and not isinstance(message['content'], str)
           for message in messages):
        raise ValueError('The Task catch-up experiment accepts text messages only')


@dataclass(frozen=True)
class Checkpoint:
    size: int
    digest: str
    metadata: tuple

    def mismatch_reason(self, messages, metadata):
        if self.metadata != tuple(metadata[:3]):
            return 'metadata_mismatch'
        if self.size >= len(messages):
            return 'insufficient_history'
        if self.digest != transcript_digest(messages[:self.size]):
            return 'prefix_mismatch'
        return None


class CatchupTransport(DirectTransport):
    """Original prefix-only control, retained for the transport regressions."""

    def __init__(self):
        super().__init__(MODEL, 'delta')
        self.checkpoint = None
        self.uncertain = False

    async def _send(self, messages):
        validate_transcript(messages)
        return await self._send_transcript(messages)

    async def _send_transcript(self, messages):
        if self.uncertain:
            raise RuntimeError('Prior upstream request needs reconciliation before sending again')
        if self.lease is None:
            await self._open()

        checkpoint = self.checkpoint
        previous_cid = self.chat.cid or (checkpoint.metadata[0] if checkpoint else None)
        reason = ('checkpoint_missing' if previous_cid else 'cold_start')
        offset = 0
        if checkpoint:
            mismatch = checkpoint.mismatch_reason(messages, self.chat.metadata)
            reason = mismatch or 'checkpoint_match'
            if mismatch is None:
                offset = checkpoint.size
        if not offset and self.chat.cid:
            self.chat = self.lease.client.start_chat(model=build_model_arg(self.spec))

        plan = {'send_mode': 'suffix' if offset else 'full', 'skipped_messages': offset,
                'sent_roles': [message['role'] for message in messages[offset:]]}
        session_event, cid = 'unconfirmed', None
        try:
            response = await super()._send(messages, offset=offset)
            choice = response['choices'][0]
            text, calls = parse_tool_calls(choice['message']['content'])
            assistant = {'role': 'assistant', 'content': text or None}
            if calls:
                assistant['tool_calls'] = calls
            elif not text:
                raise RuntimeError('Empty Task reply cannot advance the transcript checkpoint')
            self.checkpoint = Checkpoint(len(messages) + 1, transcript_digest([*messages, assistant]),
                                         tuple(self.chat.metadata[:3]))
            choice['message'] = assistant
            choice['finish_reason'] = 'tool_calls' if calls else 'stop'
            cid = self.chat.cid
            if not previous_cid:
                session_event = 'started'
            elif previous_cid == cid:
                session_event = 'resumed'
            else:
                session_event = 'replaced'
            return response
        except (Exception, asyncio.CancelledError):
            self.uncertain = True
            raise
        finally:
            self.stats.update(plan, session_event=session_event, session_reason=reason,
                              previous_cid=fp(previous_cid), session_cid=fp(cid))


class RoutedCatchupTransport(CatchupRequest, DirectTransport):
    """One isolated gateway worker. The trusted ingress supplies an authorized pool scope."""

    def __init__(self, store_path, *, max_replay_bytes=MAX_REPLAY_BYTES):
        self.store = TaskSessionStore(store_path)
        self.max_replay_bytes = max_replay_bytes
        super().__init__(MODEL, 'delta')

    def send(self, messages, timeout, **options):
        status, data, stats = super().send(messages, timeout, generation_timeout=max(0.1, timeout * 0.88), **options)
        if status != 200:
            data = stats.get('session_reason', 'request_rejected')
        return status, data, stats

    async def _pool(self):
        if self.pool is None:
            self.pool = await main.get_gemini_pool()
            self.pool.install_shim = None
            # The default validator generates a separate chat before the counted request.
            self.pool.validator = None
        return self.pool

    def _wire_count(self):
        return len(self.tap.frames)
