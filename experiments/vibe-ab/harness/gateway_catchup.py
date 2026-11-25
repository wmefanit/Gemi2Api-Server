"""Use a single gateway's verified Task checkpoint to send a missing message suffix."""
import asyncio
import hashlib
import json
import uuid
from dataclasses import dataclass

import main
from cookie_pool import CookiePoolUnavailable
from gemini_models import BUILTIN_MODELS, build_model_arg
from gemini_tools import parse_tool_calls
from session_probe import fp
from session_transport import DirectTransport
from task_readback import completed_turn
from task_session_store import TaskSessionStore
from task_transcript import MAX_STORED_MESSAGES, Stamp, Transcript, digest, locate_tail


MODEL = 'gemini-4-hydrogen-task'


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


MODELS = {name: BUILTIN_MODELS[name] for name in (
    MODEL, 'gemini-4-hydrogen', 'gemini-4-neon', 'gemini-4-carbon', 'gemini-4-carbon-task',
)}
MAX_REPLAY_BYTES = 16 * 1024


class RoutedCatchupTransport(DirectTransport):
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

    async def _send(self, messages, *, pool_scope, model=MODEL, tools=None, tool_choice=None, requires_history=False,
                    generation_timeout=75):
        self.stats.update(request_id=uuid.uuid4().hex, requested_model=model, session_event='blocked',
                          session_reason='invalid_request', previous_cid=None, session_cid=None,
                          send_mode='none', skipped_messages=0, anchor_messages=0, sent_messages=0, sent_roles=[])
        if not isinstance(pool_scope, str) or not pool_scope or model not in MODELS:
            raise ValueError('A trusted pool scope and supported experiment model are required')
        if not messages or messages[-1].get('role') not in {'user', 'tool'}:
            raise ValueError('The input must end in a user message or tool result')
        transcript = Transcript(messages)
        self.model, self.spec = model, MODELS[model]
        self.stats['session_reason'] = 'store_busy'
        with self.store.serialized():
            try:
                return await self._route(transcript, pool_scope, tools, tool_choice, requires_history, generation_timeout)
            finally:
                self._release()

    def _release(self):
        if self.lease is not None:
            self.lease.release()
        self.chat = self.lease = None

    async def _pool(self):
        if self.pool is None:
            self.pool = await main.get_gemini_pool()
            self.pool.install_shim = None
            # The default validator generates a separate chat before the counted request.
            self.pool.validator = None
        return self.pool

    async def _acquire(self, owner=None):
        pool = await self._pool()
        configured = {slot.entry.psid for slot in pool.slots}
        excluded = {psid for psid in configured if owner is not None and digest(psid) != owner}
        if owner is not None and excluded == configured:
            return 'original_account_missing'
        reason = 'original_account_unavailable' if owner is not None else 'account_unavailable'
        while configured - excluded:
            try:
                lease = await pool.acquire(exclude=excluded)
            except CookiePoolUnavailable:
                break
            status = lease.client.account_status.name
            self.stats['account_status_before'] = status
            if status != 'UNAUTHENTICATED':
                self.lease = lease
                return None
            excluded.add(lease.psid)
            lease.release()
            reason = 'upstream_unauthenticated'
        return reason

    async def _select_lease(self, transcript, heads, head, offset, reason):
        """Try another evidenced continuation before allowing a short replay."""
        if head is None:
            return head, offset, reason
        tried = set()
        trigger = retryable_failure = None
        while head is not None:
            owner = head['account_fingerprint']
            self.stats['session_reason'] = 'original_account_unavailable'
            failure = await self._acquire(owner)
            if failure is None:
                return head, offset, 'alternate_checkpoint' if trigger else reason
            if trigger is None:
                trigger = failure
                self.stats.update(fallback_trigger=trigger, unavailable_cid=self.stats['previous_cid'])
            if failure != 'original_account_missing':
                retryable_failure = failure
            tried.add(owner)
            configured = {digest(slot.entry.psid) for slot in self.pool.slots}
            head, offset, count, alternate = locate_tail(transcript, [
                item for item in heads if item['account_fingerprint'] in configured - tried
            ])
            if alternate in {'ambiguous_anchor', 'history_conflict'}:
                self.stats['session_reason'] = alternate
                raise RuntimeError('No unique accessible continuation')
            if head is not None:
                self.stats.update(anchor_messages=count, previous_cid=fp(head['metadata'][0]))
                if head['pending']:
                    self.stats.update(session_event='unconfirmed', session_reason='prior_request_unconfirmed')
                    raise RuntimeError('The alternate checkpoint has a pending request')
        if retryable_failure:
            self.stats['session_reason'] = retryable_failure
            raise RuntimeError('No usable lease for any matching continuation')
        return None, 0, trigger

    @staticmethod
    def _fields(head):
        return {name: head[name] for name in (
            'session_key', 'pool_scope', 'account_fingerprint', 'metadata', 'tail', 'configuration', 'receipt')}

    def _commit(self, head, pending, metadata, text):
        text, calls = parse_tool_calls(text)
        reply = {'role': 'assistant', 'content': text or None}
        for index, call in enumerate(calls):
            call['id'] = 'call_' + digest([metadata, index])[:24]
        if calls:
            reply['tool_calls'] = calls
        elif not text:
            raise RuntimeError('Empty response cannot advance checkpoint')
        response = {'model': pending['model'], 'choices': [{'message': reply,
                                                           'finish_reason': 'tool_calls' if calls else 'stop'}]}
        checkpoint = self._fields(head)
        checkpoint.update(metadata=metadata, configuration=pending['configuration'],
                          tail=[*(Stamp.from_json(stamp) for stamp in pending['tail']), *Transcript([reply]).stamps],
                          receipt={'request_hash': pending['request_hash'], 'response': response})
        self.store.save(**checkpoint)
        self.stats.update(session_event='resumed' if self.stats['send_mode'] == 'suffix' else (
            'replaced' if self.stats['previous_cid'] else 'started'), session_cid=fp(metadata[0]))
        return response

    async def _recover(self, head):
        if not head['metadata']:
            return None
        try:
            result = await asyncio.wait_for(completed_turn(self.lease.client, head['metadata'],
                                                           head['pending']['prompt_digest']), 8)
        except Exception:
            return None  # no evidence of acceptance or rejection; keep the pending record
        if result is None:
            return None
        metadata, text = result
        reply = self._commit(head, head['pending'], metadata, text)
        self.stats.update(session_event='resumed', session_reason='reconciled',
                          metadata_after=[fp(value) for value in metadata])
        return reply

    async def _route(self, transcript, scope, tools, choice, requires_history, generation_timeout):
        messages = transcript.messages
        request_hash = digest([self.model, messages, tools, choice])
        input_hash = digest([stamp.to_json() for stamp in transcript.stamps])
        heads = self.store.list_scope(scope)
        head, offset, count, reason = locate_tail(transcript, heads)
        exact = [item for item in heads if item['pending']
                 and item['pending']['request_hash'] == request_hash]
        receipts = [item for item in heads if len(transcript.stamps) >= 2 and item['receipt']
                    and item['receipt']['request_hash'] == request_hash]
        if not exact and any(item['pending'] and item['metadata'] is None
                             and item['pending'].get('input_hash') == input_hash for item in heads):
            self.stats.update(session_event='unconfirmed', session_reason='prior_request_unconfirmed')
            raise RuntimeError('A cold-start request with the same dialogue is still unconfirmed')
        if (len(receipts) == 1 and not exact and reason != 'ambiguous_anchor'
                and (head is None or head['session_key'] == receipts[0]['session_key'])):
            cid = fp(receipts[0]['metadata'][0])
            self.stats.update(session_event='resumed', session_reason='receipt_match',
                              previous_cid=cid, session_cid=cid, send_mode='receipt')
            return receipts[0]['receipt']['response']
        if len(exact) > 1 or len(receipts) > 1 or (exact and receipts):
            self.stats.update(session_event='unconfirmed', session_reason='ambiguous_pending')
            raise RuntimeError('More than one pending request matches')
        pending_head = exact[0] if exact else head if head and head['pending'] else None
        if pending_head:
            metadata = pending_head['metadata']
            self.stats.update(session_event='unconfirmed', session_reason='prior_request_unconfirmed',
                              previous_cid=fp(metadata[0]) if metadata else None)
            if not metadata or await self._acquire(pending_head['account_fingerprint']) is not None:
                raise RuntimeError('Original pending session is unavailable')
            recovered = await self._recover(pending_head)
            if recovered is None:
                raise RuntimeError('Prior upstream request still needs reconciliation')
            if exact:
                self.stats['send_mode'] = 'readback'
                return recovered
            self._release()
            heads = self.store.list_scope(scope)
            head, offset, count, reason = locate_tail(transcript, heads)
            if head is None or head['session_key'] != pending_head['session_key']:
                self.stats.update(session_event='blocked', session_reason='reconciled_but_history_diverged')
                raise RuntimeError('Retry the prior request or provide its confirmed reply')

        self.stats.update(routing_decision=reason, anchor_messages=count, session_reason=reason,
                          session_event='blocked', session_cid=None)
        if reason in {'ambiguous_anchor', 'history_conflict'}:
            raise RuntimeError('Cannot identify a safe continuation: provide more dialogue history')
        if head is None and requires_history and len(transcript.stamps) < 2:
            self.stats['session_reason'] = 'missing_history'
            raise RuntimeError('An external response ID alone cannot restore the dialogue')
        self.stats['previous_cid'] = fp(head['metadata'][0]) if head else None
        head, offset, reason = await self._select_lease(transcript, heads, head, offset, reason)
        previous = head['metadata'][0] if head else None
        prior_config = head['configuration'] if head else {}
        configuration, overlay = self._configuration(transcript, offset, prior_config, tools, choice)
        full = transcript.render(configuration=self._configuration(transcript, 0, {}, tools, choice)[1],
                                 validate=False)
        self.stats['full_prompt_bytes'] = len(full.encode())
        replay = not offset and len(transcript.stamps) > 1
        if replay:
            self.stats['fallback_trigger'] = reason
        if replay and self.stats['full_prompt_bytes'] > self.max_replay_bytes:
            self.stats.update(session_reason='replay_limit', fallback_trigger=reason)
            raise RuntimeError('Refusing to automatically replay a long transcript without a usable checkpoint')
        self.stats['session_reason'] = 'missing_tool_context'
        sent = transcript.render(offset, configuration=overlay)
        self.stats['session_reason'] = 'account_unavailable'
        if self.lease is None:
            failure = await self._acquire()
            if failure:
                self.stats['session_reason'] = failure
                raise RuntimeError('No authenticated generation connection')
        if head is None:
            head = {'session_key': uuid.uuid4().hex, 'pool_scope': scope,
                    'account_fingerprint': digest(self.lease.psid), 'metadata': None,
                    'tail': [], 'configuration': {}, 'receipt': None}
        pending = {'request_hash': request_hash, 'input_hash': input_hash,
                   'prompt_digest': digest(sent), 'model': self.model,
                   'configuration': configuration,
                   'tail': [stamp.to_json() for stamp in [*head['tail'], *(
                       stamp for index, stamp in zip(transcript.message_indices, transcript.stamps)
                       if index >= offset)][-MAX_STORED_MESSAGES:]]}
        self.chat = self.lease.client.start_chat(model=build_model_arg(self.spec), metadata=head['metadata'])
        self.store.save(**self._fields(head), pending=pending)
        start = len(self.tap.frames)
        self.stats.update(session_event='unconfirmed', session_reason=reason,
                          send_mode='suffix' if offset else 'full', skipped_messages=offset,
                          sent_messages=len(messages) - offset,
                          sent_roles=[item['role'] for item in messages[offset:]])
        try:
            response = await asyncio.wait_for(self._generate_prompt(sent, len(full.encode())), generation_timeout)
            metadata = list(self.chat.metadata[:3])
            if head['metadata'] and metadata[1] == head['metadata'][1]:
                raise RuntimeError('Upstream did not advance the reply ID')
            return self._commit(head, pending, metadata, response['choices'][0]['message']['content'])
        except (Exception, asyncio.CancelledError) as error:
            if len(self.tap.frames) == start:
                self.store.discard_pending(head)
                self.stats.update(session_event='blocked', session_reason='not_sent')
            else:
                self.stats['session_reason'] = 'upstream_unconfirmed'
                observed_cid = self.chat.cid
                if previous and observed_cid and observed_cid != previous:
                    self.stats.update(session_reason='upstream_changed_cid', observed_cid=fp(observed_cid))
                if not isinstance(error, asyncio.CancelledError):
                    recovered = await self._recover({**head, 'pending': pending})
                    if recovered is not None:
                        return recovered
            raise

    @staticmethod
    def _configuration(transcript, offset, previous, tools, choice):
        overlay = []
        instructions = [block for _, block in transcript.instructions]
        instructions_hash = digest(instructions) if instructions else previous.get('instructions')
        if offset and instructions and instructions_hash != previous.get('instructions'):
            overlay.extend(block for index, block in transcript.instructions if index < offset)
        tools_hash = digest([tools, choice]) if tools is not None or choice is not None else None
        if tools_hash != previous.get('tools'):
            overlay.append('Current client tools (replaces the previous list): '
                           + json.dumps({'tools': tools or [], 'tool_choice': choice}, ensure_ascii=False, sort_keys=True)
                           + '\nUse the established tool_call fence for available tools only. '
                             'Past tool calls and results are history, not requests to run again.')
        return {'instructions': instructions_hash, 'tools': tools_hash}, overlay
