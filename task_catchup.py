"""异步续接路由，由服务入口和隔离实验共用。"""
import asyncio
import hashlib
import json
import logging
import os
import uuid

from cookie_pool import CookiePoolUnauthenticated, CookiePoolUnavailable
from gemini_models import BUILTIN_MODELS, FEATURE_TASK, HEX_HYDROGEN_4, build_model_arg
from gemini_tools import parse_tool_calls
from pa_task_session import PaTaskSession
from task_readback import ABSENT, completed_turn
from task_session_store import StoreBusy
from task_transcript import MAX_STORED_MESSAGES, Stamp, Transcript, digest, is_client_rewind, locate_tail

logger = logging.getLogger(__name__)


class SessionMoved(RuntimeError):
    """读完断点、拿到会话锁之后，发现这段对话已经落到别的会话上。"""


MODEL = 'gemini-4-hydrogen-task'
MODELS = {name: BUILTIN_MODELS[name] for name in (
    MODEL, 'gemini-4-hydrogen', 'gemini-4-neon', 'gemini-4-carbon', 'gemini-4-carbon-task',
)}
MAX_REPLAY_BYTES = 16 * 1024
MAX_REWIND_REPLAY_BYTES = 128 * 1024


def fp(value):
    return hashlib.sha256(value.encode()).hexdigest()[:12] if isinstance(value, str) and value else None


class CatchupRequest:
    """用已授权会话池和断点处理一次请求。"""

    readback_delays = (0.0, 2.0, 4.0)

    def _cleanup_replay_files(self):
        pass

    def _prepare_replay_files(self, transcript, overlay, limit):
        return None

    async def _send(self, messages, *, pool_scope, model=MODEL, spec=None, tools=None, tool_choice=None,
                    requires_history=False, generation_timeout=75):
        self.stats.update(request_id=uuid.uuid4().hex, requested_model=model, session_event='blocked',
                          session_reason='invalid_request', previous_cid=None, session_cid=None,
                          send_mode='none', skipped_messages=0, anchor_messages=0, sent_messages=0, sent_roles=[])
        if not isinstance(pool_scope, str) or not pool_scope or (spec is None and model not in MODELS):
            raise ValueError('A trusted pool scope and supported experiment model are required')
        if not messages or messages[-1].get('role') not in {'user', 'tool'}:
            raise ValueError('The input must end in a user message or tool result')
        transcript = Transcript(messages)
        self.model, self.spec = model, spec or MODELS[model]
        self.stats['session_reason'] = 'store_busy'
        # 只锁这一段对话：不同对话并行，同一对话排队。锁在读完断点后才知道
        # 归属哪个会话，所以先读一次定位，拿到锁后再由 _route 复核。
        for _ in range(3):
            key = self._lock_key(transcript, pool_scope)
            async with self.store.session_locked(key):
                try:
                    return await self._route(transcript, pool_scope, tools, tool_choice, requires_history,
                                             generation_timeout, key)
                except SessionMoved:
                    continue
                finally:
                    self._release()
        raise StoreBusy('会话状态在定位与加锁之间变化，请重试')

    def _lock_key(self, transcript, scope):
        head, _, _, _ = locate_tail(transcript, self.store.list_scope(scope))
        return head['session_key'] if head else f'scope:{scope}'

    def _release(self):
        self._cleanup_replay_files()
        if self.lease is not None:
            self.lease.release()
        self.chat = self.lease = None

    def _tier_requirements(self):
        raw_spec = getattr(self, 'spec', None)
        requires_paid = bool(getattr(raw_spec, 'feature', 0)) or getattr(raw_spec, 'mode', None) in (3, 8)
        if requires_paid or raw_spec is None:
            return requires_paid, False
        free_only = os.environ.get('HYDROGEN_FREE_ONLY', 'true').lower() == 'true'
        is_hydrogen = (
            getattr(raw_spec, 'hex_id', None) == HEX_HYDROGEN_4
            or str(getattr(raw_spec, 'name', '')).startswith('gemini-4-hydrogen')
        )
        return False, bool(free_only and is_hydrogen)

    async def _acquire(self, owner=None):
        pool = await self._pool()
        configured = {slot.entry.psid for slot in pool.slots}
        excluded = {psid for psid in configured if owner is not None and digest(psid) != owner}
        if owner is not None and excluded == configured:
            return 'original_account_missing'
        reason = 'original_account_unavailable' if owner is not None else 'account_unavailable'
        # 免费号没有 Task 能力；4 Hydrogen 在 HYDROGEN_FREE_ONLY 时仅发免费号
        requires_paid, requires_free = self._tier_requirements()
        while configured - excluded:
            try:
                acquire_kwargs = {'exclude': excluded, 'requires_paid': requires_paid}
                if requires_free:
                    acquire_kwargs['requires_free'] = True
                lease = await pool.acquire(**acquire_kwargs)
            except CookiePoolUnauthenticated:
                reason = 'upstream_unauthenticated'
                break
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
        blocked_keys = set()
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
            while True:
                head, offset, count, alternate = locate_tail(transcript, [
                    item for item in heads
                    if item['account_fingerprint'] in configured - tried
                    and item['session_key'] not in blocked_keys
                ])
                if alternate in {'ambiguous_anchor', 'history_conflict'}:
                    # 换号后同样分不清该续哪条：按新会话处理，别把 409 甩给客户端
                    self.stats.update(routing_decision=f'{alternate}_new_session',
                                      session_reason=f'{alternate}_new_session')
                    return None, 0, f'{alternate}_new_session'
                if head is None:
                    break
                if head['pending']:
                    # 备选断点带未确认挂账：跳过这个脏断点，继续找下一个干净断点
                    blocked_keys.add(head['session_key'])
                    continue
                self.stats.update(anchor_messages=count, previous_cid=fp(head['metadata'][0]))
                break
        if retryable_failure:
            self.stats['session_reason'] = retryable_failure
            raise RuntimeError('No usable lease for any matching continuation')
        return None, 0, trigger

    @staticmethod
    def _fields(head):
        return {name: head[name] for name in (
            'session_key', 'pool_scope', 'account_fingerprint', 'metadata', 'tail', 'configuration', 'receipt')}

    def _commit(self, head, pending, metadata, text):
        if len(metadata) != 3 or not all(isinstance(value, str) and value for value in metadata):
            raise RuntimeError('Incomplete upstream conversation metadata')
        text, calls, thoughts = self._reply_parts(text, pending, metadata)
        reply = {'role': 'assistant', 'content': text or None}
        if thoughts:
            reply['reasoning_content'] = thoughts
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

    def _reply_options(self, tools, choice):
        return {}

    def _reply_parts(self, text, pending, metadata):
        return (*parse_tool_calls(text), '')

    async def _recover(self, head):
        if not head['metadata']:
            return ABSENT
        saw_clean_none = False
        for delay in (self.readback_delays or (0.0,)):
            if delay > 0:
                await asyncio.sleep(delay)
            try:
                result = await asyncio.wait_for(
                    completed_turn(self.lease.client, head['metadata'], head['pending']['prompt_digest']), 8
                )
            except Exception:
                continue
            if result is None:
                saw_clean_none = True
                continue
            metadata, text = result
            reply = self._commit(head, head['pending'], metadata, text)
            self.stats.update(session_event='resumed', session_reason='reconciled',
                              metadata_after=[fp(value) for value in metadata])
            return reply
        return ABSENT if saw_clean_none else None  # 查不到不等于没发出去，保持原状让客户端重试

    def _rewind_reason(self, transcript, heads):
        # A client can drop an unfinished tool turn when retrying. The old upstream
        # chat is already past that point, so only use the match to allow a fresh chat.
        matches = []
        for item in heads:
            choices = (item['receipt'] or {}).get('response', {}).get('choices') or []
            if (item['metadata'] and choices and choices[0]['message'].get('tool_calls')
                    and is_client_rewind(transcript, item['tail'])):
                matches.append(item)
        if not matches:
            return 'anchor_miss'
        if len(matches) == 1:
            self.stats['previous_cid'] = fp(matches[0]['metadata'][0])
        return 'client_rewind'

    def _replay_limit(self, reason):
        return MAX_REWIND_REPLAY_BYTES if reason == 'client_rewind' else self.max_replay_bytes

    async def _route(self, transcript, scope, tools, choice, requires_history, generation_timeout, locked_key):
        messages = transcript.messages
        reply_options = self._reply_options(tools, choice)
        request_hash = digest([self.model, self.spec.hex_id, self.spec.mode, self.spec.feature, self.spec.think_wire,
                               messages, tools, choice, reply_options])
        input_hash = digest([stamp.to_json() for stamp in transcript.stamps])
        heads = self.store.list_scope(scope)
        head, offset, count, reason = locate_tail(transcript, heads)
        if (head['session_key'] if head else f'scope:{scope}') != locked_key:
            raise SessionMoved()
        exact = [item for item in heads if item['pending']
                 and item['pending']['request_hash'] == request_hash]
        receipts = [item for item in heads if len(transcript.stamps) >= 2 and item['receipt']
                    and item['receipt']['request_hash'] == request_hash]
        stale = [item for item in heads if item['pending'] and item['metadata'] is None
                 and item['pending'].get('input_hash') == input_hash]
        if not exact and stale:
            # 这轮从没拿到过 cid，上游没有可核对的会话，留着它只会让同一句话永久 409。
            # 客户端手里本来就有完整历史，作废重发最坏是多问一次。
            for item in stale:
                self.store.discard_pending(item)
            heads = self.store.list_scope(scope)
            head, offset, count, reason = locate_tail(transcript, heads)
            self.stats.update(session_event='resumed', session_reason='cold_start_discarded',
                              discarded_pending=len(stale))
        # 请求正文逐字相同就返回已确认的答复：重复请求必须幂等，
        # 断点尾部是否唯一、命中哪个会话，都与这次重放无关。
        if receipts:
            latest_receipt = max(receipts, key=lambda item: item.get('updated_at') or 0)
            for item in exact:
                if item['session_key'] != latest_receipt['session_key']:
                    self.store.discard_pending(item)
            cid = fp(latest_receipt['metadata'][0])
            self.stats.update(session_event='resumed', session_reason='receipt_match',
                              previous_cid=cid, session_cid=cid, send_mode='receipt')
            return latest_receipt['receipt']['response']
        if len(exact) > 1:
            newest_exact = max(exact, key=lambda item: item.get('updated_at') or 0)
            for item in exact:
                if item['session_key'] != newest_exact['session_key']:
                    self.store.discard_pending(item)
            exact = [newest_exact]
        pending_head = exact[0] if exact else head if head and head['pending'] else None
        if pending_head:
            metadata = pending_head['metadata']
            self.stats.update(session_event='unconfirmed', session_reason='prior_request_unconfirmed',
                              previous_cid=fp(metadata[0]) if metadata else None)
            if metadata is None:
                recovered = ABSENT
            else:
                owner_failure = await self._acquire(pending_head['account_fingerprint'])
                if owner_failure is None:
                    recovered = await self._recover(pending_head)
                elif owner_failure == 'original_account_missing':
                    recovered = ABSENT
                elif exact:
                    # 原号只是临时不可用：保留 pending 让客户端 503 重试，等原号恢复后捞回，不重复发。
                    self.stats.update(session_event='unconfirmed', session_reason=owner_failure)
                    raise RuntimeError('Original pending session is temporarily unavailable')
                else:
                    recovered = None
            if recovered is ABSENT:
                # 没有 cid 或原账号已不在或确认上游未落地：作废卡点重发。
                self.store.discard_pending(pending_head)
                self._release()
                heads = self.store.list_scope(scope)
                head, offset, count, reason = locate_tail(transcript, heads)
                self.stats.update(session_reason='pending_discarded')
            elif recovered is None:
                if exact:
                    # 同一请求重发且读回失败：保留 pending 等客户端 503 重试再捞，不盲目重发。
                    self.stats.update(session_event='unconfirmed', session_reason='upstream_unconfirmed')
                    raise RuntimeError('Upstream turn is still unconfirmed')
                # 客户端已经带着新消息继续往下走了。按现有断点继续，最坏情况是上游多留
                # 一句没被回答的用户消息。
                self.stats.update(unconfirmed_continued=True)
                # 上一轮那个 chat 会话作废，重新借号再开一段，避免同时挂着两个。
                self._release()
            elif exact:
                self.stats['send_mode'] = 'readback'
                return recovered
            else:
                self._release()
                heads = self.store.list_scope(scope)
                head, offset, count, reason = locate_tail(transcript, heads)
                if head is None or head['session_key'] not in {pending_head['session_key'], locked_key}:
                    # 捞回旧回复后与客户端新历史分叉：无法接回旧会话，降级新开，不抛 409。
                    head, offset, count = None, 0, 0
                    reason = 'reconciled_new_session'

        self.stats.update(routing_decision=reason, anchor_messages=count, session_reason=reason,
                          session_event='blocked', session_cid=None)
        if reason == 'ambiguous_anchor':
            # 客户端没义务配合网关补历史。分不清该续哪条时新开一段：
            # 最坏是丢上下文，绝不会串到别人的会话上。日志留痕便于排查。
            self.stats.update(routing_decision='ambiguous_anchor_new_session',
                              session_reason='ambiguous_anchor_new_session')
            head, offset, count = None, 0, 0
            reason = 'ambiguous_anchor_new_session'
        if head is None and requires_history and len(transcript.stamps) < 2:
            self.stats['session_reason'] = 'missing_history'
            raise RuntimeError('An external response ID alone cannot restore the dialogue')
        self.stats['previous_cid'] = fp(head['metadata'][0]) if head else None
        prior_feature = (head['configuration'] or {}).get('feature') if head else None
        if head is not None and prior_feature is not None and prior_feature != self.spec.feature:
            # 问答和 Task 的上下文存在不同链路，串过去只会按旧模式回答
            logger.info("gemini_catchup event=feature_changed reason=feature_changed previous=%s current=%s",
                        prior_feature, self.spec.feature)
            self.stats.update(routing_decision='feature_changed', session_reason='feature_changed',
                              anchor_messages=count)
            head, offset, count = None, 0, 0
            reason = 'feature_changed'
        if reason == 'anchor_miss':
            reason = self._rewind_reason(transcript, heads)
        elif reason == 'history_conflict' and head is not None and is_client_rewind(transcript, head['tail']):
            # 客户端丢弃了未完成的工具轮次又重问：上游那条会话里已经有这次调用，
            # 不能把新问题接在后面（会让模型以为工具已执行）。另开会话，把客户端
            # 现存的完整历史发过去。
            head, offset, count = None, 0, 0
            reason = 'client_rewind'
            self.stats.update(routing_decision=reason, session_reason=reason, anchor_messages=count)
        elif reason == 'history_conflict' and head is None:
            # 早期历史被改写且最近锚点不足以接回：降级新开会话，不抛 409。
            reason = 'history_conflict_new_session'
            self.stats.update(routing_decision=reason, session_reason=reason, anchor_messages=0)
        head, offset, reason = await self._select_lease(transcript, heads, head, offset, reason)
        previous = head['metadata'][0] if head else None
        prior_config = head['configuration'] if head else {}
        configuration, overlay = self._configuration(transcript, offset, prior_config, tools, choice)
        # 会话记住自己的模式：Task 请求和普通问答的上下文存在完全不同的链路上，
        # 串到同一段会话只会让上游按旧模式回答。
        configuration = {**configuration, 'feature': self.spec.feature}
        full = transcript.render(configuration=self._configuration(transcript, 0, {}, tools, choice)[1],
                                 validate=False)
        full_bytes = self.stats['full_prompt_bytes'] = len(full.encode())
        self.stats['session_reason'] = 'missing_tool_context'
        sent = self._render_sent(transcript, offset, overlay, tools, choice)
        self.replay_files = []
        replay = not offset and len(transcript.stamps) > 1
        if replay:
            self.stats['fallback_trigger'] = reason
            limit = self.stats['replay_limit_bytes'] = self._replay_limit(reason)
            if full_bytes > limit:
                prepared = self._prepare_replay_files(transcript, overlay, limit)
                if prepared is None:
                    self.stats['session_reason'] = 'replay_limit'
                    raise RuntimeError('Refusing to automatically replay a long transcript without a usable checkpoint')
                sent, self.replay_files = prepared
                self.stats['replay_via_file'] = True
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
                   'reply_options': reply_options,
                   'configuration': configuration,
                   'tail': [stamp.to_json() for stamp in [*head['tail'], *(
                       stamp for index, stamp in zip(transcript.message_indices, transcript.stamps)
                       if index >= offset)][-MAX_STORED_MESSAGES:]]}
        if getattr(self.spec, 'feature', 0) == FEATURE_TASK:
            # Task 走 PA 通道，但会话编排（续聊/补聊/切聊）仍由 catchup 管，
            # 这里只把发送层换成 PA 适配器，其余逻辑一行不动。
            self.chat = PaTaskSession(
                self.lease.client,
                model_hash=self.spec.hex_id,
                mode=self.spec.mode,
                think=self.spec.think_wire,
                metadata=head['metadata'],
            )
        else:
            self.chat = self.lease.client.start_chat(model=build_model_arg(self.spec), metadata=head['metadata'])
        self.store.save(**self._fields(head), pending=pending)
        start = self._wire_count()
        self.stats.update(session_event='unconfirmed', session_reason=reason,
                          send_mode='suffix' if offset else 'full', skipped_messages=offset,
                          sent_messages=len(messages) - offset,
                          sent_roles=[item['role'] for item in messages[offset:]])
        if self.stats.get('fallback_trigger') and self.stats['send_mode'] == 'full':
            logger.warning("gemini_catchup event=fallback_new_session reason=%s previous_cid=%s sent_messages=%d",
                           self.stats['fallback_trigger'], self.stats['previous_cid'], self.stats['sent_messages'])
        try:
            response = await asyncio.wait_for(self._generate_prompt(sent, full_bytes), generation_timeout)
            metadata = list(self.chat.metadata[:3])
            if previous and metadata[0] != previous:
                raise RuntimeError('Upstream changed the conversation during continuation')
            if head['metadata'] and metadata[1] == head['metadata'][1]:
                raise RuntimeError('Upstream did not advance the reply ID')
            return self._commit(head, pending, metadata, response['choices'][0]['message']['content'])
        except (Exception, asyncio.CancelledError) as error:
            if self._wire_count() == start:
                self.store.discard_pending(head)
                self.stats.update(session_event='blocked', session_reason='not_sent')
            else:
                self.stats['session_reason'] = 'upstream_unconfirmed'
                observed_cid = self.chat.cid
                if previous and observed_cid and observed_cid != previous:
                    self.stats.update(session_reason='upstream_changed_cid', observed_cid=fp(observed_cid))
                if not isinstance(error, asyncio.CancelledError):
                    recovered = await self._recover({**head, 'pending': pending})
                    if recovered is ABSENT:
                        self.store.discard_pending(head)
                    elif recovered is not None:
                        return recovered
            raise

    @staticmethod
    def _render_sent(transcript, offset, overlay, tools, choice):
        return transcript.render(offset, configuration=overlay)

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
