"""异步续接路由，由服务入口和隔离实验共用。"""
import asyncio
import hashlib
import json
import logging
import os
import time
import uuid

from cookie_pool import (
    CookiePoolUnauthenticated,
    CookiePoolUnavailable,
    QuotaExhaustedError,
    quota_bucket_for_spec,
)
from gemini_models import BUILTIN_MODELS, FEATURE_TASK, build_model_arg, model_requires_free, model_requires_paid
from gemini_tools import parse_tool_calls
from pa_task_session import PaTaskSession
from task_readback import ABSENT, STALE_ABSENT, completed_turn
from task_session_store import StoreBusy
from task_transcript import (MAX_STORED_MESSAGES, Stamp, Transcript, digest, is_client_rewind, locate_tail,
                             normalize_messages_for_hash)

logger = logging.getLogger(__name__)


class SessionMoved(RuntimeError):
    """读完断点、拿到会话锁之后，发现这段对话已经落到别的会话上。"""


class UpstreamSoftError(ConnectionError):
    """上游返回 HTTP 200 通用兜底拒答，不能写入断点以免毒化会话。"""


class EmptyResponseError(RuntimeError):
    """上游最终返回物理空文本且无工具调用，无法推进会话断点。"""


MODEL = 'gemini-4-hydrogen-task'
MODELS = {name: BUILTIN_MODELS[name] for name in (
	MODEL, 'gemini-4-hydrogen', 'gemini-4-neon', 'gemini-4-neon-task', 'gemini-4-carbon', 'gemini-4-carbon-task',
)}
MAX_REPLAY_BYTES = 16 * 1024
MAX_REWIND_REPLAY_BYTES = 128 * 1024
PENDING_STALE_SECONDS = float(os.getenv('GEMINI_PENDING_STALE_SECONDS', '180'))
UNKNOWN_CID_RETRY_SECONDS = float(os.getenv('GEMINI_UNKNOWN_CID_RETRY_SECONDS', '180'))
UNKNOWN_CID_RETRY_BUDGET = 1
_DEFAULT_READBACK_DELAYS = (0.0, 2.0, 4.0)


_TOKEN_ENCODER = None


def _get_token_encoder():
    global _TOKEN_ENCODER
    if _TOKEN_ENCODER is not None:
        return _TOKEN_ENCODER or None
    try:
        import tiktoken

        _TOKEN_ENCODER = tiktoken.get_encoding('o200k_base')
    except Exception:
        _TOKEN_ENCODER = False
    return _TOKEN_ENCODER or None


def estimate_context_tokens(text):
    """优先用 OpenAI tiktoken(o200k_base) 计算 token 数，不可用时回退按字符数粗估。"""
    if not text:
        return 0
    encoder = _get_token_encoder()
    if encoder is not None:
        try:
            return len(encoder.encode(text, disallowed_special=()))
        except Exception:
            pass
    return (len(text) + 2) // 3


def max_context_tokens_limit():
    raw = os.getenv('TASK_CATCHUP_MAX_CONTEXT_TOKENS', '0')
    try:
        return max(0, int(str(raw).strip() or '0'))
    except (TypeError, ValueError):
        return 0


def fp(value):
    return hashlib.sha256(value.encode()).hexdigest()[:12] if isinstance(value, str) and value else None


class CatchupRequest:
    """用已授权会话池和断点处理一次请求。"""

    readback_delays = _DEFAULT_READBACK_DELAYS
    # 客户端因 503 重试捞回时，在单次请求超时预算内多等几轮，避免 6s 就放弃而连打十几次 503。
    retry_readback_delays = (0.0, 2.0, 3.0, 5.0, 5.0, 5.0)

    def _cleanup_replay_files(self):
        pass

    def _mark_pending_sent(self):
        checkpoint, pending = self._pending_send
        pending['sent'] = True
        self.store.save(**self._fields(checkpoint), pending=pending)

    def _pending_may_be_sent(self, pending):
        # 老版 Task pending 没有 sent 字段，提交状态未知时也必须 fail-closed。
        if getattr(self.spec, 'feature', 0) == FEATURE_TASK:
            options = pending.get('reply_options') or {}
            pending_spec = BUILTIN_MODELS.get(pending.get('model'))
            if options.get('task') is False or (
                    pending_spec is not None and pending_spec.feature != FEATURE_TASK):
                return False
            return pending.get('sent') is not False
        return bool(pending.get('sent'))

    def _pending_matches_feature(self, pending):
        options = pending.get('reply_options') or {}
        if 'task' in options:
            return bool(options['task']) == (getattr(self.spec, 'feature', 0) == FEATURE_TASK)
        pending_spec = BUILTIN_MODELS.get(pending.get('model'))
        if pending_spec is not None:
            return (pending_spec.feature == FEATURE_TASK) == (getattr(self.spec, 'feature', 0) == FEATURE_TASK)
        return False

    def _prepare_replay_files(self, transcript, overlay, limit):
        return None

    def _prepare_attachments(self, transcript, offset):
        return []

    def _inline_replay_limit(self, reason):
        return self._replay_limit(reason)

    def _quota_bucket(self):
        return quota_bucket_for_spec(getattr(self, 'spec', None))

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
        return model_requires_paid(raw_spec), model_requires_free(raw_spec)

    async def _acquire(self, owner=None, extra_exclude=None):
        pool = await self._pool()
        configured = {slot.entry.psid for slot in pool.slots}
        excluded = {psid for psid in configured if owner is not None and digest(psid) != owner}
        if extra_exclude:
            excluded |= set(extra_exclude)
        if owner is not None and excluded == configured:
            return 'original_account_missing'
        reason = 'original_account_unavailable' if owner is not None else 'account_unavailable'
        quota_bucket = self._quota_bucket()
        if owner is not None:
            now = time.time()
            for slot in pool.slots:
                if digest(slot.entry.psid) == owner and slot.entry.psid not in excluded:
                    quota_fn = getattr(slot, 'quota_cooldown_for', None)
                    if callable(quota_fn) and quota_fn(quota_bucket, now) > now:
                        reason = 'original_account_quota_exhausted'
                    break
        # Neon/Carbon 仍需付费档；4 Hydrogen Task 免费号与付费号均可，普通问答在 HYDROGEN_FREE_ONLY 时仅发免费号
        requires_paid, requires_free = self._tier_requirements()
        while configured - excluded:
            try:
                acquire_kwargs = {'exclude': excluded, 'requires_paid': requires_paid}
                if requires_free:
                    acquire_kwargs['requires_free'] = True
                if getattr(pool, 'supports_quota_bucket', False):
                    acquire_kwargs['quota_bucket'] = quota_bucket
                lease = await pool.acquire(**acquire_kwargs)
            except CookiePoolUnauthenticated:
                reason = 'upstream_unauthenticated'
                break
            except CookiePoolUnavailable as err:
                self._last_acquire_error = str(err)
                if owner is None and ('额度已满' in self._last_acquire_error or extra_exclude):
                    reason = 'quota_exhausted'
                break
            status = lease.client.account_status.name
            self.stats['account_status_before'] = status
            if status != 'UNAUTHENTICATED':
                self.lease = lease
                return None
            excluded.add(lease.psid)
            lease.release()
            reason = 'upstream_unauthenticated'
        if owner is None and extra_exclude and reason == 'account_unavailable':
            reason = 'quota_exhausted'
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
            if failure not in {'original_account_missing', 'original_account_quota_exhausted'}:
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
            raise EmptyResponseError('Empty response cannot advance checkpoint')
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

    async def _recover(self, head, *, delays=None, allow_exact_attachment_retry=False):
        pending = head.get('pending') or {}
        if not head['metadata']:
            return None if self._pending_may_be_sent(pending) else ABSENT
        if pending.get('attachment_fingerprints') and not allow_exact_attachment_retry:
            # PA 的读回候选目前只暴露提示词文本，不能证明收到的是同一组附件；
            # 保留挂账让客户端重试，绝不把同文本、不同图片的答复认领过来。
            return None
        saw_clean_none = False
        saw_absent = False
        poll_delays = delays if delays is not None else self.readback_delays
        for delay in (poll_delays or (0.0,)):
            if delay > 0:
                await asyncio.sleep(delay)
            try:
                result = await asyncio.wait_for(
                    completed_turn(self.lease.client, head['metadata'], head['pending']['prompt_digest']), 8
                )
            except Exception:
                continue
            if result is ABSENT:
                saw_absent = True
                continue
            if result is None:
                saw_clean_none = True
                saw_absent = False
                continue
            metadata, text = result
            try:
                reply = self._commit(head, head['pending'], metadata, text)
            except EmptyResponseError:
                self.stats.update(session_event='blocked', session_reason='empty_upstream_response')
                raise
            self.stats.update(session_event='resumed', session_reason='reconciled',
                              metadata_after=[fp(value) for value in metadata])
            return reply
        if saw_absent and not saw_clean_none:
            # 整轮短轮询都确认上游最新一轮仍是旧 rid：本轮提问没送进去，可直接原会话重发
            return ABSENT
        created_at = (head.get('pending') or {}).get('created_at') or head.get('updated_at')
        # Task 的 POST 一旦可能送达，等待多久都不能证明上游没执行；TTL
        # 只能用于仍可安全确认“未落地”的普通问答，不能拿来换号重跑 Task。
        if (getattr(self.spec, 'feature', 0) != FEATURE_TASK and saw_clean_none
                and created_at is not None
                and (time.time() - float(created_at)) >= PENDING_STALE_SECONDS):
            return STALE_ABSENT
        return None  # 上游可能仍在生成或尚未入库，保留挂账让客户端重试继续捞回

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
        return MAX_REWIND_REPLAY_BYTES if reason in ('client_rewind', 'context_token_limit') else self.max_replay_bytes

    async def _route(self, transcript, scope, tools, choice, requires_history, generation_timeout, locked_key):
        messages = transcript.messages
        reply_options = self._reply_options(tools, choice)
        request_hash = digest([self.model, self.spec.hex_id, self.spec.mode, self.spec.feature, self.spec.think_wire,
                               normalize_messages_for_hash(messages), tools, choice, reply_options])
        # 临时挂账仍按旧版输入指纹识别。链接别名仅用于确认续接位置。
        input_hash = digest([stamp.to_json(include_link_label=False) for stamp in transcript.stamps])
        heads = self.store.list_scope(scope)
        head, offset, count, reason = locate_tail(transcript, heads)
        if (head['session_key'] if head else f'scope:{scope}') != locked_key:
            raise SessionMoved()
        exact = [item for item in heads if item['pending']
                 and item['pending']['request_hash'] == request_hash]
        receipts = [item for item in heads if len(transcript.stamps) >= 2 and item['receipt']
                    and item['receipt']['request_hash'] == request_hash]
        stale = [item for item in heads if item['pending'] and item['metadata'] is None
                 and self._pending_matches_feature(item['pending'])
                 and not self._pending_may_be_sent(item['pending'])
                 and not item['pending'].get('new_session_retry_count')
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
        # metadata 缺失的 Task 无法证明属于当前对话；不能把同一 scope 内任意
        # 一条未知送达挂账当成当前请求，否则一个断网请求会阻塞所有新对话。
        # exact 仍是同请求的幂等/读回入口；有 metadata 的 locate_tail 命中则
        # 是已确认会话的顺序保护，可以继续按原逻辑读回。
        pending_head = exact[0] if exact else (
            head if head and head['pending'] and head['metadata'] else None
        )
        stale_excluded = set()
        force_new_session = False
        unknown_cid_retry_count = 0
        if pending_head:
            metadata = pending_head['metadata']
            self.stats.update(session_event='unconfirmed', session_reason='prior_request_unconfirmed',
                              previous_cid=fp(metadata[0]) if metadata else None)
            if metadata is None:
                recovered = None if self._pending_may_be_sent(pending_head['pending']) else ABSENT
            else:
                owner_failure = await self._acquire(pending_head['account_fingerprint'])
                if owner_failure is None:
                    # 若测试显式覆盖了 readback_delays，保持测试预期；生产默认用更耐心的 retry_readback_delays。
                    retry_delays = (
                        self.retry_readback_delays
                        if self.readback_delays == _DEFAULT_READBACK_DELAYS
                        else self.readback_delays
                    )
                    try:
                        recovered = await self._recover(
                            pending_head,
                            delays=retry_delays,
                            allow_exact_attachment_retry=bool(
                                exact and exact[0]['pending']['request_hash'] == request_hash
                            ),
                        )
                    except EmptyResponseError:
                        # 上游这轮已完结但物理为空：清掉挂账并直接返回 502，避免死循环卡在 prior_request_unconfirmed。
                        self.store.discard_pending(pending_head)
                        self.stats['pending_discarded'] = True
                        raise
                elif owner_failure in ('original_account_missing', 'upstream_unauthenticated'):
                    recovered = None if self._pending_may_be_sent(pending_head['pending']) else ABSENT
                elif exact:
                    # 原号只是临时不可用：保留 pending 让客户端 503 重试，等原号恢复后捞回，不重复发。
                    self.stats.update(session_event='unconfirmed', session_reason=owner_failure)
                    raise RuntimeError('Original pending session is temporarily unavailable')
                else:
                    recovered = None
            if recovered is STALE_ABSENT:
                # 超过 3 分钟仍卡在思考/未完结：弃用旧会话并避开刚卡死那个号，换号重建会话（不删旧会话便于排查）。
                self.store.discard_pending(pending_head)
                self._release()
                pool = await self._pool()
                stuck_owner = pending_head.get('account_fingerprint')
                stale_excluded = {
                    slot.entry.psid for slot in (getattr(pool, 'slots', None) or ())
                    if stuck_owner and digest(slot.entry.psid) == stuck_owner
                }
                heads = self.store.list_scope(scope)
                alt_heads = [
                    item for item in heads
                    if item['session_key'] != pending_head['session_key']
                    and item.get('account_fingerprint') != stuck_owner
                    and not item.get('pending')
                ]
                head, offset, count, reason = locate_tail(transcript, alt_heads)
                if head is None or reason in {'ambiguous_anchor', 'history_conflict'}:
                    head, offset, count = None, 0, 0
                    reason = 'stale_pending_new_session'
                self.stats.update(
                    session_reason='stale_pending_new_session',
                    fallback_trigger='stale_pending_timeout',
                )
            elif (metadata is None and self.spec.feature == FEATURE_TASK
                    and self._pending_may_be_sent(pending_head['pending'])):
                retry_count = int(pending_head['pending'].get('new_session_retry_count', 0) or 0)
                if retry_count >= UNKNOWN_CID_RETRY_BUDGET:
                    self.stats.update(session_event='blocked', session_reason='unknown_cid_retry_exhausted')
                    raise RuntimeError('Sent Task without conversation ID already used its one fresh-session retry')
                age = max(0.0, time.time() - float(
                    pending_head['pending'].get('created_at') or pending_head.get('updated_at') or time.time()))
                if age < UNKNOWN_CID_RETRY_SECONDS:
                    retry_after = max(1, int(UNKNOWN_CID_RETRY_SECONDS - age + 0.999))
                    self.stats.update(session_event='unconfirmed', session_reason='upstream_unconfirmed_no_cid',
                                      retry_after_seconds=retry_after)
                    raise RuntimeError('Sent Task has no conversation ID yet; wait before one fresh-session retry')

                # Reserve the sole retry before doing any I/O. Reuse the local checkpoint
                # key and atomically replace its pending record, so a crash cannot erase
                # the retry budget and permit unlimited duplicate submissions.
                retry_pending = dict(pending_head['pending'])
                retry_pending['new_session_retry_count'] = retry_count + 1
                retry_pending['new_session_retry_at'] = time.time()
                retry_pending['sent'] = False
                fresh_head = {
                    **pending_head,
                    'metadata': None,
                    'tail': [],
                    'configuration': {},
                    'receipt': None,
                    '_unknown_cid_retry_count': retry_count + 1,
                }
                self.store.save(**self._fields(fresh_head), pending=retry_pending)
                unknown_cid_retry_count = retry_count + 1
                self._release()
                reason = 'unknown_cid_new_session_retry'
                head, offset, count = fresh_head, 0, 0
                force_new_session = True
                self.stats.update(
                    session_event='restarting', session_reason=reason,
                    previous_cid=None, anchor_messages=0,
                    unknown_cid_age_seconds=int(age),
                    unknown_cid_retry_count=retry_count + 1,
                )
                logger.warning(
                    'gemini_catchup event=unknown_cid_new_session_retry age_seconds=%d retry=%d',
                    int(age), retry_count + 1,
                )
            elif (metadata is None and self.spec.feature == FEATURE_TASK
                    and not self._pending_may_be_sent(pending_head['pending'])
                    and int(pending_head['pending'].get('new_session_retry_count', 0) or 0) > 0):
                # Retry reservation survived, but the new request was not submitted yet.
                # Resume that same one-time attempt instead of consuming another retry.
                unknown_cid_retry_count = int(pending_head['pending']['new_session_retry_count'])
                fresh_head = {**pending_head, '_unknown_cid_retry_count': unknown_cid_retry_count}
                head, offset, count = fresh_head, 0, 0
                reason = 'unknown_cid_new_session_retry'
                force_new_session = True
                self.stats.update(session_event='restarting', session_reason=reason,
                                  previous_cid=None, anchor_messages=0,
                                  unknown_cid_retry_count=unknown_cid_retry_count)
            elif recovered is ABSENT:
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
                if self._pending_may_be_sent(pending_head['pending']) and self.spec.feature == FEATURE_TASK:
                    # 已发送但无可核验 metadata 的 Task 不能确认结果，也不能接续或重发。
                    self.stats.update(session_event='unconfirmed', session_reason='upstream_unconfirmed')
                    raise RuntimeError('A sent Task turn without metadata is still unconfirmed')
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
        self.stats['previous_cid'] = (
            fp(head['metadata'][0]) if head and head['metadata'] else None
        )
        prior_feature = (head['configuration'] or {}).get('feature') if head else None
        if head is not None and prior_feature is not None and prior_feature != self.spec.feature:
            # 问答和 Task 的上下文存在不同链路，串过去只会按旧模式回答
            logger.info("gemini_catchup event=feature_changed reason=feature_changed previous=%s current=%s",
                        prior_feature, self.spec.feature)
            self.stats.update(routing_decision='feature_changed', session_reason='feature_changed',
                              anchor_messages=count)
            head, offset, count = None, 0, 0
            reason = 'feature_changed'
        if force_new_session:
            pass
        elif reason == 'anchor_miss':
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
        full = transcript.render(configuration=self._configuration(transcript, 0, {}, tools, choice)[1],
                                 validate=False)
        full_bytes = self.stats['full_prompt_bytes'] = len(full.encode())
        estimated_tokens = self.stats['estimated_context_tokens'] = estimate_context_tokens(full)
        max_context_tokens = max_context_tokens_limit()
        if (head is not None and not force_new_session
                and max_context_tokens > 0 and estimated_tokens > max_context_tokens):
            logger.info(
                "gemini_catchup event=context_token_limit previous_cid=%s estimated_tokens=%d limit=%d",
                fp(head['metadata'][0]) if head.get('metadata') else None,
                estimated_tokens,
                max_context_tokens,
            )
            head, offset, count = None, 0, 0
            reason = 'context_token_limit'
            self.stats.update(routing_decision=reason, session_reason=reason, anchor_messages=0)
        if force_new_session:
            failure = await self._acquire()
            if failure:
                self.stats['session_reason'] = failure
                raise CookiePoolUnavailable(self._last_acquire_error or '没有可用的 Gemini 账号')
        else:
            head, offset, reason = await self._select_lease(transcript, heads, head, offset, reason)
        quota_excluded = set()
        pool = await self._pool()
        max_switches = max(1, len(getattr(pool, 'slots', None) or ()))
        for attempt in range(max_switches):
            previous = head['metadata'][0] if head and head.get('metadata') else None
            prior_config = head['configuration'] if head else {}
            configuration, overlay = self._configuration(transcript, offset, prior_config, tools, choice)
            # 会话记住自己的模式：Task 请求和普通问答的上下文存在完全不同的链路上，
            # 串到同一段会话只会让上游按旧模式回答。
            configuration = {**configuration, 'feature': self.spec.feature}
            self.stats['session_reason'] = 'missing_tool_context'
            sent = self._render_sent(transcript, offset, overlay, tools, choice)
            self.replay_files = []
            replay = not offset and len(transcript.stamps) > 1
            if replay:
                self.stats['fallback_trigger'] = reason
                limit = self.stats['replay_limit_bytes'] = self._replay_limit(reason)
                inline_limit = self._inline_replay_limit(reason)
                if full_bytes > inline_limit:
                    prepared = self._prepare_replay_files(transcript, overlay, limit)
                    if prepared is not None:
                        sent, self.replay_files = prepared
                        self.stats['replay_via_file'] = True
                    elif full_bytes > limit:
                        self.stats['session_reason'] = 'replay_limit'
                        raise RuntimeError('Refusing to automatically replay a long transcript without a usable checkpoint')
            attachment_files = self._prepare_attachments(transcript, offset)
            self.replay_files.extend(attachment_files)
            self.stats['session_reason'] = 'account_unavailable'
            if self.lease is None:
                self._last_acquire_error = ''
                failure = await self._acquire(extra_exclude=quota_excluded | stale_excluded)
                if failure and stale_excluded:
                    # 池里只剩刚卡死那个号可用时，退回允许复用该号重建新会话，避免直接 503 死路。
                    failure = await self._acquire(extra_exclude=quota_excluded)
                if failure:
                    self.stats['session_reason'] = failure
                    if quota_excluded and failure == 'quota_exhausted':
                        raise CookiePoolUnavailable(
                            f"可用账号额度已满，且池中暂无其他可切换账号（{self._last_acquire_error or '无其他可用账号'}）"
                        )
                    raise CookiePoolUnavailable(self._last_acquire_error or '没有可用的 Gemini 账号')
            if unknown_cid_retry_count:
                head['account_fingerprint'] = digest(self.lease.psid)
            if head is None:
                head = {'session_key': uuid.uuid4().hex, 'pool_scope': scope,
                        'account_fingerprint': digest(self.lease.psid), 'metadata': None,
                        'tail': [], 'configuration': {}, 'receipt': None}
            pending = {'request_hash': request_hash, 'input_hash': input_hash,
                       'prompt_digest': digest(sent), 'model': self.model,
                       'created_at': time.time(),
                       'sent': False,
                       'reply_options': reply_options,
                       'configuration': configuration,
                       'attachment_fingerprints': [
                           stamp.attachment for index, stamp in zip(transcript.message_indices, transcript.stamps)
                           if index >= offset and stamp.attachment
                       ],
                       'tail': [stamp.to_json() for stamp in [*head['tail'], *(
                           stamp for index, stamp in zip(transcript.message_indices, transcript.stamps)
                           if index >= offset)][-MAX_STORED_MESSAGES:]]}
            if unknown_cid_retry_count:
                pending['new_session_retry_count'] = unknown_cid_retry_count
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
            self._pending_send = (head, pending)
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
            except QuotaExhaustedError:
                self.store.discard_pending(head)
                self._cleanup_replay_files()
                if self.lease is not None:
                    quota_excluded.add(self.lease.psid)
                    self.lease.release()
                    self.lease = None
                self.chat = None
                if attempt + 1 >= max_switches:
                    self.stats.update(session_event='blocked', session_reason='quota_exhausted', pending_discarded=True)
                    raise
                logger.warning(
                    "gemini_catchup event=quota_exhausted_switch request_id=%s previous_cid=%s attempt=%d",
                    self.stats.get('request_id'), self.stats.get('previous_cid'), attempt + 1,
                )
                head, offset, reason = None, 0, 'quota_exhausted_switch'
                self.stats['anchor_messages'] = 0
                continue
            except (Exception, asyncio.CancelledError) as error:
                if isinstance(error, EmptyResponseError):
                    self.store.discard_pending(head)
                    self.stats.update(session_event='blocked', session_reason='empty_upstream_response', pending_discarded=True)
                    raise
                if isinstance(error, UpstreamSoftError):
                    self.store.discard_pending(head)
                    self.stats.update(session_event='blocked', session_reason='upstream_soft_error', pending_discarded=True)
                elif self._wire_count() == start:
                    if pending.get('new_session_retry_count'):
                        # A reserved fresh-session retry that failed before submit remains
                        # resumable; it has not consumed the upstream-side retry yet.
                        pending['sent'] = False
                        self.store.save(**self._fields(head), pending=pending)
                        self.stats.update(session_event='blocked', session_reason='not_sent',
                                          pending_discarded=False)
                    else:
                        self.store.discard_pending(head)
                        self.stats.update(session_event='blocked', session_reason='not_sent', pending_discarded=True)
                else:
                    self.stats['session_reason'] = 'upstream_unconfirmed'
                    observed_cid = self.chat.cid
                    if previous and observed_cid and observed_cid != previous:
                        self.stats.update(session_reason='upstream_changed_cid', observed_cid=fp(observed_cid))
                    elif not observed_cid and pending.get('sent') is True and self.spec.feature == FEATURE_TASK:
                        age = max(0.0, time.time() - float(pending.get('created_at') or time.time()))
                        retry_count = int(pending.get('new_session_retry_count', 0) or 0)
                        if retry_count >= UNKNOWN_CID_RETRY_BUDGET:
                            self.stats.update(session_reason='unknown_cid_retry_exhausted',
                                              unknown_cid_retry_count=retry_count)
                        else:
                            self.stats.update(session_reason='upstream_unconfirmed_no_cid',
                                              retry_after_seconds=max(1, int(UNKNOWN_CID_RETRY_SECONDS - age + 0.999)))
                    if not isinstance(error, asyncio.CancelledError):
                        try:
                            recovered = await self._recover({**head, 'pending': pending})
                        except EmptyResponseError:
                            self.store.discard_pending(head)
                            self.stats['pending_discarded'] = True
                            raise
                        if recovered in (ABSENT, STALE_ABSENT):
                            self.store.discard_pending(head)
                            self.stats['pending_discarded'] = True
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
