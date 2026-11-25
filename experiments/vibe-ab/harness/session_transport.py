"""Standalone transport for identical full-replay/suffix-only coding runs."""
import asyncio
import copy
import re
import time

from gemini_models import build_model_arg
from gemini_wire import active_spec
from session_probe import WireTap, fp, metadata_summary
import main


class DirectTransport:
    def __init__(self, model, mode):
        self.model = model
        self.mode = mode
        self.spec = main.resolve_model_spec(model)
        if self.spec is None or model not in {'gemini-4-hydrogen-task', 'gemini-4-hydrogen'}:
            raise ValueError('Expected the Hydrogen Task target or the normal Hydrogen control')
        self.tap = WireTap()
        self.patch = self.tap.installed()
        self.patch.__enter__()
        self.runner = asyncio.Runner()
        self.pool = self.lease = self.chat = None

    async def _open(self):
        self.pool = await main.get_gemini_pool()
        self.pool.install_shim = None  # the process-local wire tap applies the same patch on every send
        self.lease = await self.pool.acquire()
        if self.mode == 'delta':
            self.chat = self.lease.client.start_chat(model=build_model_arg(self.spec))

    def restore(self, checkpoint, private_log, pending_hash):
        """Resume this experiment's own checkpoint on a fresh SDK connection."""
        candidates = {value for value in re.findall(r'\bc_[A-Za-z0-9_-]{8,}\b', private_log)
                      if fp(value) == checkpoint[0]}
        if self.mode != 'delta' or len(candidates) != 1:
            raise RuntimeError('Unable to locate the exact Task checkpoint')
        return self.runner.run(asyncio.wait_for(
            self._restore(candidates.pop(), checkpoint, pending_hash), 50))

    async def _restore(self, cid, checkpoint, pending_hash):
        await self._open()
        client = self.lease.client
        history = await client.read_chat(cid, limit=6)
        if not history or history.cid != cid:
            raise RuntimeError('Upstream did not return the requested Task history')
        outputs = [turn.model_output for turn in history.turns if turn.model_output is not None]
        for output in outputs:
            ids = [*output.metadata[:2], output.rcid]
            if metadata_summary(ids) == checkpoint:
                self.chat = client.start_chat(model=build_model_arg(self.spec), metadata=ids)
                return {'checkpoint': checkpoint, 'checkpoint_is_latest_model_turn': output is outputs[0],
                        'failed_prompt_visible': any(turn.role == 'user' and fp(turn.text) == pending_hash
                                                     for turn in history.turns)}
        raise RuntimeError('Prior accepted cid/rid/rcid not found in upstream history')

    async def _send(self, messages):
        if self.lease is None:
            await self._open()
        client = self.lease.client
        full, files = main.prepare_conversation([main.Message(**m) for m in messages])
        assert not files
        sent = full
        resume_cid = self.chat.cid if self.chat is not None else None
        if self.mode == 'delta' and resume_cid:
            if messages[-1]['role'] == 'user':
                boundary = len(messages) - 1
            elif messages[-1]['role'] == 'tool':
                boundary = len(messages) - 1
                while boundary and messages[boundary - 1]['role'] == 'tool':
                    boundary -= 1
            else:
                raise RuntimeError('Continuation requires a new user message or tool results')
            sent, attachments = main.prepare_conversation([main.Message(**m) for m in messages[boundary:]])
            assert not attachments and full.endswith(sent)
        self.stats = {'full_prompt_bytes': len(full.encode()), 'sent_prompt_bytes': len(sent.encode()),
                      'account_status_before': client.account_status.name,
                      'metadata_before': metadata_summary(self.chat.metadata) if self.chat else [None] * 3}
        with active_spec(self.spec):
            if self.chat is not None:
                response = await self.chat.send_message(sent, temporary=False, current_retry=0)
            else:
                response = await client.generate_content(sent, model=build_model_arg(self.spec),
                                                         temporary=False, current_retry=0)
        if len(self.tap.frames) != 1:
            raise RuntimeError('Unexpected number of upstream requests')
        frame = self.tap.frames[0]
        if (frame['upstream_http'] != 200 or frame['feature'] != (self.spec.feature or None)
                or frame['model_hex'] != self.spec.hex_id or frame['temporary']
                or frame['prompt_hash'] != fp(sent) or frame['metadata'] != self.stats['metadata_before']):
            raise RuntimeError('Unexpected upstream request identity')
        metadata = response.metadata
        self.stats.update(account_status_after=client.account_status.name, metadata_after=metadata_summary(metadata))
        if self.chat is not None and not all(metadata_summary(self.chat.metadata)):
            raise RuntimeError('Incomplete upstream conversation metadata')
        if resume_cid and resume_cid != self.chat.cid:
            raise RuntimeError('Upstream conversation changed during continuation')
        text = response.text or ''
        return {'model': self.model, 'choices': [{'message': {'role': 'assistant', 'content': text},
                                                   'finish_reason': 'stop'}]}

    def send(self, messages, timeout):
        self.stats = {}
        self.tap.frames.clear()
        start = time.monotonic()
        try:
            data = self.runner.run(asyncio.wait_for(self._send(copy.deepcopy(messages)), timeout))
            status = 200  # adapted success; actual upstream HTTP status is per wire frame
        except Exception as exc:
            status = 0
            detail = ' '.join(str(exc).split())[:300]
            data = f'{type(exc).__name__}: {detail}' if detail else type(exc).__name__
        self.stats.update(wire=list(self.tap.frames), duration_s=round(time.monotonic() - start, 2))
        return status, data, self.stats

    async def _close(self):
        if self.lease:
            self.lease.release()
        if self.pool:
            await self.pool.close()

    def close(self):
        if self.runner is None:
            return
        try:
            self.runner.run(asyncio.wait_for(self._close(), 10))
        finally:
            self.runner.close()
            self.runner = None
            self.patch.__exit__(None, None, None)
