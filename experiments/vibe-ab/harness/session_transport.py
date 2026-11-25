"""Standalone transport for identical full-replay/suffix-only coding runs."""
import asyncio
import copy
import time

from gemini_models import build_model_arg
from gemini_wire import active_spec
from session_probe import WireTap, metadata_summary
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

    async def _send(self, messages):
        if self.lease is None:
            await self._open()
        client = self.lease.client
        full, files = main.prepare_conversation([main.Message(**m) for m in messages])
        assert not files
        sent = full
        resume_cid = self.chat.cid if self.chat is not None else None
        if self.mode == 'delta' and resume_cid:
            boundary = len(messages)
            while boundary and messages[boundary - 1]['role'] == 'tool':
                boundary -= 1
            if boundary == len(messages):
                raise RuntimeError('A delta after the first turn must contain real tool results')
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
        metadata = response.metadata
        self.stats.update(account_status_after=client.account_status.name, metadata_after=metadata_summary(metadata))
        if self.chat is not None and not self.chat.cid:
            raise RuntimeError('No upstream conversation id; cannot continue via delta')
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
