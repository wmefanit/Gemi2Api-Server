"""Only the configured Gemini web account; no relay mutation or new Task consent."""
import asyncio
import contextlib
import hashlib
import json
import logging
import os
import pathlib
import re
import secrets
import time

import main
import gemini_wire
from cookie_pool import CookiePoolUnavailable
from gemini_models import MODEL_HEADER_KEY, build_model_arg
from curl_cffi.requests import AsyncSession
from loguru import logger

MODEL = os.getenv('VIBE_PROBE_MODEL', 'gemini-4-hydrogen-task')
OUT = pathlib.Path(__file__).with_name(f'wire_control_{MODEL}.jsonl')


def fp(value):
    return hashlib.sha256(value.encode()).hexdigest()[:12] if isinstance(value, str) and value else None


def metadata_summary(metadata):
    return [fp(value) for value in (list(metadata or []) + [None] * 3)[:3]]


def log(row):
    line = json.dumps(row, ensure_ascii=False)
    with OUT.open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')
    print(line, flush=True)


class WireTap:
    def __init__(self, response_observer=None):
        self.frames = []
        self.response_observer = response_observer
        self.request_observer = None

    @contextlib.contextmanager
    def installed(self, *, rewrite=True):
        # The SDK may replace its HTTP session during retries. Observe the class in
        # this standalone process so a replacement is also instrumented.
        post = AsyncSession.stream

        @contextlib.asynccontextmanager
        async def observed(session, method, url, *args, **kwargs):
            frame = None
            if 'StreamGenerate' in str(url):
                if rewrite:
                    gemini_wire._rewrite_request(kwargs)
                payload = kwargs.get('data', {})
                inner = json.loads(json.loads(payload['f.req'])[1])
                selection = json.loads(kwargs['headers'][MODEL_HEADER_KEY])
                text = inner[0][0]
                frame = {'prompt_bytes': len(text.encode()), 'prompt_hash': fp(text),
                         'metadata': metadata_summary(inner[2]), 'feature': inner[49],
                         'model_hex': selection[4], 'model_mode': inner[79], 'temporary': bool(inner[45])}
                if self.request_observer is not None:
                    self.request_observer(frame)
                self.frames.append(frame)
            async with post(session, method, url, *args, **kwargs) as response:
                if frame is not None:
                    frame['upstream_http'] = response.status_code
                    if self.response_observer is not None:
                        response = self.response_observer(response, frame)
                yield response

        AsyncSession.stream = observed
        try:
            yield
        finally:
            AsyncSession.stream = post


async def main_probe():
    if MODEL not in {'gemini-4-hydrogen', 'gemini-4-hydrogen-task'}:
        raise ValueError('Only the Hydrogen Task target and normal Hydrogen control are allowed')
    logger.remove()
    logging.disable(logging.CRITICAL)
    spec = main.resolve_model_spec(MODEL)
    assert spec is not None
    tap = WireTap()
    pool = await main.get_gemini_pool()
    pool.install_shim = None  # WireTap applies the real shim to every generation.
    with tap.installed():
        await probe_with_pool(pool, spec, tap)


async def probe_with_pool(pool, spec, tap):
    lease = None
    nonce = 'REF-' + secrets.token_hex(8).upper()
    original = f'This is a simple conversation memory check. The one-time reference code is {nonce}. Remember it for the next message, and for this message reply ACK only. This is a text question; no tools are needed.'
    followup = 'What was the one-time reference code from the previous message in this conversation? Reply with the exact code only; if there was none, reply UNKNOWN.'
    try:
        try:
            lease = await asyncio.wait_for(pool.acquire(), 45)
        except (CookiePoolUnavailable, TimeoutError) as exc:
            http = re.search(r'HTTP Error (\d{3})', str(exc))
            log({'stage': 'client_init_failed', 'model': MODEL, 'error_type': type(exc).__name__,
                 'upstream_http': int(http[1]) if http else None})
            return
        client = lease.client
        log({'stage': 'client_ready', 'account_status': client.account_status.name, 'model': MODEL, 'feature': spec.feature})
        reuse = client.start_chat(model=build_model_arg(spec))
        clean = client.start_chat(model=build_model_arg(spec))

        async def turn(label, chat, text, expected):
            tap.frames.clear()
            start = time.monotonic()
            before = metadata_summary(chat.metadata)
            try:
                with gemini_wire.active_spec(spec):
                    response = await asyncio.wait_for(chat.send_message(text, temporary=False, current_retry=0), 35)
                actual = (response.text or '').strip()
                row = {'stage': label, 'result_equals_expected': actual == expected, 'contains_nonce': nonce in actual,
                       'reply': actual[:180].replace(nonce, '<nonce>'), 'account_status': client.account_status.name}
            except Exception as exc:
                row = {'stage': label, 'error_type': type(exc).__name__,
                       'account_status': client.account_status.name}
            row.update(seconds=round(time.monotonic()-start, 2), outbound_has_nonce=nonce in text,
                       metadata_before=before, metadata_after=metadata_summary(chat.metadata), wire=list(tap.frames))
            log(row)
            return row

        first = await turn('seed', reuse, original, 'ACK')
        if not first['metadata_after'][0] or 'error_type' in first:
            log({'stage': 'continuation_not_attempted', 'reason': 'seed did not yield a usable conversation id'})
            return
        continued = await turn('continuation', reuse, followup, nonce)
        fresh = await turn('fresh_control', clean, followup, 'UNKNOWN')
        first_id = first['metadata_after'][0]
        seed_wire, reused_wire, fresh_wire = [row['wire'][-1] if row['wire'] else {} for row in (first, continued, fresh)]
        wire_ok = all(w.get('upstream_http') == 200 and w.get('feature') == (spec.feature or None)
                      and w.get('model_hex') == spec.hex_id and not w.get('temporary')
                      for w in (seed_wire, reused_wire, fresh_wire))
        same_followup = reused_wire.get('prompt_hash') == fresh_wire.get('prompt_hash') == fp(followup)
        same_cid = reused_wire.get('metadata', [None])[0] == first_id == continued['metadata_after'][0]
        resume_ids_match = reused_wire.get('metadata') == first['metadata_after']
        isolated_control = (fresh_wire.get('metadata', [None])[0] is None
                            and fresh['metadata_after'][0] not in (None, first_id))
        expected_replies = all(r.get('result_equals_expected') for r in (first, continued, fresh))
        log({'stage': 'verdict', 'model': MODEL, 'feature': spec.feature, 'same_cid': same_cid,
             'wire_ok': wire_ok, 'same_followup': same_followup, 'resume_ids_match': resume_ids_match,
             'isolated_control': isolated_control, 'expected_replies': expected_replies,
             'verified': all((same_cid, wire_ok, same_followup, resume_ids_match, isolated_control, expected_replies)),
             'followup_bytes': reused_wire.get('prompt_bytes')})
    finally:
        if lease is not None:
            lease.release()
        await pool.close()


if __name__ == '__main__':
    asyncio.run(main_probe())
