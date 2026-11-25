"""Use one explicitly supplied Netscape cookie file for a bounded same-connection Task check.

Reads the cookie path from VIBE_COOKIE_FILE. Never prints cookie values: only names,
counts and sha256 prefixes. Caches are isolated so a stale 1PSIDTS cache cannot shadow
the supplied credentials.
"""
import asyncio
import importlib
import json
import logging
import os
import re
import secrets
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

from curl_cffi.requests import Cookies
from loguru import logger

from gemini_models import build_model_arg
from session_probe import WireTap, fp, gemini_wire, main, metadata_summary
from task_admission import ObservedResponse, ProbeClient, reason

COOKIE_FILE = Path(os.environ['VIBE_COOKIE_FILE']).resolve()
OUT = Path(os.environ['VIBE_ADMISSION_OUT']).resolve()


def load_jar(path):
    jar = Cookies()
    count = 0
    for line in path.read_text(encoding='utf-8').splitlines():
        raw = line.removeprefix('#HttpOnly_')
        if not raw.strip() or raw.startswith('#'):
            continue
        fields = raw.split('\t')
        if len(fields) != 7:
            continue
        domain, _, cookie_path, secure, _, name, value = fields
        jar.set(name, value, domain=domain, path=cookie_path, secure=secure.strip().upper() == 'TRUE')
        count += 1
    return jar, count


def extract(jar, name):
    return next((c.value for c in jar.jar if c.name == name), None)


async def run(output):
    def log(event, **data):
        line = json.dumps({'event': event, **data}, ensure_ascii=True)
        output.write(line + '\n')
        output.flush()
        print(line, flush=True)
        return data

    jar, count = load_jar(COOKIE_FILE)
    psid, psidts = extract(jar, '__Secure-1PSID'), extract(jar, '__Secure-1PSIDTS')
    log('cookies', file=COOKIE_FILE.name, parsed=count, has_psid=bool(psid), has_psidts=bool(psidts),
        psid_prefix=fp(psid), hosts=sorted({c.domain for c in jar.jar}))
    if not (psid and psidts):
        log('init_error', reason='cookie file lacks __Secure-1PSID or __Secure-1PSIDTS')
        return

    pool = await main.get_gemini_pool()
    proxy = pool.proxy
    access = importlib.import_module('gemini_webapi.utils.get_access_token')
    with tempfile.TemporaryDirectory(prefix='cookie-admission-cache-') as cache, \
            patch.dict(os.environ, {'GEMINI_COOKIE_PATH': cache}), \
            patch.object(access, 'load_browser_cookies', return_value={}):
        client = ProbeClient(psid, psidts, proxy=proxy)
        client.cookies = jar
        try:
            await asyncio.wait_for(client.init(timeout=55, watchdog_timeout=35, auto_refresh=False), 50)
        except Exception as exc:
            log('init_error', error=reason(exc))
            await client.close()
            return

        initial_http = client.client
        log('init', source=client._cookie_source, account_status=client.account_status.name,
            user_status_rpc=client.user_status_rpc, has_access_token=bool(client.access_token),
            language=client.language)
        tap = WireTap(ObservedResponse)

        async def send(label, spec, chat, text, expected):
            before = metadata_summary(chat.metadata)
            same_connection = client.client is initial_http
            start = time.monotonic()
            tap.frames.clear()
            outcome = {}
            try:
                with gemini_wire.active_spec(spec):
                    result = await asyncio.wait_for(
                        chat.send_message(text, temporary=False, current_retry=0), 65)
                outcome = {'expected': (result.text or '').strip() == expected,
                           'reply_bytes': len((result.text or '').encode()),
                           'reply_head': (result.text or '').strip()[:120].replace(text[-12:], '<nonce>')}
            except Exception as exc:
                outcome = {'error': reason(exc)}
            return log(label, model=spec.name, **outcome, seconds=round(time.monotonic() - start, 2),
                       account_status=client.account_status.name, same_connection_at_send=same_connection,
                       same_connection_after=client.client is initial_http, metadata_before=before,
                       metadata_after=metadata_summary(chat.metadata), wire=list(tap.frames))

        def valid_wire(row, spec, text):
            wire = row.get('wire') or []
            return len(wire) == 1 and all(
                w['upstream_http'] == 200 and w['prompt_hash'] == fp(text)
                and w['feature'] == (spec.feature or None) and w['model_hex'] == spec.hex_id
                and not w['temporary'] for w in wire)

        prompt = lambda code: (f'This is a text-only conversation check. '
                               f'Remember the one-time reference {code}. Reply ACK only.')
        try:
            with tap.installed():
                control = main.resolve_model_spec('gemini-4-hydrogen')
                target = main.resolve_model_spec('gemini-4-hydrogen-task')
                control_code, task_code = (f'REF-{secrets.token_hex(8).upper()}' for _ in range(2))

                ordinary_text = prompt(control_code)
                ordinary = client.start_chat(model=build_model_arg(control))
                normal = await send('normal_seed', control, ordinary, ordinary_text, 'ACK')
                normal_ok = valid_wire(normal, control, ordinary_text) and normal.get('expected') is True
                if not normal['same_connection_after']:
                    log('verdict', normal_control=normal_ok, task_seed=None,
                        reason='normal control closed the shared connection')
                    return

                task_text = prompt(task_code)
                task = client.start_chat(model=build_model_arg(target))
                seed = await send('task_seed', target, task, task_text, 'ACK')
                seed_ok = bool(valid_wire(seed, target, task_text) and seed.get('expected')
                               and all(seed['metadata_after']))
                if not seed_ok:
                    log('verdict', normal_control=normal_ok, task_seed=False, task_continuation=False,
                        reason='Task seed produced no cid; see task_seed wire facts')
                    return

                followup = ('What was the one-time reference code I gave in the first message? '
                            'Reply with the exact code, or UNKNOWN if there was none.')
                continued = await send('task_continuation', target, task, followup, task_code)
                if not continued['same_connection_after']:
                    log('verdict', normal_control=normal_ok, task_seed=True, task_continuation=False,
                        reason='continuation closed the shared connection')
                    return
                fresh = client.start_chat(model=build_model_arg(target))
                isolated = await send('task_fresh_control', target, fresh, followup, 'UNKNOWN')

                same_ids = (valid_wire(continued, target, followup)
                            and continued['wire'][0]['metadata'] == seed['metadata_after']
                            and continued['metadata_after'][0] == seed['metadata_after'][0])
                fresh_ids = (valid_wire(isolated, target, followup)
                             and not any(isolated['wire'][0]['metadata'])
                             and isolated['metadata_after'][0] != seed['metadata_after'][0])
                log('verdict', normal_control=normal_ok, task_seed=True,
                    task_continuation=bool(same_ids and fresh_ids and continued.get('expected')
                                           and isolated.get('expected')),
                    same_ids=same_ids, independent_control=fresh_ids,
                    followup_bytes=(continued['wire'][0]['prompt_bytes'] if continued.get('wire') else None))
        finally:
            await client.close()


if __name__ == '__main__':
    logger.remove()
    logging.disable(logging.CRITICAL)
    with OUT.open('x', encoding='utf-8') as sink:
        asyncio.run(run(sink))
