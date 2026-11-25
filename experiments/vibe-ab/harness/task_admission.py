"""A bounded, credential-redacted control for the configured Gemini web account."""
import argparse
import asyncio
import codecs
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

from gemini_webapi import GeminiClient
from gemini_webapi.constants import GRPC
from gemini_webapi.utils import StreamingFrameParser, extract_json_from_response, get_nested_value
from loguru import logger

from gemini_models import build_model_arg
from session_probe import WireTap, fp, gemini_wire, main, metadata_summary


class ObservedResponse:
    def __init__(self, response, frame):
        self.response = response
        self.parser = StreamingFrameParser()
        self.decoder = codecs.getincrementaldecoder('utf-8')(errors='replace')
        self.facts = frame['reply_facts'] = {
            'body_bytes': 0, 'parts': 0, 'error_codes': [], 'status_codes': [],
            'response_ids': [None] * 3, 'max_candidates': 0, 'final_marker': False,
            'eof': False,
        }

    def __getattr__(self, key):
        return getattr(self.response, key)

    def record(self, parts):
        for part in parts:
            self.facts['parts'] += 1
            for label, path in [('error_codes', [5, 2, 0, 1, 0]), ('status_codes', [5, 0])]:
                code = get_nested_value(part, path)
                if type(code) is int and code not in self.facts[label]:
                    self.facts[label].append(code)
            body = get_nested_value(part, [2])
            if not isinstance(body, str) or not body:
                continue
            try:
                doc = json.loads(body)
            except (ValueError, TypeError):
                continue
            ids = get_nested_value(doc, [1])
            candidates = get_nested_value(doc, [4])
            if isinstance(ids, list) and ids and isinstance(ids[0], str):
                self.facts['response_ids'] = metadata_summary(ids)
            if isinstance(candidates, list):
                self.facts['max_candidates'] = max(self.facts['max_candidates'], len(candidates))
            self.facts['final_marker'] |= isinstance(get_nested_value(doc, [25]), str)

    async def aiter_content(self, *args, **kwargs):
        async for chunk in self.response.aiter_content(*args, **kwargs):
            self.facts['body_bytes'] += len(chunk)
            self.record(self.parser.feed(self.decoder.decode(chunk)))
            yield chunk
        self.record(self.parser.feed(self.decoder.decode(b'', final=True)))
        self.record(self.parser.flush())
        self.facts['eof'] = True


class ProbeClient(GeminiClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.user_status_rpc = []

    def _parse_rpc_results(self, response_text, target_id):
        if target_id == GRPC.GET_USER_STATUS:
            try:
                for part in extract_json_from_response(response_text):
                    if get_nested_value(part, [1]) != target_id:
                        continue
                    code = get_nested_value(part, [5, 0])
                    raw_body = get_nested_value(part, [2])
                    status = get_nested_value(json.loads(raw_body), [14]) if raw_body else None
                    self.user_status_rpc.append({'rpc_code': code if type(code) is int else None,
                                                 'user_status': status if type(status) is int else None})
            except (TypeError, ValueError):
                pass
        return super()._parse_rpc_results(response_text, target_id)


def reason(exc):
    message = str(exc)
    if code := re.search(r'Unknown API error code: (\d+)', message):
        return {'type': type(exc).__name__, 'sdk_error_code': int(code[1])}
    if 'silently aborted' in message:
        return {'type': type(exc).__name__, 'sdk_reason': 'incomplete_stream'}
    if 'temporary error (1013)' in message:
        return {'type': type(exc).__name__, 'sdk_error_code': 1013}
    if code := re.search(r'(?:HTTP Error|Status:)\s+(\d{3})', message):
        return {'type': type(exc).__name__, 'upstream_http': int(code[1])}
    return {'type': type(exc).__name__}


async def probe(output):
    def log(event, **data):
        row = {'event': event, **data}
        line = json.dumps(row, ensure_ascii=True)
        output.write(line + '\n')
        output.flush()
        print(line, flush=True)
        return row

    pool = await main.get_gemini_pool()
    if len(pool.slots) != 1 or not pool.slots[0].entry.psidts:
        log('init_error', reason='expected one explicitly configured account with a session cookie')
        return
    configured = pool.slots[0].entry
    access = importlib.import_module('gemini_webapi.utils.get_access_token')
    with tempfile.TemporaryDirectory(prefix='task-probe-cache-') as isolated_cache, \
            patch.dict(os.environ, {'GEMINI_COOKIE_PATH': isolated_cache}), \
            patch.object(access, 'load_browser_cookies', return_value={}):
        client = ProbeClient(configured.psid, configured.psidts, proxy=pool.proxy)
        client.cookies = pool.extra_cookies
        try:
            await asyncio.wait_for(client.init(timeout=55, watchdog_timeout=35, auto_refresh=False), 45)
        except Exception as exc:
            log('init_error', error=reason(exc))
            await client.close()
            return

        initial_http = client.client
        log('init', source=client._cookie_source, account_status=client.account_status.name,
            user_status_rpc=client.user_status_rpc, has_access_token=bool(client.access_token))
        tap = WireTap(ObservedResponse)

        async def send(label, spec, chat, text, expected):
            before = metadata_summary(chat.metadata)
            same_connection = client.client is initial_http
            start = time.monotonic()
            tap.frames.clear()
            try:
                with gemini_wire.active_spec(spec):
                    result = await asyncio.wait_for(chat.send_message(text, temporary=False, current_retry=0), 60)
                outcome = {'expected': (result.text or '').strip() == expected,
                           'reply_bytes': len((result.text or '').encode())}
            except Exception as exc:
                outcome = {'error': reason(exc)}
            return log(label, model=spec.name, **outcome, seconds=round(time.monotonic()-start, 2),
                       account_status=client.account_status.name, same_connection_at_send=same_connection,
                       same_connection_after=client.client is initial_http, metadata_before=before,
                       metadata_after=metadata_summary(chat.metadata), wire=list(tap.frames))

        def valid_wire(row, spec, text):
            wire = row['wire']
            return len(wire) == 1 and all(
                w['upstream_http'] == 200 and w['prompt_hash'] == fp(text)
                and w['feature'] == (spec.feature or None) and w['model_hex'] == spec.hex_id
                and w['model_mode'] == spec.mode and not w['temporary'] for w in wire
            )

        def seed_prompt(code):
            return f'This is a text-only conversation check. Remember the one-time reference {code}. Reply ACK only.'

        try:
            with tap.installed():
                control = main.resolve_model_spec('gemini-4-hydrogen')
                target = main.resolve_model_spec('gemini-4-hydrogen-task')
                nonce, control_nonce = ('REF-' + secrets.token_hex(8).upper() for _ in range(2))
                ordinary = client.start_chat(model=build_model_arg(control))
                normal_text = seed_prompt(control_nonce)
                normal = await send('normal_seed', control, ordinary, normal_text, 'ACK')
                normal_valid = valid_wire(normal, control, normal_text) and normal.get('expected') is True
                if not normal['same_connection_after']:
                    log('verdict', normal_control=normal_valid, task_seed=False, task_continuation=False,
                        reason='normal control closed the shared connection; not comparing different connections')
                    return

                task = client.start_chat(model=build_model_arg(target))
                task_text = seed_prompt(nonce)
                seed = await send('task_seed', target, task, task_text, 'ACK')
                seed_ok = bool(valid_wire(seed, target, task_text) and seed.get('expected')
                               and all(seed['metadata_after']))
                if not seed_ok:
                    log('verdict', normal_control=normal_valid, task_seed=False, task_continuation=False,
                        reason='no verified Task seed with full continuation metadata')
                    return

                followup = 'What was the one-time reference code? Reply with the exact code or UNKNOWN if none was given.'
                continued = await send('task_continuation', target, task, followup, nonce)
                if not continued['same_connection_after']:
                    log('verdict', normal_control=normal_valid, task_seed=True, task_continuation=False,
                        reason='continuation closed the shared connection')
                    return
                fresh = client.start_chat(model=build_model_arg(target))
                isolated = await send('task_fresh_control', target, fresh, followup, 'UNKNOWN')
                same_ids = (valid_wire(continued, target, followup)
                            and continued['wire'][0]['metadata'] == seed['metadata_after']
                            and continued['metadata_after'][0] == seed['metadata_after'][0])
                fresh_ids = (valid_wire(isolated, target, followup)
                             and not any(isolated['wire'][0]['metadata'])
                             and isolated['metadata_after'][0] not in (None, task.cid and fp(task.cid)))
                log('verdict', normal_control=normal_valid, task_seed=True,
                    task_continuation=bool(same_ids and fresh_ids and continued.get('expected') and isolated.get('expected')),
                    same_ids=same_ids, independent_control=fresh_ids)
        finally:
            await client.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    logger.remove()
    logging.disable(logging.CRITICAL)
    with args.output.open('x', encoding='utf-8') as output:
        asyncio.run(probe(output))
