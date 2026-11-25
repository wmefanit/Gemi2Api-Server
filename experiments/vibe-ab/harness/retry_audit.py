"""Observe the deployed shim behavior through at most one retry of a Task send."""
import asyncio
import json
import logging
import secrets
from pathlib import Path

from loguru import logger

from gemini_models import build_model_arg
from gemini_wire import active_spec
from session_probe import WireTap, fp, main, metadata_summary


TARGET = 'gemini-4-hydrogen-task'
OUT = Path(__file__).with_name('retry_audit.jsonl')


def record(event, **details):
    line = json.dumps({'event': event, **details})
    with OUT.open('a', encoding='utf-8') as log:
        log.write(line + '\n')
    print(line, flush=True)


async def run_probe():
    logger.remove()
    logging.disable(logging.CRITICAL)
    spec = main.resolve_model_spec(TARGET)
    assert spec.feature == 40
    pool = await main.get_gemini_pool()
    tap = WireTap()
    lease = None
    try:
        # Keep the original pool's per-instance rewrite and observe the actual submissions.
        with tap.installed(rewrite=False):
            try:
                lease = await asyncio.wait_for(pool.acquire(), 45)
            except Exception as exc:
                record('init_error', error=type(exc).__name__)
                return
            client = lease.client
            record('init', account_status=client.account_status.name)
            chat = client.start_chat(model=build_model_arg(spec))
            nonce = 'REF-' + secrets.token_hex(8).upper()
            seed = f'This is a text-only memory check. The reference code is {nonce}. Please remember it and reply ACK.'
            followup = 'What reference code did I give in the preceding message? Reply with the exact code only.'

            async def send(stage, prompt, expected, retries):
                tap.frames.clear()
                try:
                    with active_spec(spec):
                        response = await asyncio.wait_for(chat.send_message(prompt, current_retry=retries), 45)
                except Exception as exc:
                    record(stage, error=type(exc).__name__, cid=fp(chat.cid), frames=tap.frames)
                    return False
                record(stage, expected=(response.text or '').strip() == expected, cid=fp(chat.cid),
                       response_ids=metadata_summary(response.metadata), frames=tap.frames)
                return bool(chat.cid)

            if await send('seed', seed, 'ACK', 1):
                await send('continuation', followup, nonce, 0)
    finally:
        if lease is not None:
            lease.release()
        await pool.close()


if __name__ == '__main__':
    asyncio.run(run_probe())
