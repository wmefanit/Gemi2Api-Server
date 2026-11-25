"""Point the experiment harness at one explicit Netscape cookie file.

Production keeps credentials in .env; the harness needs to test a freshly supplied
cookie set without touching that file. Installed before the cookie pool is created,
so main.get_gemini_pool() reads the override instead of .env.

A stale 1PSIDTS cache is the other way a valid credential can be shadowed, so the
cookie cache directory is redirected to a throwaway path as well.
"""
import atexit
import os
import tempfile
from pathlib import Path

import main
from cookie_pool import CookieEntry

_PSID, _PSIDTS = '__Secure-1PSID', '__Secure-1PSIDTS'


def parse(path):
    psid = psidts = None
    extras = {}
    for line in Path(path).read_text(encoding='utf-8').splitlines():
        raw = line.removeprefix('#HttpOnly_')
        if not raw.strip() or raw.startswith('#'):
            continue
        fields = raw.split('\t')
        if len(fields) != 7:
            continue
        _, _, _, _, _, name, value = fields
        if name == _PSID:
            psid = value
        elif name == _PSIDTS:
            psidts = value
        else:
            extras[name] = value
    if not (psid and psidts):
        raise SystemExit('cookie file lacks __Secure-1PSID or __Secure-1PSIDTS')
    return psid, psidts, extras


def install(path):
    psid, psidts, extras = parse(path)
    main.load_cookie_entries = lambda single=None: [
        CookieEntry(psid, psidts, 'supplied-cookie-file')
    ]
    main.load_extra_cookies = lambda: dict(extras)
    main.load_cached_1psidts = lambda _: ''
    cache = tempfile.TemporaryDirectory(prefix='vibe-cookie-cache-')
    atexit.register(cache.cleanup)
    os.environ['GEMINI_COOKIE_PATH'] = cache.name
    return Path(cache.name)
