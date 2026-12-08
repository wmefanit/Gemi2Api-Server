"""Google 网页出口共享原语：统一 TLS 指纹会话、Cookie 作用域与限制页探活。

避免 ``cookie_keeper``、``cookie_pool`` 和 ``main`` 各自拼装 ``curl_cffi`` 会话、
UA 头或重复实现 ``/app`` 限制页探测，导致风控特征或判据漂移。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, Optional

from curl_cffi import CurlFollow, CurlHttpVersion
from curl_cffi.requests import AsyncSession, Cookies
from gemini_webapi.constants import BROWSER_TYPE

GEMINI_APP_URL = "https://gemini.google.com/app"

#: 与 curl_cffi ``impersonate=chrome145`` 的 JA3/JA4 指纹配套的 User-Agent。
CHROME_145_USER_AGENT = (
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
	"(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"
)

APP_PROBE_HEADERS = {
	"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
	"Referer": "https://gemini.google.com/",
}

GEMINI_HOST_ONLY_COOKIES = frozenset({"OSID", "__Secure-OSID", "COMPASS"})
RESTRICTION_URL_MARKERS = ("/restrictions", "restricted", "disabled", "/appeal")
_SNLM0E_RE = re.compile(r'"SNlM0e":\s*"([^"]+)"')


def cookie_domain_for_name(name: str) -> str:
	"""``OSID``/``__Secure-OSID``/``COMPASS`` 是 ``gemini.google.com`` 专属 Cookie。

	若错挂在 ``.google.com`` 下，上游下发新的 host-only Set-Cookie 时 jar 会保留两份导致 401。
	"""
	return "gemini.google.com" if name in GEMINI_HOST_ONLY_COOKIES else ".google.com"


def is_restriction_url(url: str) -> bool:
	"""判断跳转目标是否是 Google 账号限制/停用页面，而非普通登录页。"""
	low = (url or "").lower()
	return any(marker in low for marker in RESTRICTION_URL_MARKERS)


def build_google_cookie_jar(
	psid: str,
	psidts: str,
	extras: Optional[Dict[str, str]] = None,
	*,
	include_googleusercontent: bool = False,
) -> Cookies:
	"""按正确域作用域构造用于请求 Google / Gemini / 图片 CDN 的 Cookie Jar。"""
	jar = Cookies()
	if psid:
		jar.set("__Secure-1PSID", psid, domain=".google.com", path="/", secure=True)
	if psidts:
		jar.set("__Secure-1PSIDTS", psidts, domain=".google.com", path="/", secure=True)
	if include_googleusercontent:
		if psid:
			jar.set("__Secure-1PSID", psid, domain=".googleusercontent.com", path="/", secure=True)
		if psidts:
			jar.set("__Secure-1PSIDTS", psidts, domain=".googleusercontent.com", path="/", secure=True)
	for key, val in (extras or {}).items():
		if key and val and key not in ("__Secure-1PSID", "__Secure-1PSIDTS"):
			jar.set(key, val, domain=cookie_domain_for_name(key), path="/", secure=True)
	return jar


def build_chrome_session(
	*,
	proxy: Optional[str] = None,
	timeout: float = 30.0,
	cookies: Optional[Cookies] = None,
) -> AsyncSession:
	"""创建与主问答、Cookie 轮换一致的 Chrome 145 TLS 指纹异步会话。"""
	clean_proxy = (proxy or "").strip() or None
	follow = CurlFollow.ALL if clean_proxy else CurlFollow.SAFE
	kwargs: Dict[str, Any] = {
		"impersonate": BROWSER_TYPE,
		"proxy": clean_proxy,
		"allow_redirects": follow,
		"http_version": CurlHttpVersion.NONE,
		"timeout": float(timeout),
	}
	if cookies is not None:
		kwargs["cookies"] = cookies
	return AsyncSession(**kwargs)


@dataclass
class AppProbeOutcome:
	status_code: int = 0
	authenticated: bool = False
	has_snlm0e: bool = False
	redirected_login: bool = False
	restricted: bool = False
	detail: str = ""
	html: str = ""
	final_url: str = ""
	error: Optional[BaseException] = None


async def probe_gemini_app(
	psid: str,
	psidts: str,
	extras: Optional[Dict[str, str]] = None,
	*,
	proxy: Optional[str] = None,
	timeout: float = 15.0,
) -> AppProbeOutcome:
	"""带完整 Cookie 请求 ``gemini.google.com/app``，统一识别登录态与 Google 限制页。"""
	jar = build_google_cookie_jar(psid, psidts, extras)
	try:
		async with build_chrome_session(proxy=proxy, timeout=timeout) as session:
			session.cookies.update(jar)
			response = await session.get(GEMINI_APP_URL, headers=APP_PROBE_HEADERS)
			final_url = str(getattr(response, "url", "") or "")
			text = getattr(response, "text", "") or ""
			redirected_login = "accounts.google.com" in final_url
			restricted = is_restriction_url(final_url)
			has_snlm0e = bool(_SNLM0E_RE.search(text))
			authenticated = response.status_code == 200 and not redirected_login and not restricted and has_snlm0e
			detail = ""
			if restricted:
				detail = "被重定向到 Google 账号限制页（疑似停用/受限）"
			elif redirected_login:
				detail = "被重定向到 accounts.google.com 登录页"
			elif not has_snlm0e:
				detail = f"页面缺少 SNlM0e（HTTP {response.status_code}）"
			return AppProbeOutcome(
				status_code=int(response.status_code),
				authenticated=authenticated,
				has_snlm0e=has_snlm0e,
				redirected_login=redirected_login or restricted,
				restricted=restricted,
				detail=detail,
				html=text,
				final_url=final_url,
			)
	except Exception as exc:
		return AppProbeOutcome(error=exc)
