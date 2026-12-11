"""Task 专用 PA 客户端：processSession 建通道 → 投递 → 读帧 → 回读成品。

问答链路（StreamGenerate）完全不经过这里，Task 请求也不允许回落到问答。
网络对象由调用方注入（curl_cffi AsyncSession / 测试假对象），协议细节在
:mod:`pa_task_transport` 里。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import random
import re
import time
import urllib.parse
import uuid
from types import SimpleNamespace
from typing import Any, List, Optional

import pa_task_transport as pa
from gemini_task import ensure_task_ready
from gemini_webapi.utils.upload_file import parse_file_name, upload_file

logger = logging.getLogger(__name__)

PAGE_URL = "https://gemini.google.com/app"
GEMINI_ORIGIN = "https://gemini.google.com"

#: 整体超时：Task 会长时间只发进度帧
DEFAULT_TIMEOUT = 600.0
#: 读回成品的重试间隔
READBACK_DELAYS = (2, 5, 10, 20, 30)

_PAGE_CREDENTIALS: dict = {}
_PAGE_BOOTSTRAP: dict = {}
_PAGE_TTL = 6 * 3600
_JS_ESCAPE_RE = re.compile(r"\\u([0-9a-fA-F]{4})")


def _cookie_value(session: Any, name: str) -> str:
	cookies = getattr(session, "cookies", None)
	if cookies is None:
		return ""
	try:
		value = cookies.get(name)
	except Exception:
		value = None
	if value:
		return str(value)
	try:
		for cookie in cookies:
			if getattr(cookie, "name", None) == name:
				return str(getattr(cookie, "value", "") or "")
	except Exception:
		pass
	return ""


def sapisid_hash(session: Any, stamp: Optional[int] = None) -> str:
	"""按官网页面计算 Authorization：SAPISIDHASH / 1PHASH / 3PHASH。"""
	now = str(int(stamp if stamp is not None else time.time()))
	parts = []
	for label, name in (
		("SAPISIDHASH", "SAPISID"),
		("SAPISID1PHASH", "__Secure-1PAPISID"),
		("SAPISID3PHASH", "__Secure-3PAPISID"),
	):
		value = _cookie_value(session, name)
		if not value:
			continue
		digest = hashlib.sha1(f"{now} {value} {GEMINI_ORIGIN}".encode()).hexdigest()
		parts.append(f"{label} {now}_{digest}")
	return " ".join(parts)


def _decode_js_string(value: str) -> str:
	return _JS_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 16)), value or "")


def _session_cache_key(session: Any) -> Any:
	psid = _cookie_value(session, "__Secure-1PSID")
	return (id(session), psid[:24]) if psid else id(session)


def parse_page_bootstrap(html: str) -> dict:
	"""从官网首页 WIZ 提取 Task 通道所需鉴权与环境字段。"""
	text = html or ""
	api_key = re.search(r'"d2zJAe":"(AIza[0-9A-Za-z_\-]{35})"', text)
	token = re.search(r'"PI9WOb":"([^"]+)"', text)
	if not api_key or not token:
		raise pa.PaError("官网页面缺少 d2zJAe / PI9WOb，Task 通道无法鉴权")
	def _opt(pattern: str) -> str:
		m = re.search(pattern, text)
		return _decode_js_string(m.group(1)) if m else ""
	return {
		"api_key": _decode_js_string(api_key.group(1)),
		"server_token": _decode_js_string(token.group(1)),
		"build_label": _opt(r'"cfb2h":"([^"]+)"'),
		"language": _opt(r'"TuX5cc":"([^"]+)"'),
		"email": _opt(r'"oPEP7c":"([^"]+)"'),
		"terms_token": _opt(r'"thykhd":"([^"]+)"'),
	}


def parse_page_credentials(html: str) -> tuple:
	"""从官网首页 WIZ 取 d2zJAe（API key）与 PI9WOb（server token）。"""
	boot = parse_page_bootstrap(html)
	return boot["api_key"], boot["server_token"]


def seed_page_bootstrap(session: Any, html: str, cache: Optional[dict] = None) -> Optional[dict]:
	"""复用已抓到的 /app 首页 HTML 种入 Task 通道凭据缓存，避免重复下载整页 HTML。"""
	if session is None or not html:
		return None
	try:
		boot = parse_page_bootstrap(html)
	except Exception:
		return None
	store = _PAGE_CREDENTIALS if cache is None else cache
	key = _session_cache_key(session) if cache is None else id(session)
	store[key] = (time.time(), boot["api_key"], boot["server_token"])
	if cache is None:
		_PAGE_BOOTSTRAP[key] = boot
	return boot


def get_cached_bootstrap(session: Any) -> Optional[dict]:
	if session is None:
		return None
	key = _session_cache_key(session)
	cred = _PAGE_CREDENTIALS.get(key)
	if not cred or (time.time() - cred[0]) >= _PAGE_TTL:
		return None
	return _PAGE_BOOTSTRAP.get(key)


_INIT_HOOK_INSTALLED = False


def install_gemini_init_bootstrap_hook() -> bool:
	"""挂钩 gemini_webapi.get_access_token，把 init 阶段已拉取的 /app HTML 直接喂给 Task 凭据缓存。"""
	global _INIT_HOOK_INSTALLED
	if _INIT_HOOK_INSTALLED:
		return True
	try:
		import contextvars
		import sys
		import gemini_webapi.client as gw_client
		import gemini_webapi.utils as gw_utils
		gat_mod = sys.modules.get("gemini_webapi.utils.get_access_token")
		if gat_mod is None:
			return False
	except Exception:
		return False

	orig_extract = getattr(gat_mod, "_extract_payload", None)
	orig_gat = getattr(gat_mod, "get_access_token", None)
	if not callable(orig_extract) or not callable(orig_gat):
		return False
	if getattr(orig_gat, "_gemi2api_boot_hooked", False):
		_INIT_HOOK_INSTALLED = True
		return True

	html_box_var: contextvars.ContextVar[Optional[list]] = contextvars.ContextVar("_gemi2api_init_html_box", default=None)

	def _wrapped_extract(response, *args, **kwargs):
		payload = orig_extract(response, *args, **kwargs)
		if payload:
			box = html_box_var.get()
			if box is not None:
				text = getattr(response, "text", "") or ""
				if text:
					box[0] = text
		return payload

	async def _wrapped_get_access_token(*args, **kwargs):
		box = [""]
		tok = html_box_var.set(box)
		try:
			init_session = await orig_gat(*args, **kwargs)
		finally:
			html_box_var.reset(tok)
		if box[0] and getattr(init_session, "client", None) is not None:
			seed_page_bootstrap(init_session.client, box[0])
		return init_session

	_wrapped_get_access_token._gemi2api_boot_hooked = True  # type: ignore[attr-defined]
	gat_mod._extract_payload = _wrapped_extract
	gat_mod.get_access_token = _wrapped_get_access_token
	gw_utils.get_access_token = _wrapped_get_access_token
	gw_client.get_access_token = _wrapped_get_access_token
	_INIT_HOOK_INSTALLED = True
	return True


async def page_credentials(session: Any, cache: Optional[dict] = None) -> tuple:
	"""取（并缓存）首页上的 Task 通道鉴权参数，同时保存 build_label/language 等元数据。"""
	store = _PAGE_CREDENTIALS if cache is None else cache
	key = _session_cache_key(session) if cache is None else id(session)
	cached = store.get(key)
	if cached and time.time() - cached[0] < _PAGE_TTL:
		return cached[1], cached[2]
	response = await asyncio.wait_for(session.get(PAGE_URL), timeout=60)
	status = getattr(response, "status_code", 0)
	if status and status != 200:
		raise pa.PaError(f"官网首页 HTTP {status}")
	boot = parse_page_bootstrap(getattr(response, "text", "") or "")
	store[key] = (time.time(), boot["api_key"], boot["server_token"])
	if cache is None:
		_PAGE_BOOTSTRAP[key] = boot
	return boot["api_key"], boot["server_token"]


class PaChannel:
	"""一次 Task 使用的 processSession 会话。"""

	def __init__(self, session: Any, gsessionid: str, sid: str, rid: int, *, language: str = "zh-CN", account_id: str = ""):
		self.session = session
		self.gsessionid = gsessionid
		self.sid = sid
		self.rid = rid
		self.language = language or "zh-CN"
		self.account_id = account_id or ""
		self.ofs = 0
		self.aid = 0
		self.closed = False
		self.ended = False

	async def send(self, messages: list, *, on_submit: Any = None) -> None:
		body = pa.encode_uplink(messages, self.ofs)
		query = (
			f"VER=8&gsessionid={pa.escape(self.gsessionid)}&SID={pa.escape(self.sid)}"
			f"&RID={self.rid}&AID={self.aid}&zx={pa.zx()}&t=1"
		)
		self.rid += 1
		self.ofs += len(messages)
		checker = getattr(self.session, "_check_session_closed", None)
		if callable(checker):
			try:
				checker()
			except Exception as error:
				_mark_delivery_state(error, "not_sent")
				raise
		if on_submit is not None:
			try:
				on_submit()
			except Exception as error:
				_mark_delivery_state(error, "not_sent")
				raise
		try:
			response = await self.session.post(
				f"{pa.CHANNEL_URL}?{query}",
				data=body,
				headers=pa.channel_request_headers(self.language, method="POST", account_id=self.account_id),
			)
		except Exception as error:
			# post() 抛出时无法知道是否已写入 socket，按未知送达 fail-closed。
			_mark_delivery_state(error, "unknown")
			raise
		status = getattr(response, "status_code", 0)
		if status and status != 200:
			raise pa.PaError(f"processSession 上行 HTTP {status}")

	async def read_once(self) -> list:
		query = (
			f"gsessionid={pa.escape(self.gsessionid)}&VER=8&RID=rpc&SID={pa.escape(self.sid)}"
			f"&AID={self.aid}&CI=0&TYPE=xmlhttp&zx={pa.zx()}&t=1"
		)
		response = await self.session.get(
			f"{pa.CHANNEL_URL}?{query}",
			headers=pa.channel_request_headers(self.language, method="GET", account_id=self.account_id),
		)
		status = getattr(response, "status_code", 0)
		if status and status != 200:
			raise pa.PaError(f"processSession 下行 HTTP {status}")
		pages = pa.parse_pages(getattr(response, "text", "") or "")
		ids = pa.page_ids(pages)
		if ids:
			self.aid = max(self.aid, max(ids))
		return pages

	async def iter_pages(self, timeout: Optional[float] = None):
		"""流式读取一次长轮询响应中的页，收到一页就立刻交出（避免整条流等 EOF 死锁）。"""
		stream_fn = getattr(self.session, "stream", None)
		if stream_fn is None:
			for page in await self.read_once():
				yield page
			return
		query = (
			f"gsessionid={pa.escape(self.gsessionid)}&VER=8&RID=rpc&SID={pa.escape(self.sid)}"
			f"&AID={self.aid}&CI=0&TYPE=xmlhttp&zx={pa.zx()}&t=1"
		)
		headers = pa.channel_request_headers(self.language, method="GET", account_id=self.account_id)
		stream_kwargs: dict = {"headers": headers}
		if timeout is not None and timeout > 0:
			stream_kwargs["timeout"] = max(1.0, float(timeout))
		async with stream_fn("GET", f"{pa.CHANNEL_URL}?{query}", **stream_kwargs) as response:
			status = getattr(response, "status_code", 0)
			if status and status != 200:
				raise pa.PaError(f"processSession 下行 HTTP {status}")
			buf = ""
			async for chunk in response.aiter_content():
				buf += chunk.decode("utf-8", errors="replace") if isinstance(chunk, (bytes, bytearray)) else str(chunk)
				pages, buf = pa.consume_pages(buf)
				if pages:
					ids = pa.page_ids(pages)
					if ids:
						self.aid = max(self.aid, max(ids))
					for page in pages:
						yield page
			if buf.strip():
				pages = pa.parse_pages(buf)
				if pages:
					ids = pa.page_ids(pages)
					if ids:
						self.aid = max(self.aid, max(ids))
					for page in pages:
						yield page

	async def end(self) -> None:
		"""发结束消息，服务端随后发完剩余帧与收尾帧。"""
		if self.ended:
			return
		self.ended = True
		try:
			await asyncio.wait_for(self.send([pa.END_MESSAGE]), timeout=3.0)
		except Exception as error:
			logger.debug("Task 结束消息发送失败：%s", error)

	async def terminate(self) -> None:
		"""按页面 sendBeacon 的形式关闭会话。"""
		if self.closed:
			return
		self.closed = True
		query = (
			f"VER=8&gsessionid={pa.escape(self.gsessionid)}&SID={pa.escape(self.sid)}"
			f"&RID={self.rid}&TYPE=terminate&zx={pa.zx()}"
		)
		try:
			await asyncio.wait_for(
				self.session.post(
					f"{pa.CHANNEL_URL}?{query}",
					data="",
					headers=pa.channel_request_headers(self.language, method="POST", beacon=True, account_id=self.account_id),
				),
				timeout=3.0,
			)
		except Exception as error:
			logger.debug("Task 会话关闭失败：%s", error)


async def open_channel(
	session: Any,
	api_key: str,
	server_token: str,
	model_header_json: Any,
	request_id: str,
	*,
	language: str = "",
	account_id: str = "",
	auth_user: int = 0,
) -> PaChannel:
	"""握手建通道：gsessionid 在响应头，SID 在响应体。"""
	boot = _PAGE_BOOTSTRAP.get(_session_cache_key(session), {})
	lang = language or boot.get("language") or "zh-CN"
	acct = account_id or boot.get("email") or _cookie_value(session, "__Secure-1PSID")[:24]
	headers_value = pa.channel_headers(api_key, server_token, model_header_json, request_id, sapisid_hash(session), auth_user=auth_user)
	rid = random.randrange(100000)
	query = (
		f"VER=8&RID={rid}&CVER=22&X-HTTP-Session-Id=gsessionid"
		f"&%24httpHeaders={pa.escape(headers_value)}&zx={pa.zx()}&t=1"
	)
	response = await session.post(
		f"{pa.CHANNEL_URL}?{query}",
		data="count=0",
		headers=pa.channel_request_headers(lang, method="POST", account_id=acct),
	)
	status = getattr(response, "status_code", 0)
	if status and status != 200:
		raise pa.PaError(f"processSession 握手 HTTP {status}")
	headers = getattr(response, "headers", {}) or {}
	gsessionid = headers.get("X-HTTP-Session-Id") or headers.get("x-http-session-id") or ""
	sid = pa.parse_handshake(getattr(response, "text", "") or "")
	if not gsessionid or not sid:
		raise pa.PaError("processSession 握手没有返回会话（gsessionid / SID 缺失）")
	return PaChannel(session, gsessionid, sid, rid + 1, language=lang, account_id=acct)


def _collect_ids(value: Any, cid: str, rid: str, rcid: str = "") -> tuple:
	"""下行里的会话 id 形如 ``c_...`` / ``r_...`` / ``rc_...``。

	三个 id 一起构成续聊锚点（inner[2]）：少了 rcid 就只能新开会话。
	"""
	if isinstance(value, str):
		if value.startswith("c_") and not cid:
			cid = value
		elif value.startswith("rc_") and not rcid:
			rcid = value
		elif value.startswith("r_") and not rid:
			rid = value
	elif isinstance(value, list):
		for item in value:
			cid, rid, rcid = _collect_ids(item, cid, rid, rcid)
	elif isinstance(value, dict):
		for item in value.values():
			cid, rid, rcid = _collect_ids(item, cid, rid, rcid)
	return cid, rid, rcid


def _client_tier_capacity(client: Any) -> Optional[int]:
	info = getattr(client, "usage_info", None)
	if not isinstance(info, dict):
		return None
	tier = info.get("tier")
	if isinstance(tier, dict):
		label = str(tier.get("label") or "").strip().upper()
		if "ULTRA" in label:
			return 3
		if "PRO" in label:
			return 2
		if "FREE" in label:
			return 1
	return None


def _is_session_closed(error: BaseException) -> bool:
	"""SDK 自动刷新令牌时会关掉旧连接；长连接读到一半就会撞上这个。"""
	if type(error).__name__ == "SessionClosed":
		return True
	return "Session is closed" in str(error)


def _mark_delivery_state(error: BaseException, state: str) -> None:
	"""在异常上记录 PA 正文是否已交给 HTTP 层；第三方异常不一定允许挂属性。"""
	try:
		setattr(error, "_pa_delivery_state", state)
	except Exception:
		pass


def _delivery_state(error: BaseException) -> str:
	return str(getattr(error, "_pa_delivery_state", "") or "")


def _is_provably_pre_submit_error(error: BaseException) -> bool:
	"""只接受有证据证明 Task 正文尚未提交的错误进入原账号即时重试。"""
	state = _delivery_state(error)
	if state:
		return state == "not_sent"
	text = str(error).lower()
	if _is_session_closed(error):
		# 兼容 SDK 在建通道/测试桩阶段直接抛出的闭会话异常；实际 POST
	# 过程中 PaChannel 会把未知送达显式标成 unknown，覆盖这个兜底。
		return True
	if "握手" in text or "官网首页 http " in text or "官网页面" in text:
		return True
	code = getattr(error, "code", None)
	if code in {5, 6, 7, 35}:
		return True
	return bool(re.search(r"curl:\s*\((?:5|6|7|35)\)(?:\D|$)", text))


def _invalidate_page_cache(session: Any) -> None:
	if session is None:
		return
	key = _session_cache_key(session)
	_PAGE_CREDENTIALS.pop(key, None)
	_PAGE_BOOTSTRAP.pop(key, None)


class AttachmentUploadError(RuntimeError):
	"""附件上传失败；不自动重传文件，避免重复消耗出口流量。"""


def _is_retryable_pre_send_error(error: BaseException) -> bool:
	"""Task 内容尚未交给 processSession 时，可安全进行一次即时自愈。"""
	if isinstance(error, AttachmentUploadError) or _is_quota_or_rate_limit_error(error):
		return False
	if _is_session_closed(error):
		return True
	if isinstance(error, (asyncio.TimeoutError, TimeoutError)):
		return True
	if isinstance(error, ConnectionError):
		return True
	if isinstance(error, OSError):
		return getattr(error, "errno", None) in {5, 6, 7, 101, 103, 104, 110, 113, 32}
	text = str(error).lower()
	if isinstance(error, pa.PaError) and (
		any(f"http {code}" in text for code in ("401", "403", "500", "502", "503", "504"))
		or "握手没有返回会话" in text
		or "官网首页 http 5" in text
	):
		return True
	return bool(re.search(r"curl:\s*\((?:5|6|7|18|28|35|52|55|56|92)\)(?:\D|$)", text))


def _is_quota_or_rate_limit_error(error: BaseException) -> bool:
	text = str(error)
	lower = text.lower()
	return (
		"http 429" in lower
		or "too many requests" in lower
		or "resource_exhausted" in lower
		or "quota exceeded" in lower
		or "usage limit exceeded" in lower
		or "Task 通道返回状态 429:" in text
		or "Task 通道返回状态 8:" in text
	)


async def generate_task(
	client: Any,
	prompt: str,
	**kwargs: Any,
) -> Any:
	"""发一次 Task；只对内容提交前的故障原账号即时重试一次。"""
	orig_on_sent = kwargs.pop("on_sent", None)
	files = kwargs.pop("files", None)
	max_attempts = 2
	preflight_ready = False
	uploaded_files = None
	for attempt in range(max_attempts):
		sent_dispatched = False

		def _tracked_on_sent():
			nonlocal sent_dispatched
			sent_dispatched = True
			if orig_on_sent is not None:
				orig_on_sent()

		try:
			if not preflight_ready:
				ready = await ensure_task_ready(client)
				# 旧测试/调用方的兼容桩返回 None；真实辅助函数返回 False
				# 时不要把失败记成 ready，下一次安全重试仍会再次补初始化。
				preflight_ready = ready is not False
			if uploaded_files is None:
				try:
					uploaded_files = await _upload_pa_files(client, files)
				except Exception as error:
					raise AttachmentUploadError(f"Task attachment upload failed: {error}") from error
			return await _generate_task_once(
				client, prompt, **kwargs, uploaded_files=uploaded_files,
				preflight_ready=True, on_sent=_tracked_on_sent,
			)
		except Exception as error:
			if (sent_dispatched or attempt >= max_attempts - 1
					or not _is_retryable_pre_send_error(error)
					or not _is_provably_pre_submit_error(error)):
				raise
			if _is_session_closed(error) or "http 401" in str(error).lower() or "http 403" in str(error).lower():
				_invalidate_page_cache(getattr(client, "client", None))
				logger.warning("Task 内容提交前会话失效，原账号立即重连一次：%s", error)
				init = getattr(client, "init", None)
				if init is not None:
					reconnect_timeout = max(float(getattr(client, "timeout", 180.0) or 180.0), 180.0)
					await init(timeout=reconnect_timeout, auto_refresh=getattr(client, "auto_refresh", True))
				preflight_ready = False
			elif "官网首页 http 5" in str(error).lower():
				# 首页 5xx 只丢页面凭据；客户端登录态仍可复用。
				_invalidate_page_cache(getattr(client, "client", None))
			else:
				logger.warning("Task 内容提交前网络失败，原账号立即重试一次，不退避、不换号：%s", error)


async def _upload_pa_files(client: Any, files: Any) -> list[tuple[str, str]]:
	items = list(files or ())
	if not items:
		return []
	upload_session = getattr(client, "_live_client", None) or getattr(client, "client", None)
	if upload_session is None:
		raise pa.PaError("客户端未初始化，无法上传 Task 附件")
	push_id = getattr(client, "push_id", "") or ""
	if not push_id:
		raise pa.PaError("客户端缺少 push_id，无法上传 Task 附件")

	uploaded: list[tuple[str, str]] = []
	for item in items:
		if isinstance(item, tuple) and len(item) == 2:
			file_arg, filename = item
		else:
			file_arg, filename = item, parse_file_name(item)
		url = await upload_file(
			file_arg,
			client=upload_session,
			push_id=push_id,
			filename=filename,
		)
		uploaded.append((url, filename))
	return uploaded


async def _generate_task_once(
	client: Any,
	prompt: str,
	*,
	model_header_json: str = "",
	model_hash: str = "",
	language: str = "zh-CN",
	mode: int = 1,
	think: int = 1,
	gem: str = "",
	context_id: str = "",
	metadata: tuple = (),
	files: Any = None,
	uploaded_files: Optional[list[tuple[str, str]]] = None,
	preflight_ready: bool = False,
	on_sent: Any = None,
	timeout: float = DEFAULT_TIMEOUT,
	readback_delays: tuple = READBACK_DELAYS,
) -> Any:
	"""发一次真实 Task：投递到 PA 通道，再从会话历史读回成品。"""
	session = getattr(client, "client", None)
	if session is None:
		raise pa.PaError("客户端未初始化，无法建立 Task 通道")

	# 直接调用时仍自行预热/上传；重试包装器传入预热结果与同一组已上传文件引用。
	if not preflight_ready:
		await ensure_task_ready(client)
	if uploaded_files is None:
		uploaded_files = await _upload_pa_files(client, files)
	try:
		api_key, server_token = await page_credentials(session)
	except Exception as error:
		_mark_delivery_state(error, "not_sent")
		raise
	boot = _PAGE_BOOTSTRAP.get(_session_cache_key(session), {})
	lang = getattr(client, "language", None) or boot.get("language") or language or "zh-CN"
	build_label = getattr(client, "build_label", None) or boot.get("build_label") or ""
	if boot.get("terms_token"):
		try:
			client._task_terms_token = boot["terms_token"]
		except Exception:
			pass
	request_id = str(uuid.uuid4()).upper()
	# inner[4]（proto 字段 5）是上游的会话锚点：同值续聊落在同一会话，换值就是新会话。
	# 调用方要延续上下文就复用同一个值，默认每次新建。
	context_id = context_id or uuid.uuid4().hex
	effective_header = pa.upgrade_task_model_header(
		model_header_json,
		hex_id=model_hash,
		capacity=_client_tier_capacity(client),
		mode=mode,
		think=think,
		language=lang,
		build_label=build_label,
		request_id=request_id,
	)
	try:
		channel = await open_channel(session, api_key, server_token, effective_header, request_id)
	except Exception as error:
		_mark_delivery_state(error, "not_sent")
		raise

	deadline = time.monotonic() + timeout
	text = thoughts = cid = rid = rcid = ""
	completed = False
	try:
		inner = pa.build_task_inner(lang, mode, think, request_id, context_id, gem, metadata, files=uploaded_files)
		messages = [
			pa.build_session_message(model_hash, lang, request_id, inner),
			pa.build_prompt_message(prompt),
		]
		await asyncio.wait_for(
			channel.send(messages, on_submit=on_sent),
			timeout=30.0,
		)

		while not completed:
			remaining = deadline - time.monotonic()
			if remaining <= 0:
				raise pa.PaError(f"Task 通道 {timeout:.0f}s 内没有收尾")
			page_iter = channel.iter_pages(timeout=remaining) if hasattr(channel, "iter_pages") else None
			if page_iter is None:
				async def _fallback_pages():
					for p in await channel.read_once():
						yield p
				page_iter = _fallback_pages()
			async for page in page_iter:
				# 会话 id 可能出现在任意一页（含非正文帧），整页扫一遍更稳
				cid, rid, rcid = _collect_ids(page, cid, rid, rcid)
				for item in page if isinstance(page, list) else []:
					if not isinstance(item, list) or len(item) < 2:
						continue
					kind, data = pa.frame_kind(item[1])
					if kind == "status":
						code, message = data
						raise pa.PaError(f"Task 通道返回状态 {code}: {message}")
					if kind in ("end", "close"):
						completed = True
						break
					if kind != "content":
						continue
					chunk, reason = pa.extract_text(data)
					if chunk:
						text = chunk
					if reason:
						thoughts = reason
					cid, rid, rcid = _collect_ids(data, cid, rid, rcid)
					ctrl = pa.control_token(data)
					if ctrl == pa.COMMITTED:
						await channel.end()
					elif ctrl:
						completed = True
						break
				if completed:
					break
			if completed:
				break
	finally:
		await channel.end()
		await channel.terminate()

	images: list = []
	# 生图时正文里只有占位串（图不在通道帧里），要回读会话历史把那轮的图取出来
	if not text.strip() or pa.IMAGE_PLACEHOLDER_RE.search(text or ""):
		text, thoughts, cid, images = await _read_back(client, cid, readback_delays, text, thoughts, rid=rid)
	if not text.strip():
		raise pa.PaError("Task 通道结束时没有任何任务结果")
	return SimpleNamespace(text=pa.strip_image_placeholder(text, drop_orphan=bool(images)), thoughts=thoughts, images=images,
						   metadata=[cid, rid, rcid] if cid or rid else [])


async def _read_back(client: Any, cid: str, delays: tuple, text: str, thoughts: str, rid: str = "") -> tuple:
	"""Task 成品在会话历史里：按 hNvQHb 读回本轮回答。"""
	if not cid:
		return text, thoughts, cid, []
	read_chat = getattr(client, "read_chat", None)
	if read_chat is None:
		return text, thoughts, cid, []
	for delay in delays:
		await asyncio.sleep(delay)
		try:
			history = await read_chat(cid, limit=2)
		except Exception as error:
			logger.debug("Task 回读失败：%s", error)
			continue
		turns = getattr(history, "turns", None) or []
		if not turns:
			continue
		model_turns = [t for t in turns if getattr(t, "role", "model") == "model"]
		if rid:
			matched = [t for t in model_turns if getattr(t, "rid", None) == rid]
			if matched:
				model_turns = matched + [t for t in model_turns if t not in matched]
		for turn in model_turns:
			# 还在排队时 read_chat 只会带回 user 轮；跳过非模型轮，避免把用户提示词当成任务结果
			output = getattr(turn, "model_output", None)
			body = (getattr(output, "text", "") or getattr(turn, "text", "") or "").strip()
			# 图不在通道帧里，只在历史解析结果上，所以必须跟正文一起带走
			turn_images = list(getattr(output, "images", None) or [])
			if body:
				return body, (getattr(output, "thoughts", None) or thoughts), cid, turn_images
			if turn_images:
				return text, thoughts, cid, turn_images
	return text, thoughts, cid, []
