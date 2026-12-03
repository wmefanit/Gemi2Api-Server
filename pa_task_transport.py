"""Task 通道的协议原语：只做纯计算，不碰网络。

结构、槽位与请求头顺序都对齐官网页面与本地 Go 参考实现
（``gemini-task-refs/Gemini-Web2API/internal/gemini/channel.go``、``payload.go``），
不自行猜测报文。
"""

from __future__ import annotations

import base64
import datetime
import json
import os
import random
import re
import time
import urllib.parse
from typing import Any, List, Optional, Tuple

#: processSession WebChannel 地址
CHANNEL_URL = "https://geminiweb-pa.clients6.google.com/v1/processSession"
GEMINI_ORIGIN = "https://gemini.google.com"

#: 输入框工具 featureMode：Task 为 40
FEATURE_TASK = 40

#: 官网在回答结束或停止回答时发送的结束消息
END_MESSAGE = [None, None, None, [1]]

#: 下行载荷 [25] 中表示「回答已提交」，Task 在它之后才给出成品与收尾帧
COMMITTED = "response_committed"

#: 登录页面在模型扩展头第 8 槽声明的功能编号（对齐抓包 01_req 与 Go 参考实现）
CLIENT_FEATURES = [4, 33, 22, 5, 6, 8, 16, 19, 20, 38]

#: Chrome 145 请求身份（与 curl_cffi BROWSER_TYPE=chrome145 及参考实现 identity_builds 对齐）
CHROME_VERSION = "145.0.7632.160"
CHROME_USER_AGENT = (
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
	"(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"
)
CHROME_BRANDS = '"Not:A-Brand";v="99", "Google Chrome";v="145", "Chromium";v="145"'
CHROME_FULL_BRANDS = (
	'"Not:A-Brand";v="99.0.0.0", "Google Chrome";v="145.0.7632.160", "Chromium";v="145.0.7632.160"'
)
CHROME_VALIDATION = "mGtxj/IERUi4uQ9hLSvZZF4DQgA="
CHROME_YEAR = "2026"
CHROME_COPYRIGHT = "Copyright 2026 Google LLC. All Rights Reserved."
_CHROME_LOW_ENTROPY_BASE = 3320978

#: 生成会话请求头的顺序，与 Chrome 页面一致
HEADER_ORDER = [
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua",
	"sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors",
	"sec-ch-ua-wow64", "sec-ch-ua-arch", "sec-ch-ua-full-version", "user-agent", "content-type",
	"sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright",
	"x-client-data", "x-sec-chua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
]


class PaError(RuntimeError):
	"""Task 通道的协议错误：调用方必须把它当失败，不能退回普通问答。"""


class Nested(tuple):
	"""显式标记一个数组要编成 protobuf 嵌套子消息（而不是 packed repeated）。"""


class Repeated(tuple):
	"""显式标记一个槽位对应 protobuf repeated 字段，每个元素各自按同一字段号编码。"""


def local_timezone() -> str:
	"""取本机 IANA 时区名（优先环境变量 TZ），取不到时退回 Asia/Shanghai。"""
	tz_env = (os.environ.get("TZ") or "").strip()
	if tz_env and "/" in tz_env:
		return tz_env
	try:
		tzinfo = datetime.datetime.now().astimezone().tzinfo
		key = getattr(tzinfo, "key", None)
		if isinstance(key, str) and "/" in key:
			return key
	except Exception:
		pass
	return "Asia/Shanghai"


def low_entropy_client_data(account_id: str) -> str:
	"""按 Chrome 低熵源规则生成 ``x-client-data``（FNV-1a → field 1 varint base64）。"""
	h = 0x811C9DC5
	for byte in (account_id or "").encode("utf-8"):
		h ^= byte
		h = (h * 0x01000193) & 0xFFFFFFFF
	value = _CHROME_LOW_ENTROPY_BASE + (h % 8000)
	return base64.b64encode(b"\x08" + _varint(value)).decode()


def channel_request_headers(
	language: str = "zh-CN",
	*,
	method: str = "POST",
	beacon: bool = False,
	account_id: str = "",
) -> dict:
	"""构造发往 ``geminiweb-pa.clients6.google.com/v1/processSession`` 的完整浏览器请求头。"""
	headers = {
		"accept": "*/*",
		"accept-language": (language or "zh-CN").strip(),
		"origin": GEMINI_ORIGIN,
		"referer": GEMINI_ORIGIN + "/",
		"sec-fetch-site": "same-site",
		"sec-fetch-dest": "empty",
		"sec-fetch-mode": "no-cors" if beacon else "cors",
		"priority": "u=4, i" if beacon else "u=1, i",
		"user-agent": CHROME_USER_AGENT,
		"sec-ch-ua": CHROME_BRANDS,
		"sec-ch-ua-mobile": "?0",
		"sec-ch-ua-platform": '"Windows"',
		"sec-ch-ua-arch": '"x86"',
		"sec-ch-ua-bitness": '"64"',
		"sec-ch-ua-form-factors": '"Desktop"',
		"sec-ch-ua-full-version": f'"{CHROME_VERSION}"',
		"sec-ch-ua-full-version-list": CHROME_FULL_BRANDS,
		"sec-ch-ua-model": '""',
		"sec-ch-ua-platform-version": '"10.0.0"',
		"sec-ch-ua-wow64": "?0",
		"x-browser-channel": "stable",
		"x-browser-year": CHROME_YEAR,
		"x-browser-validation": CHROME_VALIDATION,
		"x-browser-copyright": CHROME_COPYRIGHT,
	}
	if account_id:
		headers["x-client-data"] = low_entropy_client_data(account_id)
	if beacon:
		headers["content-type"] = "text/plain;charset=UTF-8"
	elif method.upper() == "POST":
		headers["content-type"] = "application/x-www-form-urlencoded"
	return headers


def b36(value: int) -> str:
	digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	value = abs(int(value))
	out = ""
	while True:
		value, rest = divmod(value, 36)
		out = digits[rest] + out
		if not value:
			return out


def zx() -> str:
	"""按页面 goog.string.getRandomString：两个小于 2^31 的随机数转 36 进制相连。"""
	limit = 1 << 31
	mixed = int(random.randrange(limit)) ^ int(time.time() * 1000)
	return b36(random.randrange(limit)) + b36(abs(mixed))


def escape(value: str) -> str:
	"""按页面 encodeURIComponent 编码查询参数与表单值。"""
	return urllib.parse.quote(str(value), safe="'-_.!~*()")


def _varint(value: int) -> bytes:
	out = bytearray()
	while value >= 0x80:
		out.append((value & 0x7F) | 0x80)
		value >>= 7
	out.append(value & 0x7F)
	return bytes(out)


def _encode_field(number: int, value: Any) -> bytes:
	if value is None:
		return b""
	if isinstance(value, bool):
		value = int(value)
	if isinstance(value, int):
		return _varint(number << 3) + _varint(value)
	if isinstance(value, str):
		data = value.encode()
		return _varint(number << 3 | 2) + _varint(len(data)) + data
	if isinstance(value, Nested):
		nested = encode_jspb(list(value))
		return _varint(number << 3 | 2) + _varint(len(nested)) + nested
	if isinstance(value, (list, tuple)):
		items = list(value)
		# JSPB 的数组默认是嵌套消息：单元素整数数组要编成 {1: n}，凭抓包 08_req 的
		# 结束消息 `count=1&ofs=2&req0___data__=IgIIAQ==`（proto 22 02 08 01）核对。
		# 只有多元素整数数组才是 packed（repeated int32，如 inner[30] 的 [4,27,...]）。
		if not items or (len(items) > 1 and all(isinstance(item, int) and not isinstance(item, bool) for item in items)):
			packed = b"".join(_varint(int(item)) for item in items)
			return _varint(number << 3 | 2) + _varint(len(packed)) + packed
		nested = encode_jspb(items)
		return _varint(number << 3 | 2) + _varint(len(nested)) + nested
	raise PaError(f"encode_jspb 不支持字段 {number} 的类型 {type(value).__name__}")


def encode_jspb(values: list) -> bytes:
	"""JSPB 数组转 protobuf：下标 n 对应字段 n+1，null 省略，整数 varint，整数数组 packed，其余数组嵌套。"""
	out = bytearray()
	for index, value in enumerate(values):
		number = index + 1
		if value is None:
			continue
		if isinstance(value, Repeated):
			for item in value:
				out += _encode_field(number, item)
		else:
			out += _encode_field(number, value)
	return bytes(out)


def _b64_jspb(values: list) -> str:
	return base64.b64encode(encode_jspb(values)).decode()


def model_header_bin(header_or_json: Any) -> str:
	"""把 ``x-goog-ext-525001261`` 的 JSPB 数组（或文本）转成 proto 版（base64）。"""
	if isinstance(header_or_json, (list, tuple)):
		values = list(header_or_json)
	else:
		try:
			values = json.loads(header_or_json or "[]")
		except ValueError as error:
			raise PaError(f"模型头不是合法 JSPB：{header_or_json!r}") from error
		if not isinstance(values, list):
			raise PaError(f"模型头不是 JSPB 数组：{header_or_json!r}")
	return base64.b64encode(encode_jspb(values)).decode()


def channel_headers(api_key: str, server_token: str, model_header_json: Any, request_id: str, authorization: str = "", auth_user: int = 0) -> str:
	"""握手时与会话绑定的 ``$httpHeaders``：扩展头写成 base64 protobuf，行间用 CRLF。"""
	lines: List[str] = []
	if authorization:
		lines.append("Authorization:" + authorization)
		lines.append("X-Goog-AuthUser:" + str(auth_user))
	lines += [
		"X-Goog-Api-Key:" + api_key,
		"X-Server-Token:" + server_token,
		"x-goog-ext-525001261-bin:" + model_header_bin(model_header_json),
		"x-goog-ext-73010989-bin:" + _b64_jspb([0]),
		"x-goog-ext-525005358-bin:" + _b64_jspb([request_id, 1]),
		"x-goog-ext-73010990-bin:" + _b64_jspb(Nested([0, 0, 0])),
		"X-WebChannel-Content-Type:application/x-protobuf",
	]
	return "\r\n".join(lines) + "\r\n"


def page_duration(milliseconds: float) -> Nested:
	"""把毫秒数拆成官网扩展头的 ``[秒, 纳秒]`` 嵌套消息（0 项写 None，去掉尾随 None）。"""
	seconds = int(milliseconds // 1000)
	nanos = int((milliseconds - seconds * 1000) * 1_000_000)
	items: List[Optional[int]] = [seconds or None, nanos or None]
	while items and items[-1] is None:
		items.pop()
	return Nested(items)


def build_task_model_header(
	hex_id: str,
	capacity: int,
	mode: int,
	think: int,
	request_id: str,
	*,
	language: str = "zh-CN",
	build_label: str = "",
	timezone: Optional[str] = None,
	elapsed_ms: float = 1200.0,
	now_ms: Optional[float] = None,
	chat_mode: Optional[int] = 0,
	enterprise_tier: int = 0,
) -> list:
	"""构造官网 ``x-goog-ext-525001261-bin`` 完整 28 槽模型头（对齐 01_req 与 Go 参考实现）。"""
	tz = timezone or local_timezone()
	ts_ms = time.time() * 1000.0 if now_ms is None else float(now_ms)
	header: List[Any] = [None] * 28
	header[0] = 1
	header[4] = hex_id
	header[6] = language or "zh-CN"
	header[7] = chat_mode
	header[8] = list(CLIENT_FEATURES)
	if enterprise_tier and capacity not in (3, 6):
		header[12] = enterprise_tier
	else:
		header[11] = capacity
	header[14] = mode
	if think:
		header[15] = think
	header[16] = request_id
	if build_label:
		header[17] = [build_label]
	header[19] = [page_duration(elapsed_ms), page_duration(ts_ms), tz]
	header[27] = tz
	return header


def upgrade_task_model_header(
	header_or_json: Any,
	*,
	hex_id: str = "",
	capacity: Optional[int] = None,
	mode: Optional[int] = None,
	think: Optional[int] = None,
	language: str = "zh-CN",
	build_label: str = "",
	request_id: str = "",
	timezone: Optional[str] = None,
) -> list:
	"""把 17 槽简版模型头补齐成官网 28 槽结构（保留原槽，返回带 Nested 标记的列表）。"""
	parsed: list = []
	if isinstance(header_or_json, (list, tuple)):
		parsed = list(header_or_json)
	elif header_or_json:
		try:
			loaded = json.loads(header_or_json)
			if isinstance(loaded, list):
				parsed = loaded
		except ValueError:
			parsed = []

	def _at(idx: int, fallback: Any = None) -> Any:
		return parsed[idx] if idx < len(parsed) and parsed[idx] is not None else fallback

	resolved_hex = hex_id or _at(4, "")
	resolved_cap = capacity if capacity is not None else _at(11, 1)
	resolved_mode = mode if mode is not None else _at(14, 1)
	resolved_think = think if think is not None else _at(15, 0)
	resolved_req = request_id or _at(16, "")
	resolved_lang = _at(6) or language or "zh-CN"
	resolved_bl = build_label or (_at(17)[0] if isinstance(_at(17), list) and _at(17) else "")
	return build_task_model_header(
		resolved_hex,
		int(resolved_cap or 1),
		int(resolved_mode or 1),
		int(resolved_think or 0),
		resolved_req,
		language=resolved_lang,
		build_label=resolved_bl,
		timezone=timezone,
	)


def build_task_inner(
	language: str,
	mode: int,
	think: int,
	request_id: str,
	context_id: str,
	gem: str = "",
	metadata: tuple = (),
	files: Any = (),
) -> list:
	"""会话配置消息里的生成请求（99 槽），正文留空，提示词由输入消息单独发送。"""
	inner: List[Any] = [None] * 99
	file_refs = Repeated([[[url], name] for url, name in files]) if files else None
	inner[0] = ["", 0, None, file_refs, None, None, 0]
	inner[1] = [language]
	# inner[2] = [cid, rid, rcid]：带上上一轮的三个 id 就是续聊，留空就是新会话。
	# 这是官网「同一会话继续追问」的真实字段，和 inner[4]（客户端上下文标签）不是一回事。
	if metadata:
		inner[2] = [metadata[0], metadata[1] if len(metadata) > 1 else None, metadata[2] if len(metadata) > 2 else None]
	inner[17] = [[0]]
	inner[4] = context_id
	# 抓包 inner 的 f7 是 varint 0（`38 00`），不是嵌套消息
	inner[6] = 0
	inner[7] = 1
	inner[10] = 1
	inner[11] = 0
	inner[18] = 0
	if gem:
		inner[19] = gem
	inner[27] = 1
	inner[30] = [4, 27, 28, 16, 19, 12]
	inner[41] = [2]
	inner[49] = FEATURE_TASK
	inner[53] = 0
	inner[59] = request_id
	inner[61] = []
	inner[68] = 1
	inner[79] = mode
	if think:
		inner[80] = think
	inner[83] = 1
	inner[91] = 0
	inner[96] = 0
	inner[98] = 1
	return inner


def build_session_message(model_hash: str, language: str, request_id: str, inner: list) -> list:
	"""第一条上行消息：会话元数据 + 前面那个 inner 生成请求。"""
	return [[[1, model_hash, language, request_id], 0, None, None, None, None, None, [None, None, None, None, [inner, None, None, 1]]]]


def build_prompt_message(prompt: str) -> list:
	"""第二条上行消息：用户输入，明文在 [1][8][0]。"""
	return [None, [1, None, None, None, None, None, None, None, [prompt]]]


def encode_uplink(messages: list, ofs: int = 0) -> str:
	"""上行表单：count/ofs 加逐条 base64 protobuf。

	官网页面用 ``X-WebChannel-Content-Type:application/x-protobuf``，因此每条消息是
	protobuf 二进制再 base64，不是 JSPB 文本。
	"""
	parts = [f"count={len(messages)}&ofs={ofs}"]
	for index, message in enumerate(messages):
		payload = base64.b64encode(encode_jspb(message)).decode()
		parts.append(f"&req{index}___data__={escape(payload)}")
	return "".join(parts)


def consume_pages(text: str) -> Tuple[list, str]:
	"""从缓冲里切出完整 ``长度\\nJSON`` 页，返回 ``(已解析页, 剩余未完整尾部)``。"""
	pages: list = []
	raw = text or ""
	position = 0
	length = len(raw)
	while position < length:
		while position < length and raw[position] in "\r\n":
			position += 1
		if position >= length:
			break
		frame_start = position
		newline = raw.find("\n", position)
		if newline < 0:
			return pages, raw[frame_start:]
		head = raw[position:newline].strip()
		position = newline + 1
		if not head.isdigit():
			continue
		try:
			value, consumed = json.JSONDecoder().raw_decode(raw[position:])
		except ValueError:
			return pages, raw[frame_start:]
		pages.append(value)
		position += consumed
		while position < length and raw[position] in "\r\n":
			position += 1
	return pages, ""


def parse_pages(text: str) -> list:
	"""把 ``长度\\nJSON`` 首尾相接的帧体切成 JSON 值列表。"""
	pages, _ = consume_pages(text)
	return pages


def parse_frames(text: str) -> list:
	"""展开下行页里的数组项，返回每个 ``payload``（数组项下标 1）。"""
	frames = []
	for page in parse_pages(text):
		if not isinstance(page, list):
			continue
		for item in page:
			if isinstance(item, list) and len(item) >= 2:
				frames.append(item[1])
	return frames


def page_ids(pages: list) -> List[int]:
	ids: List[int] = []
	for page in pages:
		if not isinstance(page, list):
			continue
		for item in page:
			if isinstance(item, list) and item and isinstance(item[0], int):
				ids.append(item[0])
	return ids


def parse_handshake(text: str) -> str:
	"""从握手响应体里取会话 SID（``["c","<sid>"``）。"""
	import re

	match = re.search(r'\["c","([^"]+)"', text or "")
	return match.group(1) if match else ""


def content_root(payload: list) -> Optional[list]:
	"""取生成载荷：message[1][6][n][3][3]。"""
	envelope = payload[1] if len(payload) > 1 else None
	items = envelope[6] if isinstance(envelope, list) and len(envelope) > 6 else None
	for item in items or []:
		slot = item[3] if isinstance(item, list) and len(item) > 3 else None
		root = slot[3] if isinstance(slot, list) and len(slot) > 3 else None
		if isinstance(root, list):
			return root
	return None


def _read_varint(buf: bytes, pos: int) -> Tuple[int, int]:
	value = 0
	shift = 0
	length = len(buf)
	while True:
		if pos >= length or shift > 63:
			raise ValueError("invalid varint")
		b = buf[pos]
		pos += 1
		value |= (b & 0x7F) << shift
		if not (b & 0x80):
			return value, pos
		shift += 7


def _proto_fields(data: bytes) -> dict:
	"""把 protobuf 二进制一层解成 ``{field_number: [raw_value, ...]}``。"""
	pos = 0
	length = len(data)
	fields: dict = {}
	while pos < length:
		tag, pos = _read_varint(data, pos)
		fn = tag >> 3
		wt = tag & 7
		if fn <= 0 or wt not in (0, 1, 2, 5):
			raise ValueError(f"invalid wire tag fn={fn} wt={wt}")
		if wt == 0:
			val, pos = _read_varint(data, pos)
		elif wt == 2:
			ln, pos = _read_varint(data, pos)
			if ln < 0 or pos + ln > length:
				raise ValueError("truncated length-delimited field")
			val = data[pos : pos + ln]
			pos += ln
		elif wt == 5:
			if pos + 4 > length:
				raise ValueError("truncated 32-bit field")
			val = data[pos : pos + 4]
			pos += 4
		else:
			if pos + 8 > length:
				raise ValueError("truncated 64-bit field")
			val = data[pos : pos + 8]
			pos += 8
		fields.setdefault(fn, []).append(val)
	return fields


def _utf8(raw: Any) -> str:
	if isinstance(raw, bytes):
		return raw.decode("utf-8", errors="replace")
	return ""


def decode_proto_roots(b64_payload: str) -> List[list]:
	"""把下行 ``[base64_protobuf]`` 帧解成与 JSPB 同形的 ``root`` 列表。"""
	try:
		raw = base64.b64decode(b64_payload, validate=True)
	except Exception:
		return []
	if not raw:
		return []
	try:
		top = _proto_fields(raw)
	except ValueError:
		return []
	roots: List[list] = []
	for env_bytes in top.get(2, []):
		if not isinstance(env_bytes, bytes):
			continue
		try:
			env = _proto_fields(env_bytes)
		except ValueError:
			continue
		for entry_bytes in env.get(7, []):
			if not isinstance(entry_bytes, bytes):
				continue
			try:
				entry = _proto_fields(entry_bytes)
			except ValueError:
				continue
			items = entry.get(1, []) or [entry_bytes]
			for item_raw in items:
				try:
					item = _proto_fields(item_raw) if isinstance(item_raw, bytes) else entry
					slot_list = item.get(4, [])
					if not slot_list or not isinstance(slot_list[0], bytes):
						continue
					slot = _proto_fields(slot_list[0])
					root_list = slot.get(4, [])
					if not root_list or not isinstance(root_list[0], bytes):
						continue
					p_root = _proto_fields(root_list[0])
				except ValueError:
					continue
				root: List[Any] = [None] * 26
				meta_list = p_root.get(2, [])
				if meta_list and isinstance(meta_list[0], bytes):
					try:
						meta = _proto_fields(meta_list[0])
						cid = _utf8((meta.get(1) or [b""])[0])
						rid = _utf8((meta.get(2) or [b""])[0])
						root[1] = [cid or None, rid or None]
					except ValueError:
						pass
				cands = []
				for cb in p_root.get(5, []):
					if not isinstance(cb, bytes):
						continue
					try:
						pc = _proto_fields(cb)
					except ValueError:
						continue
					cand: List[Any] = [None] * 38
					if pc.get(1):
						cand[0] = _utf8(pc[1][0])
					body_texts: List[str] = []
					for bb in pc.get(2, []):
						if isinstance(bb, bytes):
							try:
								pb = _proto_fields(bb)
								for part in pb.get(1, []):
									s = _utf8(part)
									if s:
										body_texts.append(s)
							except ValueError:
								pass
					if body_texts:
						cand[1] = ["".join(body_texts)]
					thought_texts: List[str] = []
					for tb in pc.get(38, []):
						if isinstance(tb, bytes):
							try:
								pt = _proto_fields(tb)
								for slot_b in pt.get(1, []):
									if isinstance(slot_b, bytes):
										try:
											ps = _proto_fields(slot_b)
											for part in ps.get(1, []):
												s = _utf8(part)
												if s:
													thought_texts.append(s)
										except ValueError:
											s = _utf8(slot_b)
											if s:
												thought_texts.append(s)
							except ValueError:
								pass
					if thought_texts:
						cand[37] = [["".join(thought_texts)]]
					cands.append(cand)
				if cands:
					root[4] = cands
				ctrl_list = p_root.get(26, [])
				if ctrl_list:
					ctrl = _utf8(ctrl_list[0])
					if ctrl:
						root[25] = ctrl
				roots.append(root)
	return roots


def is_proto_end(b64_payload: str) -> bool:
	"""判断 base64 protobuf 帧是不是结束帧（对应 JSPB ``[null, null, null, []]``，proto ``22 00``）。"""
	try:
		raw = base64.b64decode(b64_payload, validate=True)
	except Exception:
		return False
	if not raw:
		return False
	try:
		fields = _proto_fields(raw)
	except ValueError:
		return False
	return 4 in fields and 2 not in fields and 1 not in fields


def frame_kind(payload: Any) -> Tuple[str, Any]:
	"""判别一项下行内容：noop / close / end / status / content / ignore。"""
	if isinstance(payload, dict):
		status = payload.get("__sm__")
		if isinstance(status, dict):
			status = status.get("status")
		if isinstance(status, list) and status:
			head = status[0]
			# 服务端拒绝时是 [[{"error": {"code": 403, "message": ...}}]]，以前落到 ignore，
			# 通道被关掉后只剩「没有任何任务结果」，看不出真实原因。
			if isinstance(head, list) and head and isinstance(head[0], dict):
				head = head[0]
			if isinstance(head, dict):
				error = head.get("error")
				if isinstance(error, dict):
					code = error.get("code")
					message = error.get("message") or error.get("status") or ""
					return ("status", (code if isinstance(code, int) else 500, str(message)))
				return ("ignore", None)
			code = head[0] if isinstance(head, list) and head and isinstance(head[0], int) else None
			message = head[1] if isinstance(head, list) and len(head) > 1 and isinstance(head[1], str) else ""
			if code is not None:
				return ("status", (code, message))
		return ("ignore", None)
	if not isinstance(payload, list) or not payload:
		return ("ignore", None)
	head = payload[0]
	if isinstance(head, str):
		if len(payload) == 1 and head not in ("noop", "close"):
			roots = decode_proto_roots(head)
			if roots:
				return ("content", roots[0])
			if is_proto_end(head):
				return ("end", None)
			# 握手确认帧 CgA=（field 1 empty）等合法 base64 帧直接忽略
			if len(head) >= 4 and len(head) % 4 == 0:
				try:
					base64.b64decode(head, validate=True)
					return ("ignore", None)
				except Exception:
					pass
		return (head, None)
	if isinstance(head, list) and len(head) == 4 and head[1] is None and isinstance(head[3], list):
		return ("end", None)
	root = content_root(payload)
	return ("content", root) if root is not None else ("ignore", None)


def control_token(root: Any) -> str:
	"""取载荷 [25] 的续接令牌：``response_committed`` 表示还要继续读到收尾帧。"""
	if isinstance(root, list) and len(root) > 25 and isinstance(root[25], str):
		return root[25]
	return ""


IMAGE_PLACEHOLDER_RE = re.compile(
	r"https?://\S*googleusercontent\.com/image_generation_content/\d+(?:_\d+)*", re.IGNORECASE
)


def strip_image_placeholder(text: str, drop_orphan: bool = False) -> str:
	"""去掉正文里的生图占位链接。

	那是网页侧给图片留位用的内部编号，直接打开是 404。留着只会让客户端显示一个
	打不开的链接，看起来像生成失败。

	``drop_orphan`` 用于已经确认这一轮带了图的情况：SDK 解析历史时会先按完整链接
	删一遍，正文里只剩 ``_14`` 这样的编号尾巴，不带这个开关不敢乱删——正常回答里
	也可能出现同形状的短词。
	"""
	if not text:
		return text
	cleaned = IMAGE_PLACEHOLDER_RE.sub("", text)
	if drop_orphan:
		cleaned = re.sub(r"(?<=\s)_\d+(?=[\s]|$)", "", cleaned)
	return re.sub(r"[ \t]+\n", "\n", cleaned).strip()


def extract_text(root: list) -> Tuple[str, str]:
	"""从生成载荷取 (正文, 思考)；缺字段返回空串。"""
	candidates = root[4] if isinstance(root, list) and len(root) > 4 else None
	candidate = candidates[0] if isinstance(candidates, list) and candidates else None
	if not isinstance(candidate, list):
		return "", ""
	text = ""
	body = candidate[1] if len(candidate) > 1 else None
	if isinstance(body, list) and body and isinstance(body[0], str):
		text = body[0]
	thoughts = ""
	slots = candidate[37] if len(candidate) > 37 else None
	if isinstance(slots, list) and slots and isinstance(slots[0], list) and slots[0] and isinstance(slots[0][0], str):
		thoughts = slots[0][0]
	return text, thoughts


def task_inner(inner: list) -> list:
	"""把会话配置标成 Task：inner[49]=40、inner[83]=1；就地修改并返回同一对象。"""
	inner[49] = FEATURE_TASK
	inner[83] = 1
	return inner
