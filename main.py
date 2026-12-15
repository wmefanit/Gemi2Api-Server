import asyncio
import base64
import hashlib
import hmac
import importlib.metadata
import io
import json
import logging
import mimetypes
import os
import re
import secrets
import shutil
import sqlite3
import tempfile
import time
import uuid
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
from urllib.parse import quote, urlparse

from dotenv import load_dotenv

# 加载 .env 文件
load_dotenv(Path(__file__).parent / ".env")

import numpy as np
import yaml
from curl_cffi.requests.exceptions import HTTPError as CurlHTTPError
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from gemini_webapi import GeminiClient, set_log_level
from gemini_webapi.constants import MODEL_HEADER_KEY
from PIL import Image
from pydantic import BaseModel, ConfigDict

from cookie_pool import (
	normalize_reserve_5h_pct,
	normalize_scheduling_strategy,
	CookieEntry,
	CookieLease,
	CookiePool,
	CookiePoolUnavailable,
	QuotaExhaustedError,
	drop_sdk_cookie_cache,
	extract_email_from_html,
	is_quota_exhausted_error,
	is_transient_network_failure,
	load_cookie_entries,
	load_extra_cookies,
	mask_secret,
	quota_bucket_for_spec,
)
from google_session import (
	CHROME_145_USER_AGENT,
	build_chrome_session,
	build_google_cookie_jar,
)
from gemini_markdown import LinkLabelStream, repair_link_labels
from gemini_models import (
	BUILTIN_MODELS,
	FEATURE_TASK,
	HEX_HYDROGEN_4,
	TIER_SUFFIXES,
	ModelSpec,
	build_model_arg,
	fuzzy_builtin,
	normalize_model_name,
	parse_header_spec,
	resolve_builtin,
	think_from_effort,
)
from gemini_task import ensure_task_ready
from gemini_tools import (
	TOOL_FENCE_CLOSE,
	TOOL_FENCE_OPEN,
	ToolFenceGate,
	build_tools_instruction,
	format_tool_result,
	parse_tool_calls,
	parse_tool_calls_with_diagnostics,
	record_unparsed_tool_call,
	tool_calls_for_stream,
)
from gemini_wire import active_spec as active_model_spec
from gemini_wire import install as install_wire_shim
from gemini_wire import observe_generation
from gemini_wire import pop_spec as gemini_wire_pop_spec
from gemini_wire import push_spec as gemini_wire_push_spec
from request_cache import RequestRegistry
from request_cache import fingerprint as request_fingerprint
from pa_task_session import PaTaskSession
from task_catchup import MAX_REPLAY_BYTES, MODELS as CATCHUP_MODELS, CatchupRequest, UpstreamSoftError
from task_transcript import (digest as transcript_digest, extract_attachments,
							 normalize_messages_for_hash)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
set_log_level("INFO")

gemini_client = None
gemini_client_lock = asyncio.Lock()

# 多 Cookie 轮询池：一个进程挂多个 Gemini 账号，请求轮询分配、失败自动换号
gemini_pool = None
gemini_pool_lock = asyncio.Lock()
#: 同请求合并 / 答案重放（见 request_cache.py）
request_registry = RequestRegistry()
#: catchup 飞行中后台任务：客户端断连/超时不掐断上游生成与回读捞取，重试直接复用等待同一任务
_INFLIGHT_CATCHUP: Dict[tuple, asyncio.Task] = {}
#: 当前请求的 id，写进日志和响应头，用来把一次调用在几十行日志里串起来
REQUEST_ID: ContextVar[str] = ContextVar("request_id", default="-")
MAX_HTTP_FRESH_REPLAY_BYTES = 256 * 1024
MAX_HTTP_INLINE_REPLAY_BYTES = 64 * 1024
_UPSTREAM_SOFT_ERROR_PREFIXES = (
	"I seem to be encountering an error",
	"Sorry, something went wrong",
	"I'm having a hard time fulfilling your request",
	"I encountered an error doing what you asked",
)
_UPSTREAM_TOOL_REFUSAL_PREFIXES = (
	"我只是一个语言模型，无法提供这方面的帮助",
	"我只会生成文本，你提出的问题超出了我的程序逻辑",
)


def _is_upstream_soft_error(text: str, has_tools: bool) -> bool:
	t = (text or "").strip()
	if not t or len(t) > 240:
		return False
	if any(t.startswith(p) for p in _UPSTREAM_SOFT_ERROR_PREFIXES):
		return True
	if has_tools and any(t.startswith(p) for p in _UPSTREAM_TOOL_REFUSAL_PREFIXES):
		return True
	return False


def _parse_tool_reply(text: str, *, enabled: bool, source: str, model: str, cid: str = ""):
	"""统一解析 tool_call 围栏；畸形围栏保留原文并记录复盘。"""
	if not enabled:
		return text or "", [], []
	raw_text = text or ""
	clean_text, calls, failures = parse_tool_calls_with_diagnostics(raw_text)
	if failures:
		record_unparsed_tool_call(
			source=source,
			request_id=REQUEST_ID.get() or "",
			model=model,
			cid=cid or "",
			reason="unparseable_tool_call_fence",
			failures=failures,
			raw_text=raw_text,
		)
	if not calls and failures and raw_text.strip():
		return raw_text, calls, failures
	return clean_text, calls, failures


def _env_number(name: str, default, cast=float):
	"""读一个数字型环境变量，写错就告警并回退默认值（别让一处拼写错误拖崩启动）。"""
	raw = (os.environ.get(name) or "").strip()
	if not raw:
		return default
	try:
		return cast(raw)
	except (TypeError, ValueError):
		logger.warning("环境变量 %s=%r 不是合法数字，回退到 %s", name, raw, default)
		return default


# 服务配置（从环境变量读取，修改后需重启服务生效）
HOST = os.environ.get("HOST", "0.0.0.0")
try:
	PORT = int(os.environ.get("PORT", "7860"))
except ValueError:
	raise ValueError(f"Invalid PORT environment variable: '{os.environ.get('PORT')}' must be an integer")


async def _init_gemini_client_background():
	"""Background task: initialize the Gemini client without blocking startup."""
	try:
		pool = await get_gemini_pool()
		await get_gemini_client()
		if COOKIE_EAGER_INIT:
			# 预热剩下的账号：启动时就把坏 Cookie 暴露出来，而不是等流量打上去
			await pool.warm_up()
		logger.info(
			"Gemini client initialized successfully in background (cookie accounts=%s: %s)",
			len(pool),
			", ".join(pool.labels),
		)
		# 顺手拉一次账号额度/套餐，管理面板一打开就有数据（失败不影响服务）
		try:
			await fetch_live_quota()
		except Exception:
			pass
	except Exception as e:
		logger.warning(f"Gemini client init failed (service running without API access): {e}")


def _keepalive_tick_seconds() -> float:
	if COOKIE_SERVICE_URL:
		candidates = [COOKIE_ACTIVITY_INTERVAL, 60.0]
		if COOKIE_KEEPALIVE_INTERVAL > 0:
			candidates.append(COOKIE_KEEPALIVE_INTERVAL)
		return max(15.0, min(candidates))
	return COOKIE_KEEPALIVE_INTERVAL


async def _cookie_keepalive_loop():
	"""周期巡检账号池：同步 Cookie Keeper、发送空闲活跃心跳或重建失效客户端。"""
	while True:
		interval = _keepalive_tick_seconds()
		if interval <= 0:
			return
		await asyncio.sleep(interval)
		pool = gemini_pool
		if pool is None:
			continue
		try:
			await pool.keepalive_once()
		except Exception as e:
			logger.warning("账号池保活异常：%s", e)


@asynccontextmanager
async def lifespan(app: FastAPI):
	"""Start Gemini client init in background; do not block FastAPI startup."""
	if TASK_CATCHUP_DB and API_KEY:
		get_task_session_store(TASK_CATCHUP_DB)
		logger.info("gemini_catchup enabled route=/v1/chat/completions max_fresh_replay_bytes=%d max_account_replay_bytes=%d",
			MAX_HTTP_FRESH_REPLAY_BYTES, MAX_REPLAY_BYTES)
	init_task = asyncio.create_task(_init_gemini_client_background()) if COOKIE_INIT_ON_STARTUP else None
	keepalive_task = asyncio.create_task(_cookie_keepalive_loop()) if (COOKIE_KEEPALIVE_INTERVAL > 0 or COOKIE_SERVICE_URL) else None
	try:
		yield
	finally:
		# Wait for background init to finish before cleaning up (or cancel if still running)
		if init_task is not None and not init_task.done():
			init_task.cancel()
			try:
				await init_task
			except asyncio.CancelledError:
				pass
		if keepalive_task is not None and not keepalive_task.done():
			keepalive_task.cancel()
			try:
				await keepalive_task
			except asyncio.CancelledError:
				pass
		global gemini_client, gemini_pool
		pool = gemini_pool
		gemini_pool = None
		gemini_client = None
		if pool is not None:
			try:
				await pool.close()
			except Exception as e:
				logger.warning(f"Failed to close Gemini cookie pool during shutdown: {e}")


app = FastAPI(title="Gemini API FastAPI Server", lifespan=lifespan)

# 管理面板集成（必须在 app 初始化之后，admin.py 依赖 main 模块的配置和 app 实例）
from admin import router as admin_router, setup_middleware
app.include_router(admin_router)
setup_middleware(app)

# 额外协议：OpenAI Responses / Anthropic Messages / Gemini 原生 generateContent
def _register_extra_protocols() -> None:
	from protocols import register_protocol_routes

	register_protocol_routes(app)


_register_extra_protocols()


def get_gemini_webapi_version() -> str:
	"""Return the installed gemini-webapi package version for runtime diagnostics."""
	try:
		return importlib.metadata.version("gemini-webapi")
	except importlib.metadata.PackageNotFoundError:
		return "unknown"


def get_cached_1psidts_path(psid: str) -> str:
	"""Return the cache path for a rotated 1PSIDTS value."""
	if not psid or not re.match("^[\\w\\-\\.]+$", psid):
		return ""
	base = (os.environ.get("GEMINI_COOKIE_PATH") or "").strip() or GEMINI_COOKIE_PATH
	return os.path.join(base, f".cached_1psidts_{psid}.txt")


def load_cached_1psidts(psid: str) -> str:
	"""Load a cached rotated 1PSIDTS value for the given 1PSID."""
	cached_file_path = get_cached_1psidts_path(psid)
	if not cached_file_path:
		return ""

	if os.path.exists(cached_file_path):
		try:
			content = Path(cached_file_path).read_text().strip()
			if content:
				return content
		except Exception as e:
			logger.warning(f"Error reading cache file {cached_file_path}: {e}")

	return ""


def get_cookie_value(cookies, name: str) -> str:
	"""Safely read a cookie value from an httpx cookie jar or mapping."""
	if not cookies:
		return ""

	for domain in (".google.com", ".googleusercontent.com", None):
		try:
			value = cookies.get(name, domain=domain) if domain is not None else cookies.get(name)
		except TypeError:
			value = cookies.get(name)
		except Exception:
			value = ""

		if value:
			return value

	return ""


# Add CORS middleware
app.add_middleware(
	CORSMiddleware,
	allow_origins=["*"],
	allow_credentials=True,
	allow_methods=["*"],
	allow_headers=["*"],
)

# Authentication credentials
SECURE_1PSID = os.environ.get("SECURE_1PSID", "")
SECURE_1PSIDTS = os.environ.get("SECURE_1PSIDTS", "")
GEMINI_PROXY = (os.environ.get("GEMINI_PROXY") or "").strip() or None
API_KEY = os.environ.get("API_KEY", "")
TASK_CATCHUP_DB = os.environ.get("TASK_CATCHUP_DB", "").strip()
TASK_CATCHUP_TTL_DAYS = max(0, int(_env_number("TASK_CATCHUP_TTL_DAYS", 7, int)))
TASK_CATCHUP_MAX_CONTEXT_TOKENS = max(0, int(_env_number("TASK_CATCHUP_MAX_CONTEXT_TOKENS", 0, int)))
POOL_SCHEDULING_STRATEGY = normalize_scheduling_strategy(os.getenv("POOL_SCHEDULING_STRATEGY", "expiry_first"))
POOL_5H_RESERVE_PCT = normalize_reserve_5h_pct(_env_number("POOL_5H_RESERVE_PCT", 3.0))
ENABLE_THINKING = os.environ.get("ENABLE_THINKING", "false").lower() == "true"
TEMPORARY_CHAT = os.environ.get("TEMPORARY_CHAT", "false").lower() == "true"
DISABLE_BUILTIN_MODELS = os.environ.get("DISABLE_BUILTIN_MODELS", "false").lower() == "true"
HYDROGEN_FREE_ONLY = os.environ.get("HYDROGEN_FREE_ONLY", "true").lower() == "true"
AUTO_DELETE_CHAT = os.environ.get("AUTO_DELETE_CHAT", "true").lower() == "true" and not TEMPORARY_CHAT
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")

# 多 Cookie 轮询调参：单账号并发上限（0=不限）、单次请求最多试几个号、失败冷却退避
COOKIE_MAX_CONCURRENCY = max(0, int(_env_number("COOKIE_MAX_CONCURRENCY", 0, int)))
COOKIE_MAX_RETRIES = max(0, int(_env_number("COOKIE_MAX_RETRIES", 0, int)))
COOKIE_COOLDOWN_BASE = max(1.0, float(_env_number("COOKIE_COOLDOWN_BASE", 15.0)))
COOKIE_COOLDOWN_MAX = max(COOKIE_COOLDOWN_BASE, float(_env_number("COOKIE_COOLDOWN_MAX", 300.0)))
# 上游多久不吐字判卡死（gemini_webapi 默认 120s）；全部账号冷却时最多等多久再回 503
COOKIE_STALL_TIMEOUT = float(_env_number("COOKIE_STALL_TIMEOUT", 60.0))
COOKIE_INIT_TIMEOUT = max(5.0, float(_env_number("COOKIE_INIT_TIMEOUT", 45.0)))
COOKIE_INIT_CONCURRENCY = max(0, int(_env_number("COOKIE_INIT_CONCURRENCY", 2)))
COOKIE_COOLDOWN_WAIT = float(_env_number("COOKIE_COOLDOWN_WAIT", 20.0))
STREAM_PREBUFFER_SECONDS = max(0.0, float(_env_number("STREAM_PREBUFFER_SECONDS", 12.0)))
STREAM_MAX_PREBUFFER_SECONDS = max(STREAM_PREBUFFER_SECONDS, float(_env_number("STREAM_MAX_PREBUFFER_SECONDS", 25.0)))
STREAM_KEEPALIVE_INTERVAL = max(1.0, float(_env_number("STREAM_KEEPALIVE_INTERVAL", 10.0)))
STREAM_RECOVERY_WINDOW = max(0.0, float(_env_number("STREAM_RECOVERY_WINDOW", 240.0)))
COOKIE_VALIDATE_ON_INIT = os.environ.get("COOKIE_VALIDATE_ON_INIT", "true").lower() == "true"
COOKIE_INIT_ON_STARTUP = os.environ.get("COOKIE_INIT_ON_STARTUP", "true").lower() == "true"
COOKIE_EAGER_INIT = os.environ.get("COOKIE_EAGER_INIT", "false").lower() == "true"
# 账号池保活巡检间隔（秒，0=关闭）。SDK 的轮换循环一旦失败就永久停摆，
# 空闲服务也不会自己续期，所以由服务端定期重建客户端。
COOKIE_KEEPALIVE_INTERVAL = max(0.0, float(_env_number("COOKIE_KEEPALIVE_INTERVAL", 600.0)))
# 独立 Cookie Keeper 服务（配置后网关关闭 SDK auto_refresh，改由独立服务保鲜并由网关补发活跃心跳）
COOKIE_SERVICE_URL = (os.environ.get("COOKIE_SERVICE_URL") or "").strip().rstrip("/")
COOKIE_SERVICE_TOKEN = (os.environ.get("COOKIE_SERVICE_TOKEN") or "").strip()
COOKIE_ACTIVITY_INTERVAL = max(15.0, float(_env_number("COOKIE_ACTIVITY_INTERVAL", 90.0)))
SECRET_FILE_PATH = os.path.join(os.path.dirname(__file__), "secrets", "proxy_secret")
GEMINI_COOKIE_PATH = os.path.join(os.path.dirname(__file__), "secrets")
SESSION_VALIDATION_PROMPT = "Reply with exactly OK."
GEM_ID = os.environ.get("GEM_ID", "")
AUTH_FAILURE_TEXT_PATTERNS = (
	"are you signed in",
	"sign in",
	"signed in",
	"log in",
	"logged in",
)

os.environ.setdefault("GEMINI_COOKIE_PATH", GEMINI_COOKIE_PATH)


def normalize_custom_model_specs(raw_config) -> List[Dict[str, Dict[str, str]]]:
	"""Normalize custom model config from dict/list YAML or JSON."""
	if not raw_config:
		return []

	if isinstance(raw_config, dict):
		raw_config = raw_config.get("models", [raw_config])

	if not isinstance(raw_config, list):
		raise ValueError("Custom model config must be a list or a dict containing a 'models' list")

	normalized_models = []
	for idx, item in enumerate(raw_config, start=1):
		if not isinstance(item, dict):
			raise ValueError(f"Custom model entry #{idx} must be a mapping")

		model_name = str(item.get("model_name", "")).strip()
		model_header = item.get("model_header")
		if not model_name:
			raise ValueError(f"Custom model entry #{idx} is missing model_name")
		if not isinstance(model_header, dict):
			raise ValueError(f"Custom model '{model_name}' must define model_header as a mapping")

		normalized_models.append(
			{
				"model_name": model_name,
				"model_header": {str(key): str(value) for key, value in model_header.items()},
			}
		)

	return normalized_models


def load_custom_models() -> Dict[str, Dict[str, Dict[str, str]]]:
	"""Load custom model overrides from file/env on demand."""
	registry = {}
	custom_models_file = os.environ.get("CUSTOM_MODELS_FILE", "").strip()
	custom_models = os.environ.get("CUSTOM_MODELS", "").strip()

	if custom_models_file:
		config_path = Path(custom_models_file)
		if not config_path.is_absolute():
			config_path = Path(__file__).parent / config_path
		if not config_path.exists():
			raise ValueError(f"CUSTOM_MODELS_FILE does not exist: {config_path}")
		file_config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
		for model in normalize_custom_model_specs(file_config):
			registry[model["model_name"].lower()] = model

	if custom_models:
		inline_config = yaml.safe_load(custom_models)
		for model in normalize_custom_model_specs(inline_config):
			registry[model["model_name"].lower()] = model

	return registry


def get_custom_model_registry() -> Dict[str, Dict[str, Dict[str, str]]]:
	"""Read the latest custom model config for each request."""
	return load_custom_models()


async def background_delete_chat(client: GeminiClient, cid: str):
	"""Deletes a chat conversation in the background to avoid blocking the main thread."""
	if not cid:
		return
	try:
		await client.delete_chat(cid)
	except Exception as e:
		logger.error(f"Failed to auto-delete chat {cid}: {e}")


def response_indicates_auth_failure(text: str) -> bool:
	"""Return True if the response text looks like a signed-out or degraded session."""
	normalized = (text or "").strip().lower()
	if not normalized:
		return True
	return any(pattern in normalized for pattern in AUTH_FAILURE_TEXT_PATTERNS)


async def fetch_readable_chat_response(client: GeminiClient, cid: str, retry_delays: List[int]) -> Optional[object]:
	"""Poll Gemini history until the chat becomes readable or retries are exhausted."""
	for attempt, delay in enumerate(retry_delays, start=1):
		try:
			if delay:
				await asyncio.sleep(delay)

			recovered = await client.fetch_latest_chat_response(cid)
			if recovered and getattr(recovered, "text", ""):
				return recovered
		except Exception as e:
			logger.exception(
				"Gemini history read failed for cid=%s on retry %s/%s after %ss delay: %s",
				cid,
				attempt,
				len(retry_delays),
				delay,
				e,
			)
			continue

	return None


def render_task_file_links(text: str, cid: str) -> str:
	"""把 [file-tag: 文件名] 替换成 Gemini 会话链接，用户在已登录的浏览器里手动导出。"""
	if not text or not cid:
		return text
	base = "https://gemini.google.com"
	conversation = cid[2:] if cid.startswith("c_") else cid
	authuser = (os.getenv("GEMINI_WEB_AUTHUSER") or "").strip()
	url = f"{base}/u/{authuser}/app/{conversation}" if authuser else f"{base}/app/{conversation}"

	def replace(match):
		name = (match.group(1) or "").strip()
		return f"[📎 {name}（在 Gemini 中打开并导出）]({url})"

	return re.sub(r"\[file-tag:\s*([^\]]+)\]", replace, text)


async def background_verify_chat_persistence(client: GeminiClient, cid: str, source: str):
	"""Best-effort verification that a returned cid is readable from Gemini history."""
	if not cid:
		return

	retry_delays = [1, 3, 8]
	recovered = await fetch_readable_chat_response(client, cid, retry_delays)
	if recovered:
		logger.debug(
			"Gemini history verification succeeded: source=%s cid=%s text_len=%s metadata=%s",
			source,
			cid,
			len(recovered.text),
			getattr(recovered, "metadata", None),
		)
		return

	logger.warning(
		"Gemini history verification exhausted retries for cid=%s source=%s",
		cid,
		source,
	)


async def validate_gemini_client_session(client: GeminiClient, source: str):
	"""Verify that an initialized client can create and read back a normal persistent Gemini chat."""
	validation_cid = None
	try:
		response = await client.generate_content(SESSION_VALIDATION_PROMPT, temporary=False)
		response_text = getattr(response, "text", "") or ""
		metadata = getattr(response, "metadata", None) or []
		validation_cid = metadata[0] if metadata else None

		if response_indicates_auth_failure(response_text):
			raise ValueError("validation probe returned signed-out or empty content")

		if not validation_cid:
			raise ValueError("validation probe returned no persistent chat metadata")

		recovered = await fetch_readable_chat_response(client, validation_cid, [1, 3, 8])
		if not recovered or response_indicates_auth_failure(getattr(recovered, "text", "") or ""):
			raise ValueError("validation probe chat was not readable from Gemini history")

		logger.info("Gemini session validation succeeded using %s credentials", source)
	finally:
		if validation_cid:
			try:
				await client.delete_chat(validation_cid)
			except Exception:
				logger.debug("Failed to delete Gemini validation chat %s", validation_cid)


def load_or_generate_secret() -> str:
	"""
	Load the signature secret from file, or generate a new one if not found.
	"""
	if os.path.exists(SECRET_FILE_PATH):
		try:
			with open(SECRET_FILE_PATH, "r") as f:
				secret = f.read().strip()
				if secret:
					logger.info(f"Loaded proxy secret from {SECRET_FILE_PATH}")
					return secret
		except Exception as e:
			logger.warning(f"Failed to read secret file, trying to generate a new one: {e}")

	# Generate new secret if not found or error occurred
	new_secret = secrets.token_hex(32)
	try:
		# Ensure directory exists
		os.makedirs(os.path.dirname(SECRET_FILE_PATH), exist_ok=True)
		with open(SECRET_FILE_PATH, "w") as f:
			f.write(new_secret)

		# Set restrictive permissions (user-only readable/writable)
		try:
			os.chmod(SECRET_FILE_PATH, 0o600)
		except Exception as e:
			logger.warning(f"Failed to set restrictive permissions on {SECRET_FILE_PATH}: {e}")

		logger.info(f"Generated new proxy secret and saved to {SECRET_FILE_PATH}")
		return new_secret
	except Exception as e:
		logger.error(f"Error writing secret file: {e}")
		# if unable to save, return an in-memory ephemeral secret instead of using API_KEY or SECURE_1PSID
		ephemeral_secret = secrets.token_urlsafe(32)
		logger.warning("Using an in-memory secret to proxy images for this session.")
		return ephemeral_secret


SIGNATURE_SECRET = load_or_generate_secret()

# Watermark removal constants
ASSETS_DIR = os.path.join(os.path.dirname(__file__), "assets")
ALPHA_MAP_CACHE = {}


def get_alpha_map(size: int) -> np.ndarray:
	"""Load and cache the alpha map from the background capture image."""
	if size in ALPHA_MAP_CACHE:
		return ALPHA_MAP_CACHE[size]

	bg_path = os.path.join(ASSETS_DIR, f"bg_{size}.png")
	if not os.path.exists(bg_path):
		logger.warning(f"Watermark asset not found: {bg_path}")
		return None

	try:
		with Image.open(bg_path) as img:
			img_data = np.array(img.convert("RGB"))
			alpha_map = np.max(img_data, axis=2) / 255.0
			ALPHA_MAP_CACHE[size] = alpha_map
			return alpha_map
	except Exception as e:
		logger.error(f"Error loading alpha map {size}: {e}")
		return None


def remove_gemini_watermark(image_bytes: bytes) -> bytes:
	"""Remove Gemini watermark using Reverse Alpha Blending."""
	try:
		with Image.open(io.BytesIO(image_bytes)) as img:
			width, height = img.size
			orig_format = img.format

			if width > 1024 and height > 1024:
				logo_size, margin = 96, 64
			else:
				logo_size, margin = 48, 32

			alpha_map = get_alpha_map(logo_size)
			if alpha_map is None:
				return image_bytes

			x = width - margin - logo_size
			y = height - margin - logo_size
			if x < 0 or y < 0:
				logger.warning(f"Image too small for watermark removal: {width}x{height}")
				return image_bytes

			# Reverse Alpha Blending: original = (watermarked - α × 255) / (1 - α)
			img_array = np.array(img.convert("RGB")).astype(np.float64)
			roi = img_array[y : y + logo_size, x : x + logo_size].copy()

			alpha = np.clip(alpha_map, 0.002, 0.99)
			alpha_expanded = np.expand_dims(alpha, axis=2)
			cleaned_roi = (roi - alpha_expanded * 255.0) / (1.0 - alpha_expanded)
			cleaned_roi = np.clip(np.round(cleaned_roi), 0, 255).astype(np.uint8)

			img_array_uint8 = np.array(img.convert("RGB"))
			img_array_uint8[y : y + logo_size, x : x + logo_size] = cleaned_roi

			out_io = io.BytesIO()
			save_format = orig_format or "PNG"
			if save_format.upper() == "JPEG":
				Image.fromarray(img_array_uint8).save(out_io, format="JPEG", quality=95)
			else:
				Image.fromarray(img_array_uint8).save(out_io, format=save_format)
			return out_io.getvalue()

	except Exception as e:
		logger.error(f"Error removing watermark: {e}")
		return image_bytes


if not SECURE_1PSID or not SECURE_1PSIDTS:
	logger.warning("Gemini credentials are missing; set SECURE_1PSID and SECURE_1PSIDTS before serving requests.")
else:
	logger.info(
		"Startup config: thinking=%s temporary_chat=%s auto_delete_chat=%s public_base_url=%s gemini_webapi=%s",
		ENABLE_THINKING,
		TEMPORARY_CHAT,
		AUTO_DELETE_CHAT,
		bool(PUBLIC_BASE_URL),
		get_gemini_webapi_version(),
	)
	if not re.match("^[\\w\\-\\.]+$", SECURE_1PSID):
		logger.warning(
			"SECURE_1PSID contains characters outside the safe cache filename pattern. This may be valid for auth, but cached 1PSIDTS lookup will fall back to the env value."
		)

if not API_KEY:
	logger.info("API key authentication is disabled.")
else:
	logger.info("API key authentication is enabled.")


def correct_markdown(md_text: str) -> str:
	"""
	修正Markdown文本，移除Google搜索链接包装器，并根据显示文本简化目标URL。
	"""

	def simplify_link_target(text_content: str) -> str:
		match_colon_num = re.match(r"([^:]+:\d+)", text_content)
		if match_colon_num:
			return match_colon_num.group(1)
		return text_content

	def replacer(match: re.Match) -> str:
		outer_open_paren = match.group(1)
		display_text = match.group(2)
		if display_text.lower() == "invalid url":
			return match[0]

		new_target_url = simplify_link_target(display_text)
		new_link_segment = f"[`{display_text}`]({new_target_url})"

		if outer_open_paren:
			return f"{outer_open_paren}{new_link_segment})"
		else:
			return new_link_segment

	pattern = r"(\()?\[`([^`]+?)`\]\((https://www.google.com/search\?q=)(.*?)(?<!\\)\)\)*(\))?"

	fixed_google_links = re.sub(pattern, replacer, md_text)
	# fix wrapped markdownlink
	pattern = r"`(\[[^\]]+\]\([^\)]+\))`"
	return re.sub(pattern, lambda match: match[0] if "invalid url" in match[0].lower() else match[1], fixed_google_links)


# Pydantic models for API requests and responses
class ContentItem(BaseModel):
	model_config = ConfigDict(extra="allow")

	type: str
	text: Optional[str] = None
	image_url: Optional[Dict[str, str]] = None
	file: Optional[Dict[str, Any]] = None
	input_file: Optional[Dict[str, Any]] = None
	document: Optional[Dict[str, Any]] = None
	input_audio: Optional[Dict[str, Any]] = None


class Message(BaseModel):
	model_config = ConfigDict(extra="allow")

	role: str
	content: Union[str, List[ContentItem], None] = None
	name: Optional[str] = None
	# tools 回放用：assistant 的调用记录、tool 角色对应的调用 id
	tool_calls: Optional[List[Dict[str, Any]]] = None
	tool_call_id: Optional[str] = None


class ChatCompletionRequest(BaseModel):
	model_config = ConfigDict(extra="allow")

	model: str
	messages: List[Message]
	temperature: Optional[float] = 0.7
	top_p: Optional[float] = 1.0
	n: Optional[int] = 1
	stream: Optional[bool] = False
	max_tokens: Optional[int] = None
	presence_penalty: Optional[float] = 0
	frequency_penalty: Optional[float] = 0
	user: Optional[str] = None
	# OpenAI tools / function calling（提示词模拟，见 gemini_tools.py）
	tools: Optional[List[Dict[str, Any]]] = None
	tool_choice: Optional[Union[str, Dict[str, Any]]] = None
	parallel_tool_calls: Optional[bool] = None
	# 思考档走 OpenAI 规范字段 reasoning_effort（low / medium / high），
	# 另外兼容几个常见写法，免得客户端要改代码。
	reasoning_effort: Optional[str] = None
	thinking_effort: Optional[str] = None
	think_effort: Optional[str] = None


class Choice(BaseModel):
	index: int
	message: Message
	finish_reason: str


class Usage(BaseModel):
	prompt_tokens: int
	completion_tokens: int
	total_tokens: int


class ChatCompletionResponse(BaseModel):
	id: str
	object: str = "chat.completion"
	created: int
	model: str
	choices: List[Choice]
	usage: Usage


class ModelData(BaseModel):
	id: str
	object: str = "model"
	created: int
	owned_by: str = "google"


class ModelList(BaseModel):
	object: str = "list"
	data: List[ModelData]


# Authentication dependency
async def verify_api_key(authorization: str = Header(None)):
	"""
	Verify the API key extracted from the Authorization header.
	Also accepts valid admin session tokens for the quick test chat.
	"""
	if not API_KEY:
		# If API_KEY is not set in environment, skip validation (for development)
		return

	if not authorization:
		raise HTTPException(status_code=401, detail="Missing Authorization header")

	# Accept valid admin session tokens (for admin panel quick test)
	if authorization.startswith("Bearer "):
		token = authorization[7:]
		from admin import _admin_sessions, _clean_expired_sessions
		_clean_expired_sessions()
		if token in _admin_sessions:
			return

	try:
		scheme, token = authorization.split()
		if scheme.lower() != "bearer":
			raise HTTPException(
				status_code=401,
				detail="Invalid authentication scheme. Use Bearer token",
			)

		if token != API_KEY:
			raise HTTPException(status_code=401, detail="Invalid API key")
	except ValueError:
		raise HTTPException(
			status_code=401,
			detail="Invalid authorization format. Use 'Bearer YOUR_API_KEY'",
		)

	return token


# Simple error handler middleware
@app.middleware("http")
async def attach_request_id(request: Request, call_next):
	"""给每个请求挂一个 id：写入日志，并回在 X-Request-Id 头里。

	没有它的话，多账号轮询 + 换号重试会让一次调用在日志里散成互不相干的几行。
	客户端自己带了 x-request-id 就沿用，方便和服务端日志对齐。
	"""
	request_id = (request.headers.get("x-request-id") or "").strip() or uuid.uuid4().hex[:12]
	token = REQUEST_ID.set(request_id)
	try:
		response = await call_next(request)
	except Exception:
		REQUEST_ID.reset(token)
		raise
	response.headers["X-Request-Id"] = request_id
	REQUEST_ID.reset(token)
	return response


@app.middleware("http")
async def error_handling(request: Request, call_next):
	"""
	Global middleware to catch unhandled exceptions, log the error,
	and return a standardized HTTP 500 response.
	"""
	try:
		return await call_next(request)
	except Exception:
		logger.exception("Request failed")
		return JSONResponse(
			status_code=500,
			content={
				"error": {
					"message": "Internal server error",
					"type": "internal_server_error",
				}
			},
		)


# Get list of available models
@app.get("/v1/models")
async def list_models():
	"""返回内置模型目录（含 Gemini 4 系列）与自定义模型。

	只列路由名；思考档由请求里的 reasoning_effort（low/medium/high）决定。
	"""
	now = int(datetime.now(tz=timezone.utc).timestamp())
	data = []
	seen = set()

	def add(model_id: str):
		key = model_id.lower()
		if key in seen:
			return
		seen.add(key)
		data.append(
			{
				"id": model_id,
				"object": "model",
				"created": now,
				"owned_by": "google-gemini-web",
			}
		)

	for custom_model in get_custom_model_registry().values():
		add(custom_model["model_name"])

	# 禁用内置模型时，仅返回自定义模型
	if not DISABLE_BUILTIN_MODELS:
		# 只暴露路由名，思考档交给 reasoning_effort 参数
		for spec in BUILTIN_MODELS.values():
			if spec.retired:
				continue
			add(spec.name)

	return {"object": "list", "data": data}


def resolve_model_spec(requested_model: str) -> Optional[ModelSpec]:
	"""把请求里的模型名解析成模型规格（自定义模型优先，其次内置目录）。

	认不出确切名字时按关键词兜底（flash/hydrogen → 4 Hydrogen，neon → 4 Neon，pro/carbon → 4 Carbon），
	保证老客户端写的 ``gemini-3.0-flash`` 这类名字也不会整条链路 500。
	"""
	name = normalize_model_name(requested_model)
	if not name:
		return None

	custom_model_registry = get_custom_model_registry()
	for key, custom_model in custom_model_registry.items():
		if key != name:
			# 只接受「自定义名 + 合法档位后缀」，避免 gemini-3.5-flash 误吃掉 -lite
			suffix = name[len(key) :] if name.startswith(key) else None
			if not suffix or suffix not in TIER_SUFFIXES:
				continue
		header_value = custom_model["model_header"].get(MODEL_HEADER_KEY, "")
		spec = parse_header_spec(header_value, custom_model["model_name"])
		if spec is not None:
			# 自定义模型名带档位后缀时，用后缀覆盖思考档
			tier = _tier_from_name(name, key)
			if tier:
				spec = spec.with_tier(tier, "")
			if name.endswith("-task"):
				# 自定义模型走 parse_header_spec 时拿不到 feature，名字以 -task 结尾就补上
				spec = spec.with_feature(FEATURE_TASK)
			return spec

	return resolve_builtin(name) or fuzzy_builtin(name)


def _tier_from_name(full_name: str, base_name: str) -> int:
	"""从 ``<base>-thinking-medium`` 这类名字里取思考档。"""
	if not full_name.startswith(base_name):
		return 0
	return TIER_SUFFIXES.get(full_name[len(base_name) :], 0)


def _supports_extended_thinking(client) -> bool:
	"""gemini-webapi 2.1+ 才有 extended_thinking 参数；2.0.0 只认模型头，交给改写层处理。"""
	import inspect

	try:
		params = inspect.signature(client.generate_content).parameters
	except (TypeError, ValueError):
		return False
	return "extended_thinking" in params


def get_effective_model_debug_info(spec: ModelSpec) -> Dict[str, str]:
	"""请求日志用：解析出来的模型名与线上选择参数。"""
	return {
		"model_name": spec.name,
		"hex_id": spec.hex_id,
		"mode": spec.mode,
		"think": spec.think_wire,
		"capacity": spec.capacity,
	}


# Prepare conversation history from OpenAI messages format
def prepare_conversation(
	messages: List[Message],
	skip_system: bool = False,
	tools: Optional[List[Dict[str, Any]]] = None,
	tool_choice: Optional[Union[str, Dict[str, Any]]] = None,
) -> tuple:
	"""
	Convert a list of OpenAI-formatted message objects into a
	flat string conversation format suitable for the Gemini API.
	Also extracts and saves base64 images to temporary files.

	Args:
		skip_system: 当启用 Gemini Gem 时传 True，跳过 system 消息拼接，
			避免与 Gem 的 system prompt 重复冲突。
		tools / tool_choice: OpenAI tools 定义；Gemini 网页端没有协议层工具调用，
			这里把定义拼成指令让模型吐 ```tool_call``` 围栏（见 gemini_tools.py）。

	Returns:
		A tuple containing the constructed conversation string and a list of paths to temporary image files.
	"""
	parts: List[str] = []
	temp_files: List[str] = []

	# 工具契约的长度、措辞和末尾锚点见 gemini_tools.build_tools_instruction；
	# 它的**位置**同样决定成败：
	#   - 拼成一段无角色的文本放最前 -> 模型称"工具只是提示词里的文本示例"，拒绝调用；
	#   - 作为第二条独立 system 消息 -> 仍然拒绝；
	#   - 并入首条 system 消息 -> 立刻按契约发工具调用。
	# Gemini 网页端只保留一条 system instruction，契约落在它之外就是普通文本。
	tools_top, tools_bottom = build_tools_instruction(tools, tool_choice)
	# skip_system（启用 Gem）时不新建 system 消息，否则会和 Gem 自带 prompt 打架
	contract = "" if skip_system else tools_top
	contract_placed = False

	for msg in messages:
		# 启用 Gem 时跳过 system 消息（Gem 本身就是 system prompt 通道）
		if skip_system and msg.role == "system":
			continue
		if isinstance(msg.content, list):
			logger.info("Message content types: %s", [(item.type, sorted((item.model_extra or {}).keys())) for item in msg.content])
		if getattr(msg, "model_extra", None):
			logger.info("Message extra keys: %s", {key: type(value).__name__ for key, value in msg.model_extra.items()})

		# tool 角色：工具执行结果回放，给模型一个清爽的成功/失败信号
		if msg.role == "tool":
			parts.append(format_tool_result(msg.name or "", _content_to_text(msg.content)))
			continue

		text, images = _message_content_to_text(msg.content, temp_files)
		temp_files.extend(images)

		if msg.role == "system":
			if contract and not contract_placed:
				# 契约并入首条 system 消息，客户端自己的提示保持原样跟在后面
				merged = f"{contract}\n\n{text}" if text else contract
				parts.append(f"System: {merged}")
				contract_placed = True
			else:
				parts.append(f"System: {text}")
		elif msg.role == "assistant":
			block = f"Assistant: {text}"
			# assistant 的调用记录渲染回围栏，让模型看到自己调过什么
			fences = _tool_calls_to_fences(msg.tool_calls)
			if fences:
				block += "\n" + fences
			parts.append(block)
		else:
			parts.append(f"Human: {text}")

	if contract and not contract_placed:
		# 客户端没给 system 消息：自己造首条，契约仍是 prompt 的第一块
		parts.insert(0, f"System: {contract}")
	elif tools_top and skip_system:
		# Gem 模式维持原样：契约作为无角色文本放最前
		parts.insert(0, tools_top)

	if tools_bottom:
		parts.append(tools_bottom)

	conversation = "\n\n".join(part for part in parts if part)

	# Add a final prompt for the assistant to respond to
	if conversation:
		conversation += "\n\n"
	conversation += "Assistant: "

	return conversation, temp_files


def _content_to_text(content: Union[str, List[ContentItem], None]) -> str:
	"""把 OpenAI content（字符串或内容数组）压成纯文本，忽略图片部分。"""
	if content is None:
		return ""
	if isinstance(content, str):
		return content
	bits = []
	for item in content:
		if item.type == "text" and item.text:
			bits.append(item.text)
	return "\n".join(bits)


def _data_url_suffix(header: str, filename: str = "", default: str = ".bin") -> str:
	"""从 data URL 的完整 MIME 类型推导后缀，必要时回退到原文件名。"""
	mime_type = header[5:].split(";", 1)[0].strip().lower() if header.lower().startswith("data:") else ""
	return mimetypes.guess_extension(mime_type) or Path(filename).suffix or default


def _message_content_to_text(content: Union[str, List[ContentItem], None], temp_files: List[str]) -> tuple:
	"""文本 + 图片分开处理：文本进 prompt，base64 图片落成临时文件交给上游上传。"""
	if content is None:
		return "", []
	if isinstance(content, str):
		return content, []

	text_bits: List[str] = []
	images: List[str] = []
	for item in content:
		if item.type == "text":
			text_bits.append(item.text or "")
		elif item.type == "image_url" and item.image_url:
			image_url = item.image_url.get("url", "")
			if image_url.startswith("data:") and "," in image_url:
				try:
					header, payload = image_url.split(",", 1)
					suffix = _data_url_suffix(header, default=".png")
					image_data = base64.b64decode(payload)
					with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
						tmp.write(image_data)
						images.append(tmp.name)
					if not header.startswith("data:image/"):
						text_bits.append(f"[附件：{item.image_url.get('filename') or 'attachment'}]")
				except Exception as e:
					logger.error(f"Error processing base64 image: {str(e)}")
		elif item.type == "input_audio" and item.input_audio:
			# OpenAI 音频块是裸 base64 + format；补成临时音频文件走同一条上游上传通道。
			blob = item.input_audio or {}
			fmt = re.sub(r"[^a-z0-9]", "", str(blob.get("format") or "wav").lower()) or "wav"
			name = str(blob.get("filename") or f"audio.{fmt}")
			payload = blob.get("data") or ""
			if isinstance(payload, str) and payload.strip():
				try:
					encoded = re.sub(r"\s+", "", payload)
					with tempfile.NamedTemporaryFile(delete=False, suffix=f".{fmt}") as tmp:
						tmp.write(base64.b64decode(encoded + "=" * (-len(encoded) % 4)))
						images.append(tmp.name)
					text_bits.append(f"[附件：{name}]")
				except Exception as e:
					logger.error(f"Error processing input_audio attachment: {str(e)}")
			else:
				text_bits.append(f"[附件：{name}（客户端未传音频内容）]")
		elif item.type in ("file", "input_file", "document"):
			# OpenAI / 客户端常见的文件内容块：{"type":"file","file":{"filename","file_data"}}
			blob = item.file or item.input_file or item.document or {}
			name = str(blob.get("filename") or blob.get("name") or "attachment")
			data_url = blob.get("file_data") or blob.get("data") or blob.get("content") or ""
			if isinstance(data_url, str) and data_url.startswith("data:") and "," in data_url:
				try:
					header, payload = data_url.split(",", 1)
					suffix = _data_url_suffix(header, name)
					with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
						tmp.write(base64.b64decode(payload))
						images.append(tmp.name)
					text_bits.append(f"[附件：{name}]")
				except Exception as e:
					logger.error(f"Error processing file attachment: {str(e)}")
			else:
				text_bits.append(f"[附件：{name}（客户端未传文件内容，仅文件名）]")
	return "\n".join(text_bits), images


def _tool_calls_to_fences(tool_calls: Optional[List[Dict[str, Any]]]) -> str:
	"""把 assistant 的历史 tool_calls 渲染成 ```tool_call``` 围栏文本。"""
	if not tool_calls:
		return ""
	fences = []
	for call in tool_calls:
		if not isinstance(call, dict):
			continue
		function = call.get("function") if isinstance(call.get("function"), dict) else {}
		name = (function.get("name") or "").strip()
		if not name:
			continue
		arguments = function.get("arguments") or "{}"
		fences.append(f'{TOOL_FENCE_OPEN}\n{{"name": "{name}", "arguments": {arguments}}}\n{TOOL_FENCE_CLOSE}')
	return "\n".join(fences)


async def _iter_stream_with_heartbeat(stream, interval: float = 15.0):
	"""给长时间没有输出的上游流补 SSE 心跳，避免客户端/反代把连接判超时。"""
	iterator = stream.__aiter__()
	while True:
		try:
			yield await asyncio.wait_for(iterator.__anext__(), timeout=interval)
		except StopAsyncIteration:
			return
		except asyncio.TimeoutError:
			yield None


def build_keeper_client():
	if not COOKIE_SERVICE_URL:
		return None
	from cookie_keeper_client import CookieKeeperClient

	cookie_dir = (os.environ.get("GEMINI_COOKIE_PATH") or "").strip() or GEMINI_COOKIE_PATH
	fallback_path = os.path.join(cookie_dir, ".keeper_fallback.json")
	return CookieKeeperClient(
		COOKIE_SERVICE_URL,
		token=COOKIE_SERVICE_TOKEN or API_KEY,
		fallback_file=fallback_path,
	)


async def push_cookie_to_keeper(
	*,
	psid: str,
	psidts: str,
	extras: Optional[Dict[str, str]] = None,
	label: str = "",
	validate_login: bool = False,
) -> Optional[bool]:
	pool = gemini_pool
	client = getattr(pool, "keeper_client", None) if pool is not None else None
	if client is None:
		client = build_keeper_client()
	if client is None:
		return None
	return await client.push_cookie(
		psid=psid,
		psidts=psidts,
		extras=extras,
		label=label,
		validate_login=validate_login,
	)


def _recent_pool_sessions_30m() -> Dict[str, int]:
	"""统计近 30 分钟内各账号新绑定的活跃会话数，供池选号平滑分流。"""
	if not TASK_CATCHUP_DB:
		return {}
	try:
		from task_session_store import TaskSessionStore
		return TaskSessionStore(TASK_CATCHUP_DB).recent_account_session_counts(1800.0)
	except Exception:
		return {}


async def get_gemini_pool() -> CookiePool:
	"""懒初始化多 Cookie 轮询池（首次用到才解析配置）。"""
	global gemini_pool
	if gemini_pool is not None:
		return gemini_pool

	async with gemini_pool_lock:
		if gemini_pool is not None:
			return gemini_pool

		keeper_client = build_keeper_client()
		entries: List[CookieEntry] = []
		keeper_accounts: List[Any] = []
		if keeper_client is not None:
			keeper_accounts = await keeper_client.fetch_accounts(include_standby=True)
			if keeper_accounts:
				entries = [CookieEntry(acc.psid, acc.psidts, acc.label) for acc in keeper_accounts]

		if not entries:
			# 传运行时变量而不是只读 os.environ：管理面板保存 Cookie 后能立刻生效
			entries = load_cookie_entries(single=(SECURE_1PSID, SECURE_1PSIDTS))

		if not entries:
			raise HTTPException(
				status_code=500,
				detail="Missing SECURE_1PSID/SECURE_1PSIDTS. 单账号填这两个，多账号用 GEMINI_COOKIES 或 COOKIES_FILE。",
			)

		pool = CookiePool(
			entries,
			client_factory=CatchupGeminiClient if TASK_CATCHUP_DB and API_KEY else None,
			install_shim=install_wire_shim,
			validator=validate_gemini_client_session if COOKIE_VALIDATE_ON_INIT else None,
			psidts_cache=load_cached_1psidts,
			extra_cookies=load_extra_cookies(),
			keeper_client=keeper_client,
			activity_interval=COOKIE_ACTIVITY_INTERVAL,
			proxy=GEMINI_PROXY,
			max_concurrency=COOKIE_MAX_CONCURRENCY,
			cooldown_base=COOKIE_COOLDOWN_BASE,
			cooldown_max=COOKIE_COOLDOWN_MAX,
			init_timeout=COOKIE_INIT_TIMEOUT,
			init_concurrency=COOKIE_INIT_CONCURRENCY,
			stall_timeout=COOKIE_STALL_TIMEOUT,
			cooldown_wait=COOKIE_COOLDOWN_WAIT,
			reserve_5h_pct=POOL_5H_RESERVE_PCT,
			scheduling_strategy=POOL_SCHEDULING_STRATEGY,
			recent_sessions_provider=_recent_pool_sessions_30m,
		)
		if keeper_client is not None:
			by_psid = {acc.psid: acc for acc in keeper_accounts}
			for slot in pool.slots:
				acc = by_psid.get(slot.entry.psid)
				if acc is None:
					continue
				slot.apply_keeper_account(acc)
				if acc.standby:
					slot.keeper_excluded = True
					slot.last_error = "账号在 Cookie Keeper 中已设为 standby 或已移除"
			await pool.sync_from_keeper()
		gemini_pool = pool
		logger.info(
			"Cookie 池已装载 %s 个账号（模式=%s）：%s",
			len(entries),
			f"CookieKeeper({COOKIE_SERVICE_URL})" if keeper_client is not None else "本地自管",
			", ".join(entry.name for entry in entries),
		)
		return gemini_pool


def model_requires_paid(spec: Optional[ModelSpec]) -> bool:
	"""这个模型是否必须付费账号：Neon/Carbon 仍需付费档；4 Hydrogen Task 免费号也已支持。"""
	from gemini_models import model_requires_paid as _model_requires_paid
	return _model_requires_paid(spec)


def model_requires_free(spec: Optional[ModelSpec]) -> bool:
	"""4 Hydrogen 普通问答是否限制只发免费号（默认开启，由 HYDROGEN_FREE_ONLY 控制）。"""
	from gemini_models import model_requires_free as _model_requires_free
	return _model_requires_free(spec, hydrogen_free_only=HYDROGEN_FREE_ONLY)


async def acquire_lease(
	pool: CookiePool,
	tried: Optional[set] = None,
	requires_paid: bool = False,
	requires_free: bool = False,
	quota_bucket: Optional[str] = None,
) -> CookieLease:
	"""从池里借一个账号；池子彻底没号时回 503，让客户端稍后重试。"""
	try:
		acquire_kwargs: Dict[str, Any] = {"exclude": tried, "requires_paid": requires_paid}
		if requires_free:
			acquire_kwargs["requires_free"] = True
		if quota_bucket and getattr(pool, "supports_quota_bucket", False):
			acquire_kwargs["quota_bucket"] = quota_bucket
		return await pool.acquire(**acquire_kwargs)
	except CookiePoolUnavailable as e:
		raise HTTPException(status_code=503, detail=f"Gemini 账号全部不可用：{e}")


async def _generate_task_for_client(client, prompt: str, model_spec: ModelSpec, *, files: Any = None, gem: str = ""):
	from pa_task_client import generate_task

	return await generate_task(
		client,
		prompt,
		model_hash=model_spec.hex_id,
		mode=model_spec.mode,
		think=model_spec.think_wire,
		gem=gem,
		files=files,
	)


async def generate_with_cookie_pool(pool: CookiePool, conversation: str, gen_kwargs: Dict[str, Any], model_spec: ModelSpec) -> tuple:
	"""非流式生成：借账号 → 失败换号重试 → 返回 (response, client)。"""
	budget = COOKIE_MAX_RETRIES or pool.retry_budget
	attempts = max(1, min(budget, pool.retry_budget))
	tried: set = set()
	last_error: Optional[BaseException] = None

	for attempt in range(1, attempts + 1):
		lease = await acquire_lease(
			pool,
			tried,
			requires_paid=model_requires_paid(model_spec),
			requires_free=model_requires_free(model_spec),
			quota_bucket=quota_bucket_for_spec(model_spec),
		)
		tried.add(lease.psid)
		try:
			if model_spec.feature == FEATURE_TASK:
				with active_model_spec(model_spec):
					response = await _generate_task_for_client(
						lease.client,
						conversation,
						model_spec,
						files=gen_kwargs.get("files"),
						gem=gen_kwargs.get("gem", ""),
					)
			else:
				if model_spec.feature:
					await ensure_task_ready(lease.client)
				with active_model_spec(model_spec):
					response = await lease.client.generate_content(conversation, **gen_kwargs)
			lease.succeed()
			return response, lease.client
		except Exception as e:
			last_error = e
			lease.fail(e)
			# PA 已在同一账号内部完成一次提交前补偿。Task 的普通
			# 失败不能再走通用换号循环，否则未知送达会重复执行/上传；
			# 只有明确额度耗尽才安全换号。
			if model_spec.feature == FEATURE_TASK and not is_quota_exhausted_error(e):
				logger.warning("Task 生成失败，保留原账号结果，不换号重投：%s", e)
				break
			logger.warning(
				"账号 %s 生成失败（%s/%s），换号重试：%s",
				lease.label,
				attempt,
				attempts,
				e,
			)
		finally:
			lease.release()

	if last_error is not None:
		raise last_error
	raise RuntimeError("cookie pool exhausted without response")


import contextvars
_QUOTA_EXISTING_EMAIL: contextvars.ContextVar[str] = contextvars.ContextVar("_QUOTA_EXISTING_EMAIL", default="")
_QUOTA_REUSE_SLOT: contextvars.ContextVar[Any] = contextvars.ContextVar("_QUOTA_REUSE_SLOT", default=None)
LAST_QUOTA: Optional[Dict[str, Any]] = None


async def fetch_account_email(client) -> str:
	"""从 Gemini 网页引导页里抠出登录账号邮箱（优先复用 Task 首页缓存，拿不到再抓并顺手回种缓存）。"""
	session = getattr(client, "client", None)
	try:
		import pa_task_client
		cached = pa_task_client.get_cached_bootstrap(session)
		if cached and cached.get("email"):
			return str(cached["email"]).strip()
	except Exception:
		pass
	try:
		response = await session.get("https://gemini.google.com/app")
		text = (getattr(response, "text", "") or "")
	except Exception:
		return ""
	try:
		import pa_task_client
		pa_task_client.seed_page_bootstrap(session, text)
	except Exception:
		pass
	return extract_email_from_html(text)


async def _fetch_quota_from_client(client: Any, *, existing_email: str = "") -> Optional[Dict[str, Any]]:
	from cookie_pool import mask_email, quota_view

	view: Dict[str, Any] = {}
	for method_name in ("_fetch_usage_info", "_fetch_quota"):
		method = getattr(client, method_name, None)
		if method is None:
			continue
		try:
			await asyncio.wait_for(method(), timeout=15.0)
		except Exception:
			pass
		view = quota_view(client) or {}
		if view.get("windows") or view.get("buckets"):
			break
	if not view:
		view = quota_view(client) or {}
	if not existing_email:
		try:
			email = await asyncio.wait_for(fetch_account_email(client), timeout=10.0)
		except Exception:
			email = ""
		if email:
			view["email"] = email
			view["email_masked"] = mask_email(email)
	return view or None


async def _fetch_quota_for_credentials(
	psid: str,
	psidts: str,
	slot_extras: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, Any]]:
	if not psid or not psidts:
		return None

	from cookie_pool import apply_extra_cookies, load_extra_cookies

	drop_sdk_cookie_cache(psid)
	reuse_target = _QUOTA_REUSE_SLOT.get()
	reuse_pool = reuse_target[0] if reuse_target else None
	reuse_slot = reuse_target[1] if reuse_target else None
	keep_client = False
	client = GeminiClient(psid, psidts, proxy=GEMINI_PROXY)
	try:
		extras = load_extra_cookies()
		if slot_extras:
			extras.update(slot_extras)
		if extras:
			apply_extra_cookies(client, extras)
		use_auto_refresh = bool(reuse_pool is not None and getattr(reuse_pool, "keeper_client", None) is None)
		req_timeout = (
			max(float(getattr(reuse_pool, "init_timeout", 45.0)), float(getattr(reuse_pool, "stall_timeout", 45.0)) * 3.0, 180.0)
			if reuse_pool is not None else 30.0
		)
		await asyncio.wait_for(
			client.init(timeout=req_timeout, auto_close=False, auto_refresh=use_auto_refresh),
			timeout=COOKIE_INIT_TIMEOUT,
		)
		view = await _fetch_quota_from_client(client, existing_email=_QUOTA_EXISTING_EMAIL.get())
		if (
			reuse_pool is not None
			and reuse_slot is not None
			and reuse_slot.client is None
			and reuse_slot.available()
			and getattr(getattr(client, "account_status", None), "name", None) != "UNAUTHENTICATED"
		):
			if getattr(reuse_pool, "install_shim", None) is not None:
				reuse_pool.install_shim(client)
			if hasattr(reuse_pool, "_apply_stall_budget"):
				reuse_pool._apply_stall_budget(client)
			reuse_slot.client = client
			reuse_slot.auth_failed = False
			reuse_slot.last_activity_at = time.time()
			reuse_slot.last_quota_sync_at = reuse_slot.last_activity_at
			keep_client = True
		return view
	except Exception as e:
		logger.warning("拉取账号额度失败：%s", e)
		return None
	finally:
		if not keep_client:
			try:
				await client.close()
			except Exception:
				pass


async def fetch_all_slot_quotas(pool: Optional[CookiePool]) -> int:
	"""拉取各账号额度、套餐档位与真实邮箱：在线号委托 QuotaTracker，冷号经 InitGate 排队。"""
	global LAST_QUOTA
	if pool is None or not getattr(pool, "slots", None):
		return 0
	ok_count = 0
	keeper = getattr(pool, "keeper_client", None)
	active_slots = [
		s for s in list(pool.slots)
		if (s.is_probe_eligible() if hasattr(s, "is_probe_eligible")
			else (not getattr(s, "keeper_excluded", False) and getattr(s, "keeper_status", "active") not in ("auth_failed", "restricted")))
	]
	if not active_slots:
		return 0
	from cookie_pool import InitGate, mask_email

	gate = getattr(pool, "init_gate", None) or InitGate(COOKIE_INIT_CONCURRENCY or 2)
	tracker = getattr(pool, "quota_tracker", None)

	async def _fetch_slot(slot):
		client = slot.client
		if (
			client is not None
			and getattr(getattr(client, "account_status", None), "name", None) != "UNAUTHENTICATED"
			and (hasattr(client, "_fetch_usage_info") or hasattr(client, "_fetch_quota"))
		):
			view = await tracker.refresh_slot(slot, client) if tracker is not None else await _fetch_quota_from_client(client, existing_email=slot.email or "")
			if view is not None and not slot.email:
				try:
					email = await asyncio.wait_for(fetch_account_email(client), timeout=10.0)
				except Exception:
					email = ""
				if email:
					view["email"] = email
					view["email_masked"] = mask_email(email)
			return view
		async with gate.acquire():
			token = _QUOTA_EXISTING_EMAIL.set(slot.email or "")
			reuse_token = _QUOTA_REUSE_SLOT.set((pool, slot) if slot.available() else None)
			try:
				return await _fetch_quota_for_credentials(
					slot.entry.psid,
					slot.entry.psidts,
					dict(slot.extras or {}),
				)
			finally:
				_QUOTA_REUSE_SLOT.reset(reuse_token)
				_QUOTA_EXISTING_EMAIL.reset(token)

	views = await asyncio.gather(*[_fetch_slot(s) for s in active_slots], return_exceptions=True)
	now = time.time()
	for slot, view in zip(active_slots, views):
		if isinstance(view, BaseException) or not view:
			continue
		ok_count += 1
		slot.quota_cache = view
		slot.last_quota_sync_at = now
		LAST_QUOTA = view
		if tracker is not None:
			tracker.schedule_reset_refresh(slot, now=now)
			tracker.enforce_5h_reserve(slot, now=now)
		tier_label = str(view.get("tier") or "").strip()
		if tier_label:
			slot.tier_label = tier_label
			low = tier_label.lower()
			if "ultra" in low or "pro" in low:
				slot.tier = "paid"
			elif "free" in low:
				slot.tier = "free"
			if keeper is not None:
				await keeper.set_tier(slot.entry.psid, tier_label)
		email = str(view.get("email") or "").strip()
		if email:
			slot.email = email
			if keeper is not None:
				await keeper.set_email(slot.entry.psid, email)
	return ok_count


async def fetch_live_quota() -> Optional[Dict[str, Any]]:
	"""用临时客户端拉一次账号额度/套餐；多账号池逐个更新各槽位缓存。"""
	global LAST_QUOTA
	pool = gemini_pool
	if pool is not None and pool.slots:
		await fetch_all_slot_quotas(pool)
		return LAST_QUOTA
	view = await _fetch_quota_for_credentials(SECURE_1PSID, SECURE_1PSIDTS)
	if view:
		LAST_QUOTA = view
	return view


async def reset_gemini_pool() -> None:
	"""关掉池里所有客户端并丢弃，下次请求按最新配置重建。"""
	global gemini_pool, gemini_client
	pool = gemini_pool
	gemini_pool = None
	gemini_client = None
	if pool is not None:
		await pool.close()
	logger.info("Cookie 池已重置")


async def upsert_pool_cookie(
	*,
	psid: str,
	psidts: str,
	extras: Optional[Dict[str, str]] = None,
	label: str = "",
	initialize: bool = True,
):
	"""在现有池里增量新增或更新单个账号，不关闭/重置其它在线账号。"""
	global gemini_client
	pool = await get_gemini_pool()
	existing = next((slot for slot in pool.slots if slot.entry.psid == psid), None)
	if existing is not None and gemini_client is not None and existing.client is gemini_client:
		gemini_client = None
	slot = await pool.upsert_cookie(
		psid,
		psidts,
		extras=extras,
		label=label,
		initialize=initialize,
	)
	if gemini_client is None and slot.client is not None:
		gemini_client = slot.client
	return slot


async def get_gemini_client():
	"""
	Get an initialized GeminiClient (whichever cookie pool account is idlest).

	这个入口保留给管理面板 / Gem 管理 / 图片代理这类旁路调用；对话请求走
	acquire_lease()，借出的账号会真正计入负载并参与轮询。

	Raises:
		HTTPException: If initialization fails due to invalid parameters or connection issues.
	"""
	global gemini_client
	if gemini_client is not None:
		return gemini_client

	pool = await get_gemini_pool()
	lease = await acquire_lease(pool)
	try:
		gemini_client = lease.client
		return gemini_client
	finally:
		lease.release()


def get_image_signature(url: str) -> str:
	"""
	Generate a HMAC-SHA256 signature for the image URL using the persistent SIGNATURE_SECRET.
	"""
	secret = SIGNATURE_SECRET.encode()
	return hmac.new(secret, url.encode(), hashlib.sha256).hexdigest()


def _cleanup_reply_markdown(text: str) -> str:
	"""Apply text cleanup and markdown corrections to response text."""
	text = text.replace("&lt;", "<").replace("\\<", "<").replace("\\_", "_").replace("\\>", ">")
	return correct_markdown(text)


def postprocess_text(text: str) -> str:
	if "invalid url" not in text.lower():
		return _cleanup_reply_markdown(text)
	# 链接地址直接从原文取值，避免被旧的 Markdown 清理改写。
	return LinkLabelStream().feed(text, final=True, clean_plain=_cleanup_reply_markdown)


def _render_catchup_choice(choice):
	message = choice['message']
	text = message.get('content')
	if text and (repaired := repair_link_labels(text)) != text:
		# 旧回执按新版显示，原有内容和断点不变。
		return {**choice, 'message': {**message, 'content': repaired}}
	return choice


def extract_image_markdown(response, base_url: str) -> str:
	"""Extract images from a response and return markdown image links."""
	result = ""
	if hasattr(response, "images") and response.images:
		for img in response.images:
			img_url = getattr(img, "url", None)
			if img_url:
				sig = get_image_signature(img_url)
				proxy_url = f"{base_url}/gemini-proxy/image?url={quote(img_url)}&sig={sig}"
				result += f"\n\n![🎨 Loading image...]({proxy_url})"
	return result


@lru_cache(maxsize=1)
def get_task_session_store(path: str):
	from task_session_store import TaskSessionStore

	return TaskSessionStore(path)


def use_chat_catchup(request: ChatCompletionRequest, spec: ModelSpec, api_key: str) -> bool:
	if not TASK_CATCHUP_DB or not api_key or TEMPORARY_CHAT or GEM_ID:
		return False
	# Task 跳过模型白名单（它只有 PA 一条路），问答按白名单进——
	# 两者都靠 catchup 的会话断点做续聊/补聊/切聊，不能摘掉任何一个。
	if spec.feature != FEATURE_TASK and not any(
		(spec.hex_id, spec.mode) == (item.hex_id, item.mode) for item in CATCHUP_MODELS.values()
	):
		return False
	if any(
		isinstance(message.content, list) and any(
			item.type not in {"text", "input_text", "output_text", "image_url", "file", "input_file", "document", "input_audio"}
			or (item.type in {"text", "input_text", "output_text"} and item.text is None)
			for item in message.content
		) for message in request.messages
	):
		logger.info("gemini_catchup bypass reason=unsupported_content request_id=%r", REQUEST_ID.get())
		return False
	if spec.feature == FEATURE_TASK:
		try:
			for message in request.messages:
				payload = message.model_dump(mode="json", exclude_none=True)
				attachments = extract_attachments(payload)
				if message.role in {"system", "developer"} and attachments:
					raise ValueError("attachments are supported only in user messages")
		except ValueError as error:
			raise HTTPException(status_code=400, detail=f"Invalid inline attachment: {error}") from error
	return True


class CatchupGeminiClient(GeminiClient):
	async def init(self, *args, **kwargs):
		result = await super().init(*args, **kwargs)
		# SDK 活动心跳重连时会换 HTTP session。新连接仍须经过发包校验。
		if not install_wire_shim(self):
			raise RuntimeError("Gemini request verification unavailable")
		return result


class ChatCatchupRequest(CatchupRequest):
	"""让 HTTP 入口使用同一续接路由，并在发包前核对会话与单次发送约束。"""

	def __init__(self, store, base_url):
		self.store = store
		self.base_url = base_url
		self.max_replay_bytes = MAX_REPLAY_BYTES
		self.stats = {}
		self.pool = self.lease = self.chat = None
		self.wire_count = 0
		self.output = None
		self.replay_files = []
		self._replay_tmpdir = None
		self._attachment_tmpdir = None
		self._has_tools = False

	def _cleanup_replay_files(self):
		if self._replay_tmpdir:
			shutil.rmtree(self._replay_tmpdir, ignore_errors=True)
			self._replay_tmpdir = None
		if self._attachment_tmpdir:
			shutil.rmtree(self._attachment_tmpdir, ignore_errors=True)
			self._attachment_tmpdir = None
		self.replay_files = []

	def _prepare_attachments(self, transcript, offset):
		attachments = [item for item in transcript.attachments if item['message_index'] >= offset]
		if not attachments:
			return []
		if self._attachment_tmpdir is None:
			self._attachment_tmpdir = tempfile.mkdtemp(prefix="catchup_attachments_")
		paths = []
		for index, attachment in enumerate(attachments):
			suffix = Path(attachment['filename']).suffix or mimetypes.guess_extension(attachment['mime']) or ".bin"
			name = Path(attachment['filename']).name or f"attachment_{index}{suffix}"
			item_dir = Path(self._attachment_tmpdir) / str(index)
			item_dir.mkdir(parents=True, exist_ok=True)
			path = item_dir / name
			path.write_bytes(attachment['data'])
			paths.append(str(path))
		return paths

	def _inline_replay_limit(self, reason):
		limit = self._replay_limit(reason)
		return min(limit, MAX_HTTP_INLINE_REPLAY_BYTES) if limit == MAX_HTTP_FRESH_REPLAY_BYTES else limit

	def _replay_limit(self, reason):
		# HTTP 请求自带完整历史，合法重开路径统一按 HTTP 大上限处理；不再误卡在 16KB。
		if reason in {
			'anchor_miss', 'insufficient_anchor', 'client_rewind',
			'history_conflict', 'history_conflict_new_session',
			'ambiguous_anchor_new_session', 'feature_changed',
			'reconciled_new_session', 'original_account_missing',
			'original_account_quota_exhausted', 'quota_exhausted_switch',
			'unknown_cid_new_session_retry',
		}:
			return MAX_HTTP_FRESH_REPLAY_BYTES
		return super()._replay_limit(reason)

	def _prepare_replay_files(self, transcript, overlay, limit):
		# 重开会话且完整历史超限时，把早先历史打包成 conversation_history.txt 走附件上传。
		last_user_idx = None
		for idx in range(len(transcript.messages) - 1, -1, -1):
			if transcript.messages[idx].get('role') == 'user':
				last_user_idx = idx
				break
		if last_user_idx is None:
			return None
		instruction_indices = {idx for idx, _ in transcript.instructions}
		history_blocks = [
			transcript.blocks[i] for i in range(last_user_idx)
			if i not in instruction_indices
		]
		if not history_blocks:
			return None
		short_parts = [
			*overlay,
			*(block for _, block in transcript.instructions),
			"[Prior conversation history is attached in conversation_history.txt. Read it as context and continue seamlessly from the latest turn below.]",
			*(
				transcript.blocks[i]
				for i in range(last_user_idx, len(transcript.messages))
				if i not in instruction_indices
			),
			"Assistant: ",
		]
		short_sent = "\n\n".join(part for part in short_parts if part)
		if len(short_sent.encode()) > limit:
			return None
		tmpdir = tempfile.mkdtemp(prefix="catchup_replay_")
		history_path = Path(tmpdir) / "conversation_history.txt"
		history_path.write_text("\n\n".join(history_blocks), encoding="utf-8")
		self._replay_tmpdir = tmpdir
		return short_sent, [str(history_path)]

	async def _pool(self):
		if self.pool is None:
			self.pool = await get_gemini_pool()
		return self.pool

	def _wire_count(self):
		return self.wire_count

	def _tier_requirements(self):
		return model_requires_paid(self.spec), model_requires_free(self.spec)

	@staticmethod
	def _configuration(transcript, offset, previous, tools, choice):
		configuration, overlay = CatchupRequest._configuration(transcript, offset, previous, tools, choice)
		if configuration['tools'] != previous.get('tools'):
			instruction, _ = build_tools_instruction(tools, choice)
			if instruction:
				overlay.append(f"System: {instruction}")
		return configuration, overlay

	@staticmethod
	def _render_sent(transcript, offset, overlay, tools, choice):
		rendered = transcript.render(offset, configuration=overlay)
		_, reminder = build_tools_instruction(tools, choice)
		if reminder and (offset == 0 or (transcript.messages and transcript.messages[-1].get('role') == 'tool')):
			suffix = "\n\nAssistant: "
			if rendered.endswith(suffix):
				return rendered[:-len(suffix)] + "\n\n" + reminder + suffix
		return rendered

	def _reply_options(self, tools, choice):
		has_tools = bool(build_tools_instruction(tools, choice)[0])
		self._has_tools = has_tools
		return {"tool_calls": has_tools, "task": self.spec.feature == FEATURE_TASK}

	def _reply_parts(self, text, pending, metadata):
		options = pending['reply_options']
		if options['task'] and text:
			text = render_task_file_links(text, metadata[0])
		text, calls, _ = _parse_tool_reply(
			text, enabled=options['tool_calls'], source="catchup",
			model=pending.get("model", ""), cid=metadata[0] if metadata else "",
		)
		thoughts = ''
		if self.output is not None and list(self.output.metadata[:3]) == metadata:
			# 思考走 reasoning_content，不拼进正文：_commit 会把它单独挂到 reply 上
			thoughts = (getattr(self.output, "thoughts", None) or "").strip() if ENABLE_THINKING else ''
			text += extract_image_markdown(self.output, self.base_url)
		return postprocess_text(text), calls, thoughts

	async def _generate_prompt(self, sent, full_bytes):
		client = self.lease.client
		if self.spec.feature:
			await ensure_task_ready(client)
		# Task 走 PA 通道：没有 StreamGenerate 的 f.req 包，跳过 wire 校验。
		# 会话续接仍由 catchup 的 metadata 驱动，和问答链路共用同一套断点。
		if isinstance(self.chat, PaTaskSession):
			start = self.wire_count
			files = list(getattr(self, "replay_files", None) or ())
			def _mark_sent():
				self._mark_pending_sent()
				self.wire_count += 1
			try:
				with active_model_spec(self.spec):
					pa_kwargs = {"temporary": False, "on_sent": _mark_sent}
					if files:
						pa_kwargs["files"] = files
					if getattr(self, "_generation_timeout", None):
						pa_kwargs["timeout"] = max(30.0, float(self._generation_timeout) - 5.0)
					self.output = await self.chat.send_message(sent, **pa_kwargs)
			except Exception as error:
				if is_quota_exhausted_error(error):
					self.lease.fail(error)
					raise QuotaExhaustedError(str(error)) from error
				if self.wire_count != start:
					self.lease.fail(error)
				raise
			finally:
				self._cleanup_replay_files()
			self.lease.succeed()
			self.stats['prompt_tokens'] = len(sent.split())
			return {'choices': [{'message': {'content': getattr(self.output, 'text', '') or ''}}]}
		# 池里的 CatchupGeminiClient 自带重连钩子。关闭的连接留给 SDK 初始化。
		if not isinstance(client, CatchupGeminiClient) and not install_wire_shim(client):
			raise RuntimeError("Gemini request verification unavailable")
		before = list(self.chat.metadata[:3])
		start = self.wire_count

		def verify(kwargs):
			inner = json.loads(json.loads(kwargs['data']['f.req'])[1])
			selection = json.loads(kwargs['headers'][MODEL_HEADER_KEY])
			if (self.wire_count != start or inner[0][0] != sent or list(inner[2][:3]) != before
				or inner[45] or (self.spec.feature and inner[49] != self.spec.feature)
				or selection[4] != self.spec.hex_id or client.account_status.name == "UNAUTHENTICATED"):
				raise RuntimeError("Unexpected upstream generation request")
			self.wire_count += 1

		files = list(getattr(self, "replay_files", None) or ())
		try:
			for attempt in range(2):
				try:
					with active_model_spec(self.spec), observe_generation(verify):
						self.output = await self.chat.send_message(
							sent,
							files=files or None,
							temporary=False,
							current_retry=0,
						)
					if _is_upstream_soft_error(getattr(self.output, "text", ""), self._has_tools):
						raise UpstreamSoftError(f"Upstream soft error: {(getattr(self.output, 'text', '') or '')[:80]}")
					break
				except Exception as error:
					if is_quota_exhausted_error(error):
						raise
					# 请求还没真正过线（如附件上传 502 / 建连抖动），先关掉旧连接重建后再原地安全重试一次；
					# 若已经超时（TimeoutError），不再在同一次 wait_for 预算里盲目睡眠重跑。
					is_timeout = isinstance(error, (TimeoutError, asyncio.TimeoutError))
					is_soft = isinstance(error, UpstreamSoftError)
					if attempt == 0 and (self.wire_count == start or is_soft) and not is_timeout and (
						isinstance(error, (ConnectionError, OSError))
						or any(
							marker in str(error)
							for marker in ("502", "503", "504", "Session is closed", "curl: (35)", "curl: (52)", "curl: (56)")
						)
					):
						logger.warning("问答发包前遇到瞬时故障，重建连接后重试一次：%s", error)
						close_fn = getattr(client, "close", None)
						if callable(close_fn):
							try:
								await close_fn()
							except Exception:
								pass
						psid = getattr(self.lease, "psid", "")
						if psid:
							drop_sdk_cookie_cache(psid)
						init_fn = getattr(client, "init", None)
						if callable(init_fn):
							reconnect_timeout = max(float(COOKIE_STALL_TIMEOUT) * 3.0, 180.0)
							await asyncio.wait_for(
								init_fn(
									timeout=reconnect_timeout,
									auto_refresh=getattr(client, "auto_refresh", False),
									watchdog_timeout=COOKIE_STALL_TIMEOUT,
								),
								timeout=COOKIE_INIT_TIMEOUT,
							)
						if is_soft:
							self.chat.metadata[:3] = before
							start = self.wire_count
						await asyncio.sleep(0.5)
						continue
					raise
		except (Exception, asyncio.CancelledError) as error:
			if is_quota_exhausted_error(error):
				self.lease.fail(error)
				raise QuotaExhaustedError(str(error)) from error
			if self.wire_count != start:
				if isinstance(error, (asyncio.CancelledError, UpstreamSoftError)):
					drop_fn = getattr(self.lease, "drop_client", None)
					if callable(drop_fn):
						drop_fn()
				else:
					self.lease.fail(error)
			elif (
				isinstance(error, (asyncio.CancelledError, TimeoutError, asyncio.TimeoutError, ConnectionError, OSError))
				or any(
					marker in str(error)
					for marker in ("502", "503", "504", "Session is closed", "curl: (")
				)
			):
				# 发包前连接卡死/502/超时：必须丢弃当前槽位客户端，避免后续请求继续拿到同一条坏连接。
				drop_fn = getattr(self.lease, "drop_client", None)
				if callable(drop_fn):
					drop_fn()
			raise
		finally:
			self._cleanup_replay_files()
		if self.wire_count != start + 1:
			raise RuntimeError("Unverified upstream generation request")
		self.lease.succeed()
		self.stats['prompt_tokens'] = len(sent.split())
		return {'choices': [{'message': {'content': self.output.text or ''}}]}


_CATCHUP_ERROR_MESSAGES = {
	"store_busy": "同一会话正在处理或排队超时，请稍后重试。",
	"account_unavailable": "当前没有可用的 Gemini 账号，请稍后重试。",
	"original_account_unavailable": "原会话所属账号暂时冷却或不可用，已保留断点，请稍后重试以继续原会话。",
	"upstream_unauthenticated": "账号登录态已失效或未通过鉴权，请检查 Cookie Keeper 或重新导入 Cookie。",
	"upstream_unconfirmed": "请求结果暂时未确认，网关正在保留状态；请按 Retry-After 等待后重试同一请求。",
	"upstream_unconfirmed_no_cid": "Gemini 连接中断且未取得会话编号。请等待 Retry-After 秒后重试；网关只会用新会话补发一次，可能重复执行。",
	"unknown_cid_retry_exhausted": "新会话补发仍未确认；为避免重复执行，网关已停止自动重发。请新开会话或人工确认上游结果后再试。",
	"prior_request_unconfirmed": "上一轮请求尚未确认且原账号暂时不可用，已保留挂账，请稍后重试。",
	"invalid_request": "请求消息格式无效（消息不能为空且必须以 user 或 tool 消息结尾）。",
	"missing_tool_context": "工具结果缺少配对的工具调用上下文（tool_call_id 不匹配或前序调用已丢失）。",
	"missing_history": "仅传了 previous_response_id 且本地无对应断点，无法凭游标恢复对话，请附带完整历史消息。",
	"replay_limit": "需要新开会话重发历史，但附带历史后仍超出单次发送上限。",
	"upstream_changed_cid": "上游返回了与原会话不同的会话 ID，已拒绝续接以防串线。",
	"not_sent": "向 Gemini 发包前校验或建连失败，请求未送达上游。",
	"original_account_missing": "原会话所属账号已不在当前账号池内，且重开会话失败。",
	"quota_exhausted": "当前可用账号额度已满，且池中暂无其他可切换账号，请补充账号或等待额度重置后再试。",
	"upstream_soft_error": "上游返回了通用兜底拒答且重试后仍未恢复，已丢弃该轮以防污染会话，请重试。",
	"empty_upstream_response": "上游返回了物理空内容，已清理该轮挂账，请重试。",
	"request_rejected": "请求在路由或上游响应阶段被拒绝，请查看 cause 与日志定位。",
}


def _account_view_for_psid(psid: str) -> Dict[str, str]:
	"""把 psid 映射成面板可读的账号标识（名字 + 邮箱 + 脱敏 psid）。"""
	pool = gemini_pool
	slot = None
	if psid and pool is not None:
		slot = next((s for s in getattr(pool, "slots", []) if s.entry.psid == psid), None)
	return {
		"account": slot.entry.name if slot is not None else "",
		"account_email": (slot.email if slot is not None else ""),
		"account_psid_masked": mask_secret(psid) if psid else "",
	}


def catchup_runtime_snapshot() -> List[Dict[str, Any]]:
	"""列出正在跑的 catchup 任务，并标出各自当前承接的账号。

	``_INFLIGHT_CATCHUP`` 是唯一能反映"此刻真的在生成"的地方：会话断点要等整轮
	确认后才落库，光看数据库分不清"正在跑"和"跑完了没再动"。
	"""
	now = time.time()
	rows: List[Dict[str, Any]] = []
	for _key, task in list(_INFLIGHT_CATCHUP.items()):
		if task.done():
			continue
		meta = getattr(task, "_catchup_meta", None) or {}
		worker = getattr(task, "_catchup_worker", None)
		lease = getattr(worker, "lease", None) if worker is not None else None
		psid = getattr(lease, "psid", None) if lease is not None else None
		stats = dict(getattr(worker, "stats", {}) or {}) if worker is not None else {}
		started_at = float(meta.get("started_at") or 0.0)
		rows.append({
			"request_id": meta.get("request_id") or "-",
			"model": meta.get("model") or "-",
			"stream": bool(meta.get("stream")),
			"started_at": started_at,
			"elapsed": round(max(0.0, now - (started_at or now)), 1),
			"session_cid": stats.get("session_cid") or "",
			"session_event": stats.get("session_event") or "",
			**_account_view_for_psid(psid or ""),
			"account_bound": bool(psid),
		})
	rows.sort(key=lambda item: item["started_at"])
	return rows


def catchup_sessions_snapshot(limit: int = 60) -> List[Dict[str, Any]]:
	"""列出会话断点库里的任务，标出归属账号与是否悬空待续。"""
	db_path = str(TASK_CATCHUP_DB or "")
	if not db_path or not os.path.isfile(db_path):
		return []
	pool = gemini_pool
	fingerprints = {}
	if pool is not None:
		for slot in getattr(pool, "slots", []):
			fingerprints[transcript_digest(slot.entry.psid)] = slot.entry.psid

	conn = sqlite3.connect(db_path, timeout=10)
	conn.row_factory = sqlite3.Row
	now = time.time()
	rows: List[Dict[str, Any]] = []
	try:
		cursor = conn.execute(
			"SELECT session_key,pool_scope,account_fingerprint,metadata_json,updated_at,"
			"pending_json,receipt_json FROM task_checkpoints ORDER BY updated_at DESC LIMIT ?",
			(int(limit),),
		)
		for row in cursor.fetchall():
			fingerprint = row["account_fingerprint"] or ""
			psid = fingerprints.get(fingerprint, "")
			view = _account_view_for_psid(psid)
			metadata = json.loads(row["metadata_json"]) if row["metadata_json"] else None
			pending = json.loads(row["pending_json"]) if row["pending_json"] else None
			rows.append({
				"session_key": row["session_key"],
				"session_cid": (metadata[0] if metadata else ""),
				"scope": (row["pool_scope"] or "")[:12],
				"pending": bool(pending),
				"pending_age": round(max(0.0, now - float((pending or {}).get("created_at") or 0)), 1) if pending else 0.0,
				"updated_at": float(row["updated_at"] or 0.0),
				"age": round(max(0.0, now - float(row["updated_at"] or now)), 1),
				"account": view["account"],
				"account_email": view["account_email"],
				"account_psid_masked": view["account_psid_masked"],
				"account_bound": bool(psid),
			})
	finally:
		conn.close()
	return rows


async def create_catchup_completion(request, spec, api_key, completion_id, created_time, base_url):
	from gemini_tools import _PARALLEL_TOOL_CALLS_CTX
	_ptc_tok = _PARALLEL_TOOL_CALLS_CTX.set(getattr(request, "parallel_tool_calls", None))
	try:
		return await _create_catchup_completion_inner(request, spec, api_key, completion_id, created_time, base_url)
	finally:
		_PARALLEL_TOOL_CALLS_CTX.reset(_ptc_tok)


async def _create_catchup_completion_inner(request, spec, api_key, completion_id, created_time, base_url):
	# 一个 API key 对应一个信任域。请求体内的 user 与会话 id 不参与授权。
	scope = hmac.new(api_key.encode(), b"gemi2api/task-catchup/v1", hashlib.sha256).hexdigest()
	messages_payload = [message.model_dump(mode="json", exclude_none=True) for message in request.messages]
	reply_options = {"tool_calls": bool(build_tools_instruction(request.tools, request.tool_choice)[0]),
					 "task": spec.feature == FEATURE_TASK}
	request_hash = transcript_digest([
		request.model, spec.hex_id, spec.mode, spec.feature, spec.think_wire,
		normalize_messages_for_hash(messages_payload), request.tools, request.tool_choice, reply_options,
	])
	inflight_key = (str(TASK_CATCHUP_DB), scope, request_hash)
	req_id = REQUEST_ID.get()
	requires_history = bool((request.model_extra or {}).get('previous_response_id'))
	generation_timeout = (
		max(120, COOKIE_STALL_TIMEOUT + 45)
		if spec.feature == FEATURE_TASK
		else max(105, COOKIE_STALL_TIMEOUT + 45)
	)

	def _get_or_start_task():
		existing = _INFLIGHT_CATCHUP.get(inflight_key)
		if existing is not None and not existing.done():
			return existing, getattr(existing, "_catchup_worker", None)
		worker = ChatCatchupRequest(get_task_session_store(TASK_CATCHUP_DB), base_url)
		worker._generation_timeout = generation_timeout

		async def _run_catchup():
			try:
				result = await worker._send(
					messages_payload,
					pool_scope=scope, model=request.model, spec=spec, tools=request.tools,
					tool_choice=request.tool_choice, requires_history=requires_history,
					generation_timeout=generation_timeout,
				)
				return result, dict(worker.stats), None
			except Exception as error:
				reason = worker.stats.get('session_reason', 'request_rejected')
				logger.warning(
					"gemini_catchup_error request_id=%r reason=%s error=%r",
					req_id, reason, error,
				)
				return error, dict(worker.stats), reason
			finally:
				if _INFLIGHT_CATCHUP.get(inflight_key) is asyncio.current_task():
					_INFLIGHT_CATCHUP.pop(inflight_key, None)
				stats = worker.stats
				logger.info(
					"gemini_catchup request_id=%r event=%s reason=%s trigger=%s send_mode=%s anchor=%d sent=%d previous_cid=%s cid=%s full_bytes=%s replay_limit_bytes=%s replay_via_file=%s",
					req_id, stats.get('session_event'), stats.get('session_reason'), stats.get('fallback_trigger'),
					stats.get('send_mode'), stats.get('anchor_messages', 0), stats.get('sent_messages', 0),
					stats.get('previous_cid'), stats.get('session_cid'),
					stats.get('full_prompt_bytes'), stats.get('replay_limit_bytes'), bool(stats.get('replay_via_file')),
				)

		new_task = asyncio.create_task(_run_catchup())
		new_task._catchup_worker = worker
		new_task._catchup_meta = {
			"request_id": req_id,
			"model": request.model,
			"feature": spec.feature,
			"started_at": time.time(),
			"scope": scope,
			"request_hash": request_hash,
			"stream": bool(request.stream),
		}
		_INFLIGHT_CATCHUP[inflight_key] = new_task
		return new_task, worker

	def _build_error_detail(reason, outcome, stats=None):
		if reason in {
			'store_busy', 'account_unavailable', 'original_account_unavailable',
			'upstream_unauthenticated', 'upstream_unconfirmed', 'prior_request_unconfirmed',
			'upstream_unconfirmed_no_cid', 'upstream_soft_error', 'quota_exhausted',
		}:
			status = 503
			retry_after = (
				str(max(1, int((stats or {}).get('retry_after_seconds', 2))))
				if reason == 'upstream_unconfirmed_no_cid'
				else ("1" if reason == 'store_busy' else "2")
			)
			headers = {"Retry-After": retry_after}
		elif reason in {'invalid_request', 'missing_tool_context', 'missing_history'}:
			status = 400
			headers = None
		elif reason == 'replay_limit':
			status = 413
			headers = None
		elif reason == 'unknown_cid_retry_exhausted':
			status = 502
			headers = None
		else:
			status = 502
			headers = None
		detail = {
			"code": reason,
			"message": _CATCHUP_ERROR_MESSAGES.get(reason, f"网关处理失败（{reason}），请查看日志 request_id={req_id}。"),
			"request_id": req_id,
		}
		if reason == 'upstream_unconfirmed_no_cid':
			detail['retry_after_seconds'] = max(1, int((stats or {}).get('retry_after_seconds', 1)))
		outcome_text = str(outcome).strip()
		detail["cause"] = (
			f"{type(outcome).__name__}: {outcome_text[:200]}" if outcome_text else type(outcome).__name__
		)
		return status, headers, detail

	task, worker = _get_or_start_task()

	if not request.stream:
		# 非流式：客户端超时/断连时仅取消当前协程等待，后台任务继续把上游生成和回读捞取跑完落库。
		outcome, stats, reason = await asyncio.shield(task)
		if reason is not None:
			status, headers, detail = _build_error_detail(reason, outcome, stats)
			raise HTTPException(status_code=status, detail=detail, headers=headers) from outcome
		result = outcome
		choice = _render_catchup_choice(result['choices'][0])
		message = choice['message']
		reply_tokens = len((message.get('content') or '').split())
		prompt_tokens = stats.get('prompt_tokens', 0)
		response = {"id": completion_id, "created": created_time, "model": request.model}
		return {**response, "object": "chat.completion", "choices": [{"index": 0, **choice}], "usage": {
			"prompt_tokens": prompt_tokens, "completion_tokens": reply_tokens, "total_tokens": prompt_tokens + reply_tokens,
		}}

	# 流式：先短暂等快失败/快响应（让 400/413/502/503 仍能按正常 HTTP 状态码返回给客户端重试）；
	# 一旦请求已发往上游且超过预缓冲窗口（或排队接近上限），立刻发 HTTP 200 + SSE 心跳保活，
	# 避免客户端因长时间零字节卡死触发自身 TTFB/读超时。
	prebuffer_start = time.monotonic()
	while not task.done():
		elapsed = time.monotonic() - prebuffer_start
		sent_upstream = bool(worker and worker.stats.get('send_mode') in ('full', 'suffix'))
		cap = STREAM_PREBUFFER_SECONDS if sent_upstream else STREAM_MAX_PREBUFFER_SECONDS
		remaining = cap - elapsed
		if remaining <= 0:
			break
		try:
			await asyncio.wait_for(asyncio.shield(task), timeout=min(0.25, remaining))
		except asyncio.TimeoutError:
			continue

	if task.done():
		outcome, stats, reason = task.result()
		if reason is not None:
			status, headers, detail = _build_error_detail(reason, outcome, stats)
			raise HTTPException(status_code=status, detail=detail, headers=headers) from outcome

	response = {"id": completion_id, "created": created_time, "model": request.model}

	async def stream_reply():
		def chunk(delta, finish=None):
			payload = {**response, "object": "chat.completion.chunk", "choices": [
				{"index": 0, "delta": delta, "finish_reason": finish},
			]}
			return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"

		yield chunk({"role": "assistant"})
		cur_task = task
		recovery_deadline = time.monotonic() + STREAM_RECOVERY_WINDOW
		while True:
			while not cur_task.done():
				try:
					await asyncio.wait_for(asyncio.shield(cur_task), timeout=STREAM_KEEPALIVE_INTERVAL)
				except asyncio.TimeoutError:
					yield ": keepalive\n\n"
			outcome, stats, reason = cur_task.result()
			if reason is None:
				break
			# 首轮等待超时且挂账仍在库：流本身还活着，就继续一边发心跳一边原连接捞回，不甩 503 折腾客户端重发；
			# 若挂账已明确作废（如从未拿到 cid），不再在流内盲目重发整轮长历史。
			if reason in {'upstream_unconfirmed', 'upstream_unconfirmed_no_cid'} and not stats.get('pending_discarded') and time.monotonic() < recovery_deadline:
				sleep_left = min(3.0, max(0.0, recovery_deadline - time.monotonic()))
				if sleep_left > 0:
					await asyncio.sleep(sleep_left)
				yield ": keepalive\n\n"
				cur_task, _ = _get_or_start_task()
				continue
			_, _, detail = _build_error_detail(reason, outcome, stats)
			yield f"data: {json.dumps({'error': {'message': detail['message'], 'type': 'server_error', 'code': reason, 'request_id': req_id, 'cause': detail.get('cause'), 'retry_after_seconds': detail.get('retry_after_seconds')}}, ensure_ascii=False)}\n\n"
			yield "data: [DONE]\n\n"
			return

		result = outcome
		choice = _render_catchup_choice(result['choices'][0])
		message = choice['message']
		# 思考单独下发；客户端（Open WebUI 等）读的是这个字段
		if message.get('reasoning_content'):
			yield chunk({"reasoning_content": message['reasoning_content']})
		if message.get('content'):
			yield chunk({"content": message['content']})
		if message.get('tool_calls'):
			yield chunk({"tool_calls": tool_calls_for_stream(message['tool_calls'])})
		yield chunk({}, choice['finish_reason'])
		yield "data: [DONE]\n\n"

	return StreamingResponse(stream_reply(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})


@app.post("/v1/chat/completions")
async def create_chat_completion(
	request: ChatCompletionRequest,
	raw_request: Request,
	api_key: str = Depends(verify_api_key),
):
	"""
	Handle chat completion requests, translating from OpenAI API format to Gemini API format.
	Supports both streaming and non-streaming responses, caching, thinking features,
	and background conversation cleanup based on configuration.
	"""
	try:
		# 多 Cookie 轮询：账号按请求从池里借，不再全局共用一份
		if getattr(request, "model_extra", None):
			logger.info("Request extra keys: %s", {key: type(value).__name__ for key, value in request.model_extra.items()})

		# 解析模型（自定义模型优先，其次内置目录；Gemini 4 系列在这里落到 hex/档位/思考档）
		model_spec = resolve_model_spec(request.model)
		if model_spec is None:
			raise HTTPException(
				status_code=400,
				detail=f"Unknown model: {request.model}. Try gemini-4-hydrogen, gemini-4-neon, gemini-4-carbon or gemini-3.5-flash-lite.",
			)
		if model_spec.retired:
			raise HTTPException(status_code=400, detail=model_spec.retired)

		# 思考档由客户端参数决定（reasoning_effort: low/medium/high），不再靠模型名后缀
		effort_think = think_from_effort(request.reasoning_effort, request.thinking_effort, request.think_effort)
		if effort_think:
			model_spec = model_spec.with_tier(effort_think, "")

		model_debug_info = get_effective_model_debug_info(model_spec)
		if model_spec.feature == FEATURE_TASK:
			try:
				for message in request.messages:
					extract_attachments(message.model_dump(mode="json", exclude_none=True))
			except ValueError as error:
				raise HTTPException(status_code=400, detail=f"Invalid inline attachment: {error}") from error
		logger.info(
			"Resolved Gemini model: requested=%s effective=%s hex=%s mode=%s think=%s",
			request.model,
			model_debug_info["model_name"],
			model_debug_info["hex_id"],
			model_debug_info["mode"],
			model_debug_info["think"],
		)

		# 创建响应对象
		completion_id = f"chatcmpl-{uuid.uuid4()}"
		created_time = int(time.time())
		base_url = PUBLIC_BASE_URL or str(raw_request.base_url).rstrip("/")
		if use_chat_catchup(request, model_spec, api_key):
			return await create_catchup_completion(request, model_spec, api_key, completion_id, created_time, base_url)

		# 只有普通 relay 路径需要先拼装完整会话。
		conversation, temp_files = prepare_conversation(
			request.messages, skip_system=bool(GEM_ID), tools=request.tools, tool_choice=request.tool_choice,
		)
		tools_active = bool(build_tools_instruction(request.tools, request.tool_choice)[0])
		logger.info(
			"Chat completion request: stream=%s requested_model=%s messages=%s temp_files=%s tools=%s",
			request.stream, request.model, len(request.messages), len(temp_files), len(request.tools or []) if tools_active else 0,
		)

		# Prepare generate_content arguments
		# 模型以 dict 形式交给 gemini_webapi：hex / 档位写进模型头，
		# 思考档与 4 系列专用槽位由 gemini_wire 在发请求前统一改写。
		gen_kwargs = {"model": build_model_arg(model_spec)}
		if TEMPORARY_CHAT and not model_spec.feature:
			# Task 只能用普通会话；临时会话会拿不到任务结果
			gen_kwargs["temporary"] = True
		if temp_files:
			gen_kwargs["files"] = temp_files
		if GEM_ID:
			gen_kwargs["gem"] = GEM_ID
		if model_spec.extended_thinking and _supports_extended_thinking(GeminiClient):
			gen_kwargs["extended_thinking"] = True

		# 多 Cookie 轮询：流式要占住一个账号，非流式要能失败换号，所以借号分别放在各自分支里
		pool = await get_gemini_pool()

		if request.stream:
			lease = await acquire_lease(
				pool,
				requires_paid=model_requires_paid(model_spec),
				requires_free=model_requires_free(model_spec),
				quota_bucket=quota_bucket_for_spec(model_spec),
			)
			gemini_client = lease.client
			# Real streaming using upstream generate_content_stream
			async def generate_stream():
				# 流式生成在 StreamingResponse 自己的任务里跑，模型规格必须在这里挂上
				spec_token = gemini_wire_push_spec(model_spec)
				stream_failed = False
				if model_spec.feature:
					await ensure_task_ready(gemini_client)
				try:

					def make_chunk(delta: dict, finish_reason=None):
						return (
							"data: "
							+ json.dumps(
								{
									"id": completion_id,
									"object": "chat.completion.chunk",
									"created": created_time,
									"model": request.model,
									"choices": [
										{
											"index": 0,
											"delta": delta,
											"finish_reason": finish_reason,
										}
									],
								}
							)
							+ "\n\n"
						)

					# Send initial role chunk
					yield make_chunk({"role": "assistant"})
					captured_cid = None

					# Task 模型内部强制走非流式：上游 Task 流的进度帧会长时间没有正文，
					# 很多客户端等到 think 后就断开；这里用后台任务 + 心跳，最后一次性发结果和文件。
					if model_spec.feature:
						if model_spec.feature == FEATURE_TASK:
							task = asyncio.create_task(
								_generate_task_for_client(
									gemini_client,
									conversation,
									model_spec,
									files=gen_kwargs.get("files"),
									gem=gen_kwargs.get("gem", ""),
								)
							)
						else:
							task = asyncio.create_task(gemini_client.generate_content(conversation, **gen_kwargs))
						while not task.done():
							done, _ = await asyncio.wait({task}, timeout=15)
							if not done:
								yield ": keepalive\n\n"
						try:
							task_response = task.result()
						except Exception as e:
							stream_failed = True
							lease.fail(e)
							logger.error("Task generation failed: %s", e)
							yield make_chunk({"content": f"\n\n[Task 生成失败：{type(e).__name__}: {str(e)[:120]}]"})
							yield make_chunk({}, finish_reason="stop")
							yield "data: [DONE]\n\n"
							return

						task_text = getattr(task_response, "text", "") or ""
						task_thoughts = getattr(task_response, "thoughts", "") or ""
						task_cid = task_response.metadata[0] if getattr(task_response, "metadata", None) else None
						if not task_text.strip() and task_cid:
							recovered = await fetch_readable_chat_response(gemini_client, task_cid, [2, 5, 10])
							if recovered and getattr(recovered, "text", ""):
								task_text = recovered.text
						if task_cid:
							task_text = render_task_file_links(task_text, task_cid)
						task_text, task_tool_calls, _ = _parse_tool_reply(
							task_text, enabled=tools_active, source="stream_buffered",
							model=request.model, cid=task_cid or "",
						)
						if ENABLE_THINKING and task_thoughts:
							yield make_chunk({"content": f"<think>\n{task_thoughts}\n</think>\n\n", "reasoning_content": task_thoughts})
						if task_text:
							yield make_chunk({"content": postprocess_text(task_text)})
						if task_tool_calls:
							yield make_chunk({"tool_calls": tool_calls_for_stream(task_tool_calls)}, finish_reason="tool_calls")
						else:
							yield make_chunk({}, finish_reason="stop")
						yield "data: [DONE]\n\n"
						logger.info("Task streaming completed via buffered response: cid=%s text_len=%s", task_cid, len(task_text))
						if task_cid and not AUTO_DELETE_CHAT:
							asyncio.create_task(background_verify_chat_persistence(gemini_client, task_cid, "stream"))
						return

					thinking_started = False
					thinking_ended = False
					yielded_images = 0
					text_buffer = ""
					full_text = ""
					link_labels = LinkLabelStream()
					# 带 tools 时用围栏闸门：围栏内容全部扣住，收尾统一转成 tool_calls
					gate_output: List[str] = []
					gate = ToolFenceGate(gate_output.append) if tools_active else None
					captured_cid = None
					chunk_count = 0
					last_metadata = None

					async for chunk in _iter_stream_with_heartbeat(gemini_client.generate_content_stream(conversation, **gen_kwargs)):
						if chunk is None:
							yield ": keepalive\n\n"
							continue
						chunk_count += 1
						if hasattr(chunk, "metadata") and chunk.metadata:
							last_metadata = chunk.metadata
						# Capture conversation ID for auto-deletion
						if AUTO_DELETE_CHAT and captured_cid is None and hasattr(chunk, "metadata") and chunk.metadata and len(chunk.metadata) > 0:
							captured_cid = chunk.metadata[0]

						# Handle thinking/thoughts delta
						if ENABLE_THINKING and hasattr(chunk, "thoughts_delta") and chunk.thoughts_delta:
							if not thinking_started:
								yield make_chunk({"content": "<think>\n"})
								thinking_started = True

							# Also include reasoning_content for full Open WebUI native compatibility
							yield make_chunk(
								{
									"content": chunk.thoughts_delta,
									"reasoning_content": chunk.thoughts_delta,
								}
							)

						# Handle text delta
						if hasattr(chunk, "text_delta") and chunk.text_delta:
							# Close thinking tag before first text content
							if thinking_started and not thinking_ended:
								thinking_ended = True
								yield make_chunk({"content": "\n</think>\n\n"})

							full_text += chunk.text_delta

							if gate is not None:
								# 只放行确定不在围栏里的部分，围栏等收尾统一解析
								gate.push(chunk.text_delta)
								for piece in gate_output:
									if rendered := link_labels.feed(piece, clean_plain=_cleanup_reply_markdown):
										yield make_chunk({"content": rendered})
								gate_output.clear()
							else:
								text_buffer += chunk.text_delta
								safe_to_yield = False

								# Yield if buffer ends with whitespace and looks like it's outside a markdown link
								if (
									text_buffer[-1].isspace()
									and text_buffer.count("[") == text_buffer.count("]")
									and text_buffer.count("(") == text_buffer.count(")")
								):
									safe_to_yield = True
								elif len(text_buffer) > 500:
									safe_to_yield = True

								if safe_to_yield:
									if rendered := link_labels.feed(text_buffer, clean_plain=_cleanup_reply_markdown):
										yield make_chunk({"content": rendered})
									text_buffer = ""

						# Handle inline images as they arrive
						if hasattr(chunk, "images") and chunk.images and len(chunk.images) > yielded_images:
							# Close thinking tag if an image arrives before any text
							if thinking_started and not thinking_ended:
								thinking_ended = True
								yield make_chunk({"content": "\n</think>\n\n"})

							new_images = chunk.images[yielded_images:]
							for img in new_images:
								img_url = getattr(img, "url", None)
								if img_url:
									sig = get_image_signature(img_url)
									proxy_url = f"{base_url}/gemini-proxy/image?url={quote(img_url)}&sig={sig}"
									img_md = f"\n\n![🎨 Loading image...]({proxy_url})\n\n"
									yield make_chunk({"content": img_md})
							yielded_images = len(chunk.images)

					# Flush any remaining text
					stream_tool_calls: List[Dict[str, Any]] = []
					final_text = text_buffer
					missing_tool_text = False
					if gate is not None:
						# 围栏剥掉后的正文才是最终文本；尾巴按「已发内容」对齐补发
						clean_text, stream_tool_calls, failures = _parse_tool_reply(
							full_text, enabled=True, source="stream", model=request.model, cid=captured_cid or "",
						)
						if not stream_tool_calls and failures and full_text.strip():
							# 没解析成 tool_calls：把扣住的原始文本（或未发出部分）原样补发给客户端，不吞掉也不报错
							final_text = gate.remaining(full_text) or (full_text if not gate.sent else "")
						else:
							final_text = gate.remaining(clean_text)
							missing_tool_text = not clean_text.strip() and not stream_tool_calls
					if rendered := link_labels.feed(final_text, final=True, clean_plain=_cleanup_reply_markdown):
						yield make_chunk({"content": rendered})
					if missing_tool_text:
						logger.warning("Streaming reply had only an unparseable tool_call block")
						yield make_chunk({"content": "\n\n[上游只返回了一个解析不了的 tool_call 块，请重试]"})

					# Close thinking tag if it was never closed
					if thinking_started and not thinking_ended:
						yield make_chunk({"content": "\n</think>\n\n"})

					# Send finish chunk（有工具调用时 finish_reason 必须是 tool_calls）
					if stream_tool_calls:
						yield make_chunk({"tool_calls": tool_calls_for_stream(stream_tool_calls)}, finish_reason="tool_calls")
					else:
						yield make_chunk({}, finish_reason="stop")
					yield "data: [DONE]\n\n"

					logger.info(
						"Streaming response completed: chunks=%s images=%s",
						chunk_count,
						yielded_images,
					)
					if last_metadata and len(last_metadata) > 0 and not AUTO_DELETE_CHAT:
						asyncio.create_task(background_verify_chat_persistence(gemini_client, last_metadata[0], "stream"))
				except Exception as e:
					logger.error(f"Error during streaming: {str(e)}", exc_info=True)
					# 这个账号这次失败了：进冷却，下次请求换号
					stream_failed = True
					lease.fail(e)
					# Send error as a content chunk so the client sees it
					error_msg = "\n\n[An internal error occurred while streaming]"
					yield make_chunk({"content": error_msg})
					yield make_chunk({}, finish_reason="stop")
					yield "data: [DONE]\n\n"
				finally:
					gemini_wire_pop_spec(spec_token)

					# 账号用完即归还：占位归零；这一轮没报错就记一次成功（清零失败退避）
					if not stream_failed:
						lease.succeed()
					lease.release()

					# Create background task to delete the chat if AUTO_DELETE_CHAT is enabled
					if AUTO_DELETE_CHAT and captured_cid:
						asyncio.create_task(background_delete_chat(gemini_client, captured_cid))

					# 清理临时文件
					for temp_file in temp_files:
						try:
							os.unlink(temp_file)
						except Exception as e:
							logger.warning(f"Failed to delete temp file {temp_file}: {str(e)}")

			return StreamingResponse(generate_stream(), media_type="text/event-stream")
		else:
			# Non-streaming response：借号 / 换号重试 / 归还都在 generate_with_cookie_pool 里
			# 同指纹请求只打一次上游：SDK/反代的重试会把同一份 prompt 并发打进来，
			# 每并发一次就多用一次同一账号，Google 会以会话异常为由吊销 1PSIDTS。
			replay_key = request_fingerprint(request.model_dump(exclude_none=True))
			replayed = request_registry.replay(replay_key)
			if replayed is not None:
				logger.info("Replayed identical request: request_id=%s", REQUEST_ID.get())
				return replayed

			try:
				(response, gemini_client), shared = await request_registry.coalesce(
					replay_key,
					lambda: generate_with_cookie_pool(pool, conversation, gen_kwargs, model_spec),
				)
				if shared:
					logger.info("Joined an in-flight identical request: request_id=%s", REQUEST_ID.get())

				if AUTO_DELETE_CHAT and hasattr(response, "metadata") and response.metadata and len(response.metadata) > 0:
					cid = response.metadata[0]
					asyncio.create_task(background_delete_chat(gemini_client, cid))
				elif hasattr(response, "metadata") and response.metadata and len(response.metadata) > 0:
					asyncio.create_task(background_verify_chat_persistence(gemini_client, response.metadata[0], "non-stream"))
				elif not getattr(response, "metadata", None):
					logger.warning("Non-stream response returned no Gemini metadata. This request may not map to a persistent Gemini chat.")

			finally:
				# 清理临时文件
				for temp_file in temp_files:
					try:
						os.unlink(temp_file)
					except Exception as e:
						logger.warning(f"Failed to delete temp file {temp_file}: {str(e)}")

			# 提取文本响应
			thoughts_text = ""
			if ENABLE_THINKING and hasattr(response, "thoughts") and response.thoughts:
				thoughts_text = f"<think>\n{response.thoughts}\n</think>\n\n"
			raw_text = getattr(response, "text", None) or str(response)

			# Task 模式：首轮可能只回「运行中」，正文稍后才会话里可见，补读一次
			if model_spec.feature and not raw_text.strip():
				task_cid = response.metadata[0] if getattr(response, "metadata", None) else None
				if task_cid:
					recovered = await fetch_readable_chat_response(gemini_client, task_cid, [2, 5, 10])
					if recovered and getattr(recovered, "text", ""):
						raw_text = recovered.text

			# Task 生成的文件：[file-tag] 替换成 Gemini 会话链接，用户在浏览器里手动导出
			if model_spec.feature:
				task_cid = response.metadata[0] if getattr(response, "metadata", None) else None
				if task_cid:
					raw_text = render_task_file_links(raw_text, task_cid)

			# tools：把 ```tool_call``` 围栏解析成 OpenAI 的 tool_calls
			tool_calls: List[Dict[str, Any]] = []
			failures = []
			if tools_active:
				clean_text, tool_calls, failures = _parse_tool_reply(
					raw_text, enabled=True, source="non_stream", model=request.model,
					cid=response.metadata[0] if getattr(response, "metadata", None) else "",
				)
				if not tool_calls and failures and raw_text.strip():
					# 无法解析成工具调用时把原始输出返回给客户端，不截断不报 502
					raw_text = raw_text
				elif not clean_text.strip() and not tool_calls:
					logger.warning("Non-stream reply had only an unparseable tool_call block")
					raise HTTPException(
						status_code=502,
						detail="upstream reply had only an unparseable tool_call block; please retry",
					)
				else:
					raw_text = clean_text

			reply_text = thoughts_text + raw_text
			# 提取并追加图片响应
			reply_text += extract_image_markdown(response, base_url)
			reply_text = postprocess_text(reply_text)

			if not tool_calls and (not reply_text or reply_text.strip() == ""):
				logger.warning("Empty response received from Gemini")
				reply_text = "Server returned an empty response. Please check that Gemini API credentials are valid."

			message: Dict[str, Any] = {
				"role": "assistant",
				"content": reply_text if reply_text.strip() else None,
			}
			if tool_calls:
				message["tool_calls"] = tool_calls

			result = {
				"id": completion_id,
				"object": "chat.completion",
				"created": created_time,
				"model": request.model,
				"choices": [
					{
						"index": 0,
						"message": message,
						"finish_reason": "tool_calls" if tool_calls else "stop",
					}
				],
				"usage": {
					"prompt_tokens": len(conversation.split()),
					"completion_tokens": len(reply_text.split()),
					"total_tokens": len(conversation.split()) + len(reply_text.split()),
				},
			}

			# 答案进重放窗口：窗口内的重试直接复用，不再打上游
			request_registry.remember(replay_key, result)
			logger.info(
				"Non-streaming response completed: tool_calls=%s request_id=%s",
				len(tool_calls),
				REQUEST_ID.get(),
			)
			return result

	except HTTPException:
		# 模型名不认识 / 已下线这类 4xx 直接透出，不要裹成 500
		raise
	except Exception as e:
		if is_transient_network_failure(e):
			logger.warning("Transient Gemini upstream failure; returning retryable 503: %s", e)
			raise HTTPException(
				status_code=503,
				detail="Gemini 上游暂时不可用，请稍后重试。",
				headers={"Retry-After": "30"},
			) from e
		logger.error(f"Error generating completion: {str(e)}", exc_info=True)
		raise HTTPException(status_code=500, detail=f"Error generating completion: {str(e)}")


@app.get("/gemini-proxy/image")
async def proxy_image(url: str, sig: str):
	"""
	Proxy images from Google domains to bypass browser security policies.
	Requires a valid HMAC signature.
	"""
	# Verify signature
	expected_sig = get_image_signature(url)
	if not hmac.compare_digest(sig, expected_sig):
		logger.warning(f"Invalid signature for proxy request: {url}")
		raise HTTPException(status_code=403, detail="Invalid signature")

	# Prevent open proxying
	allowed_domains = ["google.com", "googleusercontent.com", "gstatic.com"]

	try:
		parsed = urlparse(url)
		if parsed.scheme not in ["http", "https"]:
			logger.warning(f"Invalid scheme in proxy request: {parsed.scheme}")
			raise HTTPException(status_code=400, detail="Invalid URL scheme")

		hostname = parsed.hostname
		if not hostname:
			logger.warning(f"No hostname in proxy request: {url}")
			raise HTTPException(status_code=400, detail="Invalid URL")

		hostname = hostname.lower()
		is_allowed = any(hostname == d or hostname.endswith("." + d) for d in allowed_domains)

		if not is_allowed:
			logger.warning(f"Blocked proxy request for domain: {hostname}")
			raise HTTPException(status_code=403, detail="Domain not allowed")
	except ValueError:
		logger.warning(f"Malformed URL in proxy request: {url}")
		raise HTTPException(status_code=400, detail="Invalid URL")

	# 浏览器图片请求头：UA 必须与 curl_cffi 的 chrome145 TLS 指纹一致，不能手搓成别的版本
	headers = {
		"User-Agent": CHROME_145_USER_AGENT,
		"Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
		"Accept-Language": "en-US,en;q=0.9",
		"Referer": "https://gemini.google.com/",
		"Sec-Fetch-Dest": "image",
		"Sec-Fetch-Mode": "no-cors",
		"Sec-Fetch-Site": "cross-site",
	}

	# 10MB limit
	MAX_BYTES = 10 * 1024 * 1024

	# 多 Cookie：优先用池里现成的账号（主账号可能已经掉线），拿不到再退回环境变量
	cookie_client = gemini_pool.primary_client() if gemini_pool is not None else None
	cookie_client = cookie_client or gemini_client
	psid = get_cookie_value(getattr(cookie_client, "cookies", None), "__Secure-1PSID") or SECURE_1PSID
	psidts = get_cookie_value(getattr(cookie_client, "cookies", None), "__Secure-1PSIDTS") or load_cached_1psidts(psid) or SECURE_1PSIDTS

	jar = build_google_cookie_jar(psid, psidts, include_googleusercontent=True)

	# 与问答 / Cookie 轮换同一条出口：Chrome 145 TLS 指纹 + 同一个代理，避免图片请求成为指纹与 IP 的破绽
	async with build_chrome_session(
		proxy=GEMINI_PROXY,
		timeout=15.0,
		cookies=jar,
	) as client:
		try:
			# Fetch original resolution to keep watermark at expected size/position
			fetch_url = re.sub(r"=s\d+$", "=s0", url) if re.search(r"=s\d+$", url) else url + "=s0"

			async with client.stream("GET", fetch_url, timeout=15.0, headers=headers) as resp:
				if resp.status_code != 200:
					logger.error(f"Google returned {resp.status_code} for image: {url}")

				resp.raise_for_status()

				content = bytearray()
				async for chunk in resp.aiter_bytes():
					content.extend(chunk)
					if len(content) > MAX_BYTES:
						logger.warning(f"Image too large: {url} (exceeded {MAX_BYTES} bytes)")
						raise HTTPException(status_code=413, detail="Image too large")
				# Validate Content-Type to prevent XSS/MIME sniffing
				upstream_content_type = resp.headers.get("content-type", "image/png").lower()
				if not upstream_content_type.startswith("image/"):
					logger.warning(f"Rejected non-image Content-Type: {upstream_content_type} for {url}")
					media_type = "image/png"
				else:
					media_type = upstream_content_type

				# Process watermark removal
				if media_type in ["image/png", "image/jpeg", "image/webp"]:
					processed_content = remove_gemini_watermark(bytes(content))
				else:
					processed_content = bytes(content)

				return Response(
					content=processed_content,
					media_type=media_type,
					headers={
						"Cross-Origin-Resource-Policy": "cross-origin",
						"Access-Control-Allow-Origin": "*",
						"Cache-Control": "public, max-age=86400",  # Cache for 24 hours
						"X-Content-Type-Options": "nosniff",
					},
				)
		except CurlHTTPError as e:
			status_code = int(getattr(getattr(e, "response", None), "status_code", 0) or 502)
			logger.error(f"Failed to fetch image: {status_code} for {url}")
			raise HTTPException(
				status_code=status_code,
				detail=f"Failed to fetch image: Google returned {status_code}",
			)
		except HTTPException:
			raise
		except Exception as e:
			logger.error(f"Proxy error: {str(e)}")
			raise HTTPException(status_code=500, detail="Internal proxy error")


@app.get("/")
async def root():
	"""根路径直接跳转到管理面板。"""
	return RedirectResponse(url="/admin", status_code=307)


if __name__ == "__main__":
	import uvicorn

	uvicorn.run("main:app", host=HOST, port=PORT, log_level="info")
