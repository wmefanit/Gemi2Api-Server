#!/usr/bin/env python3
"""vibe 测试的最小客户端驱动器：只负责「发请求 / 原样打印 / 记录历史」。

判读与工具执行由人（或充当客户端的模型）完成，脚本不做任何语义判断——
这是 gateway-vibe-testing skill 的要求：脚本只发 HTTP、打印响应、执行命令。

用法（WORKSPACE 是测试项目根，会话状态存 $WORKSPACE/.vibe/）：

    # 初始化会话
    python scripts/vibe_client.py init  --ws /tmp/vibe-xxx --system "..." --user "..."

    # 发一轮，原样打印响应（tool_calls 会展开成可读形式）
    python scripts/vibe_client.py send  --ws /tmp/vibe-xxx [--stream] [--no-parallel]

    # 把上一轮 assistant 消息写进历史
    python scripts/vibe_client.py assistant --ws /tmp/vibe-xxx

    # 回填一条真实工具结果
    python scripts/vibe_client.py tool --ws /tmp/vibe-xxx --call-id call_0 --content-file out.txt

    # 看当前历史
    python scripts/vibe_client.py show --ws /tmp/vibe-xxx
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

TOOLS = [
	{
		"type": "function",
		"function": {
			"name": "Bash",
			"description": "在用户机器上执行 shell 命令，返回 stdout、stderr 与退出码",
			"parameters": {
				"type": "object",
				"properties": {
					"command": {"type": "string", "description": "要执行的命令"},
					"cwd": {"type": "string", "description": "工作目录，默认项目根"},
				},
				"required": ["command"],
			},
		},
	},
	{
		"type": "function",
		"function": {
			"name": "Read",
			"description": "读取用户机器上的文件内容",
			"parameters": {
				"type": "object",
				"properties": {
					"path": {"type": "string", "description": "相对项目根或绝对路径"},
				},
				"required": ["path"],
			},
		},
	},
	{
		"type": "function",
		"function": {
			"name": "Write",
			"description": "写入文件（覆盖），返回写入字节数",
			"parameters": {
				"type": "object",
				"properties": {
					"path": {"type": "string"},
					"content": {"type": "string"},
				},
				"required": ["path", "content"],
			},
		},
	},
]


def state_dir(ws: str) -> pathlib.Path:
	path = pathlib.Path(ws).resolve() / ".vibe"
	path.mkdir(exist_ok=True)
	return path


def load_messages(ws: str) -> list[dict]:
	path = state_dir(ws) / "messages.json"
	if not path.exists():
		return []
	return json.loads(path.read_text(encoding="utf-8"))


def save_messages(ws: str, messages: list[dict]) -> None:
	(state_dir(ws) / "messages.json").write_text(
		json.dumps(messages, ensure_ascii=False, indent=1), encoding="utf-8"
	)


def api_key() -> str:
	env = pathlib.Path(".env")
	if env.exists():
		for line in env.read_text(encoding="utf-8", errors="replace").splitlines():
			if line.strip().startswith("API_KEY="):
				return line.split("=", 1)[1].strip().strip('"').strip("'")
	return ""


def post(base: str, payload: dict, key: str, stream: bool, timeout: float) -> tuple[str, float]:
	req = urllib.request.Request(
		base.rstrip("/") + "/v1/chat/completions",
		data=json.dumps(payload).encode(),
		headers={
			"Content-Type": "application/json",
			"Accept": "text/event-stream" if stream else "application/json",
			"Authorization": f"Bearer {key}",
		},
	)
	started = time.monotonic()
	try:
		with urllib.request.urlopen(req, timeout=timeout) as resp:
			raw = resp.read().decode(errors="replace")
			status = resp.status
	except urllib.error.HTTPError as exc:
		return f"HTTP {exc.code}\n{exc.read().decode(errors='replace')[:2000]}", time.monotonic() - started
	except Exception as exc:
		return f"TRANSPORT ERROR {exc!r}", time.monotonic() - started
	return raw, time.monotonic() - started


def render_nonstream(raw: str, seconds: float) -> dict:
	"""原样打印，再把 tool_calls 展开成可读块；返回归一化的 assistant 消息。"""
	try:
		data = json.loads(raw)
	except Exception:
		print(f"[{seconds:.1f}s] 响应不是 JSON：\n{raw[:2000]}")
		return {}
	choice = (data.get("choices") or [{}])[0]
	msg = choice.get("message") or {}
	calls = msg.get("tool_calls") or []
	print(f"[{seconds:.1f}s] finish_reason={choice.get('finish_reason')!r} "
		  f"tool_calls={len(calls)} body={len(raw)}B")
	content = (msg.get("content") or "").strip()
	if content:
		print("--- content ---")
		print(content)
	for idx, call in enumerate(calls):
		fn = call.get("function") or {}
		print(f"--- tool_call[{idx}] id={call.get('id')!r} name={fn.get('name')!r} ---")
		print(fn.get("arguments"))
	return msg


def render_stream(raw: str, seconds: float) -> dict:
	"""按 index 合并分片，原样打印每个 delta 再给合并结果。"""
	slots: dict[int, dict] = {}
	text: list[str] = []
	finish = ""
	deltas = 0
	for line in raw.splitlines():
		if not line.startswith("data: ") or line.strip() == "data: [DONE]":
			continue
		try:
			chunk = json.loads(line[6:])
		except Exception:
			continue
		for choice in chunk.get("choices") or []:
			if choice.get("finish_reason"):
				finish = choice["finish_reason"]
			delta = choice.get("delta") or {}
			if delta.get("content"):
				text.append(delta["content"])
			for call in delta.get("tool_calls") or []:
				deltas += 1
				idx = call.get("index")
				if idx is None:
					idx = len(slots)
				slot = slots.setdefault(idx, {"id": "", "name": "", "arguments": ""})
				if call.get("id"):
					slot["id"] = call["id"]
				fn = call.get("function") or {}
				if fn.get("name"):
					slot["name"] = fn["name"]
				if fn.get("arguments"):
					slot["arguments"] += fn["arguments"]
	calls = [
		{"id": slots[i]["id"] or f"call_{i}",
		 "type": "function",
		 "function": {"name": slots[i]["name"], "arguments": slots[i]["arguments"]}}
		for i in sorted(slots)
	]
	print(f"[{seconds:.1f}s] 流式 finish_reason={finish!r} tool_call 分片={deltas} "
		  f"合并后={len(calls)} body={len(raw)}B")
	body = "".join(text).strip()
	if body:
		print("--- content ---")
		print(body)
	for idx, call in enumerate(calls):
		fn = call["function"]
		print(f"--- tool_call[{idx}] id={call['id']!r} name={fn['name']!r} ---")
		print(fn["arguments"])
	return {"role": "assistant", "content": "".join(text), "tool_calls": calls}


def cmd_init(args) -> int:
	messages = []
	if args.system:
		messages.append({"role": "system", "content": args.system})
	messages.append({"role": "user", "content": args.user})
	save_messages(args.ws, messages)
	(state_dir(args.ws) / "meta.json").write_text(
		json.dumps({"model": args.model, "base": args.base}, ensure_ascii=False), encoding="utf-8"
	)
	print(f"会话已初始化：{len(messages)} 条消息 -> {args.ws}/.vibe/messages.json")
	return 0


def cmd_send(args) -> int:
	messages = load_messages(args.ws)
	meta_path = state_dir(args.ws) / "meta.json"
	meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
	payload = {
		"model": args.model or meta.get("model", "gemini-4-hydrogen-task"),
		"max_tokens": args.max_tokens,
		"messages": messages,
		"tools": TOOLS,
	}
	if args.no_parallel:
		payload["parallel_tool_calls"] = False
	if args.stream:
		payload["stream"] = True
	raw, seconds = post(args.base or meta.get("base", "http://127.0.0.1:18081"),
						payload, api_key(), args.stream, args.timeout)
	msg = render_stream(raw, seconds) if args.stream else render_nonstream(raw, seconds)
	(state_dir(args.ws) / "last_assistant.json").write_text(
		json.dumps(msg, ensure_ascii=False, indent=1), encoding="utf-8"
	)
	(state_dir(args.ws) / "last_raw.txt").write_text(raw, encoding="utf-8")
	return 0


def cmd_assistant(args) -> int:
	messages = load_messages(args.ws)
	path = state_dir(args.ws) / "last_assistant.json"
	msg = json.loads(path.read_text(encoding="utf-8"))
	if not msg:
		print("上一轮没有可追加的 assistant 消息")
		return 1
	entry = {"role": "assistant", "content": msg.get("content") or ""}
	if msg.get("tool_calls"):
		entry["tool_calls"] = msg["tool_calls"]
	messages.append(entry)
	save_messages(args.ws, messages)
	print(f"已追加 assistant（tool_calls={len(msg.get('tool_calls') or [])}），共 {len(messages)} 条")
	return 0


def cmd_tool(args) -> int:
	messages = load_messages(args.ws)
	if args.content_file:
		content = pathlib.Path(args.content_file).read_text(encoding="utf-8", errors="replace")
	else:
		content = args.content or ""
	messages.append({"role": "tool", "tool_call_id": args.call_id, "content": content})
	save_messages(args.ws, messages)
	print(f"已回填 tool[{args.call_id}] {len(content)}B，共 {len(messages)} 条")
	return 0


def cmd_show(args) -> int:
	messages = load_messages(args.ws)
	print(f"共 {len(messages)} 条消息")
	for idx, msg in enumerate(messages):
		role = msg.get("role")
		if role == "tool":
			head = (msg.get("content") or "").replace("\n", " ")[:80]
			print(f"  [{idx}] tool({msg.get('tool_call_id')}) {head}")
		elif role == "assistant":
			calls = msg.get("tool_calls") or []
			names = [(c.get("function") or {}).get("name") for c in calls]
			print(f"  [{idx}] assistant calls={names} content={(msg.get('content') or '')[:60]!r}")
		else:
			print(f"  [{idx}] {role} {(msg.get('content') or '')[:100]!r}")
	return 0


def main() -> int:
	parser = argparse.ArgumentParser()
	sub = parser.add_subparsers(dest="cmd", required=True)

	p_init = sub.add_parser("init")
	p_init.add_argument("--ws", required=True)
	p_init.add_argument("--system", default="")
	p_init.add_argument("--user", required=True)
	p_init.add_argument("--model", default="gemini-4-hydrogen-task")
	p_init.add_argument("--base", default="http://127.0.0.1:18081")
	p_init.set_defaults(func=cmd_init)

	p_send = sub.add_parser("send")
	p_send.add_argument("--ws", required=True)
	p_send.add_argument("--model", default="")
	p_send.add_argument("--base", default="")
	p_send.add_argument("--max-tokens", type=int, default=1500)
	p_send.add_argument("--timeout", type=float, default=300.0)
	p_send.add_argument("--stream", action="store_true")
	p_send.add_argument("--no-parallel", action="store_true")
	p_send.set_defaults(func=cmd_send)

	p_asst = sub.add_parser("assistant")
	p_asst.add_argument("--ws", required=True)
	p_asst.set_defaults(func=cmd_assistant)

	p_tool = sub.add_parser("tool")
	p_tool.add_argument("--ws", required=True)
	p_tool.add_argument("--call-id", required=True)
	p_tool.add_argument("--content", default="")
	p_tool.add_argument("--content-file", default="")
	p_tool.set_defaults(func=cmd_tool)

	p_show = sub.add_parser("show")
	p_show.add_argument("--ws", required=True)
	p_show.set_defaults(func=cmd_show)

	args = parser.parse_args()
	return args.func(args)


if __name__ == "__main__":
	sys.exit(main())
