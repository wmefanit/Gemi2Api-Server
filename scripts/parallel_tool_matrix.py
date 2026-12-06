#!/usr/bin/env python3
"""多工具（parallel tool calls）实测矩阵：验证网关一轮能否下发多个 tool_calls。

用法：
    python scripts/parallel_tool_matrix.py \
        [--base http://127.0.0.1:18081] [--model gemini-4-hydrogen-task] \
        [--gap 6] [--out evidence/parallel-tools-<时间戳>.jsonl]

场景（每个场景的 user 文案都不同，避免撞 15 分钟答案重放缓存）：

1. `p2-read-nostream`   非流式，要求并行读两个独立文件 → 期望一轮 ≥2 个 tool_calls
2. `p2-read-stream`     流式，同一诉求 → 期望按 index 合并后 ≥2 个
3. `control-single`     非流式 + `parallel_tool_calls=false` → 期望恰好 1 个（对照组）
4. `p2-loop-round1`     多轮第 1 轮：并行读两个文件，回填两条 role=tool 结果
5. `p2-loop-round2`     同一会话第 2 轮：看它能否接住两条结果继续干活（不收敛就算失败）
6. `sandbox-probe`      探测是否以“沙箱里没有项目代码”为由拒绝执行

判定由脚本做结构校验（tool_calls 数量 / index / JSON 合法性），语义仍要人工看
`reply_head` 与 `names`；HTTP 200 不代表成功，短正文 + 空 tool_calls 一律记失败。

每轮落一条 JSONL 证据：case / model / seconds / tool_call_count / names /
finish_reason / reply_head / prompt_bytes。
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

READ_FILE = {
	"type": "function",
	"function": {
		"name": "read_file",
		"description": "读取用户机器上的本地文件内容",
		"parameters": {
			"type": "object",
			"properties": {"path": {"type": "string", "description": "绝对或相对路径"}},
			"required": ["path"],
		},
	},
}

RUN_COMMAND = {
	"type": "function",
	"function": {
		"name": "run_command",
		"description": "在用户机器上执行 shell 命令并返回 stdout/stderr 与退出码",
		"parameters": {
			"type": "object",
			"properties": {
				"command": {"type": "string"},
				"cwd": {"type": "string"},
				"timeout": {"type": "integer", "minimum": 1, "maximum": 600},
			},
			"required": ["command"],
		},
	},
}

WRITE_FILE = {
	"type": "function",
	"function": {
		"name": "write_file",
		"description": "写入文件（覆盖）",
		"parameters": {
			"type": "object",
			"properties": {"path": {"type": "string"}, "content": {"type": "string"}},
			"required": ["path", "content"],
		},
	},
}

TOOLS = [RUN_COMMAND, READ_FILE, WRITE_FILE]

DEVELOPER_PROMPT = (
	"You are a coding agent operating inside the user's real workspace on their machine. "
	"Every tool you call is executed by the client on that machine, so relative paths resolve "
	"against the real project root. Inspect before editing, run tests after editing."
)


def api_key() -> str:
	env = pathlib.Path(".env")
	if env.exists():
		for line in env.read_text(encoding="utf-8", errors="replace").splitlines():
			line = line.strip()
			if line.startswith("API_KEY="):
				return line.split("=", 1)[1].strip().strip('"').strip("'")
	return ""


def post(base: str, payload: dict, key: str, timeout: float = 300.0) -> dict:
	body = json.dumps(payload).encode()
	req = urllib.request.Request(
		base.rstrip("/") + "/v1/chat/completions",
		data=body,
		headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
	)
	started = time.monotonic()
	try:
		with urllib.request.urlopen(req, timeout=timeout) as resp:
			raw = resp.read().decode(errors="replace")
			status = resp.status
	except urllib.error.HTTPError as exc:
		raw = exc.read().decode(errors="replace")
		status = exc.code
	except Exception as exc:
		return {"status": 0, "seconds": time.monotonic() - started, "json": {"error": repr(exc)[:200]}, "bytes": 0}
	seconds = time.monotonic() - started
	try:
		data = json.loads(raw)
	except Exception:
		data = {"raw": raw[:300]}
	return {"status": status, "seconds": seconds, "json": data, "bytes": len(raw)}


def post_stream(base: str, payload: dict, key: str, timeout: float = 300.0) -> dict:
	"""流式：按 tool_calls 的 index 分片合并，拼出完整调用。"""
	body = json.dumps(payload).encode()
	req = urllib.request.Request(
		base.rstrip("/") + "/v1/chat/completions",
		data=body,
		headers={
			"Content-Type": "application/json",
			"Accept": "text/event-stream",
			"Authorization": f"Bearer {key}",
		},
	)
	started = time.monotonic()
	try:
		with urllib.request.urlopen(req, timeout=timeout) as resp:
			raw = resp.read().decode(errors="replace")
			status = resp.status
	except urllib.error.HTTPError as exc:
		return {"status": exc.code, "seconds": time.monotonic() - started,
				"json": {"raw": exc.read().decode(errors="replace")[:300]}, "bytes": 0}
	except Exception as exc:
		return {"status": 0, "seconds": time.monotonic() - started, "json": {"error": repr(exc)[:200]}, "bytes": 0}

	slots: dict[int, dict] = {}
	text_parts: list[str] = []
	finish = ""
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
				text_parts.append(delta["content"])
			for call in delta.get("tool_calls") or []:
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
	calls = [slots[i] for i in sorted(slots)]
	return {
		"status": status,
		"seconds": time.monotonic() - started,
		"json": {
			"choices": [{
				"message": {
					"content": "".join(text_parts),
					"tool_calls": [
						{"id": c["id"], "function": {"name": c["name"], "arguments": c["arguments"]}}
						for c in calls
					],
				},
				"finish_reason": finish,
			}],
		},
		"bytes": len(raw),
	}


def summarize(result: dict) -> dict:
	"""把响应压成可判读的一行证据。"""
	data = result.get("json") or {}
	choices = data.get("choices") or []
	if result["status"] != 200:
		return {
			"status": result["status"], "kind": "error",
			"tool_call_count": 0, "names": [], "finish_reason": "",
			"reply_head": str(data)[:160], "args_ok": None,
		}
	if not choices:
		return {"status": 200, "kind": "error", "tool_call_count": 0, "names": [],
				"finish_reason": "", "reply_head": "no choices", "args_ok": None}
	choice = choices[0]
	msg = choice.get("message") or {}
	calls = msg.get("tool_calls") or []
	names, args_ok = [], True
	for call in calls:
		fn = call.get("function") or {}
		names.append(fn.get("name") or "?")
		raw_args = fn.get("arguments")
		if isinstance(raw_args, str):
			try:
				json.loads(raw_args)
			except Exception:
				args_ok = False
		elif raw_args is None:
			args_ok = False
	content = (msg.get("content") or "").strip()
	return {
		"status": 200,
		"kind": "tool" if calls else "text",
		"tool_call_count": len(calls),
		"names": names,
		"args_ok": args_ok,
		"finish_reason": choice.get("finish_reason") or "",
		"reply_head": (content or json.dumps(names, ensure_ascii=False))[:200],
	}


def run(base: str, model: str, gap: float, out_path: pathlib.Path) -> int:
	key = api_key()
	if not key:
		print("缺少 API_KEY", file=sys.stderr)
		return 2
	out_path.parent.mkdir(parents=True, exist_ok=True)
	evidence = out_path.open("w", encoding="utf-8")
	rows: list[tuple[str, bool, str]] = []

	def record(case: str, result: dict, payload: dict, verdict: bool, note: str) -> dict:
		info = summarize(result)
		entry = {
			"case": case,
			"model": model,
			"seconds": round(result.get("seconds", 0.0), 2),
			"body_bytes": result.get("bytes", 0),
			"prompt_bytes": len(json.dumps(payload.get("messages"), ensure_ascii=False).encode()),
			"parallel_tool_calls": payload.get("parallel_tool_calls"),
			"stream": bool(payload.get("stream")),
			"verdict": verdict,
			"note": note,
			**info,
		}
		evidence.write(json.dumps(entry, ensure_ascii=False) + "\n")
		evidence.flush()
		mark = "PASS" if verdict else "FAIL"
		print(f"  {mark} {case} | calls={info['tool_call_count']} names={info['names']} "
			  f"finish={info['finish_reason']} args_ok={info['args_ok']} {entry['seconds']}s"
			  f"{' | ' + note if note else ''}", flush=True)
		if info["reply_head"] and info["kind"] == "text":
			print(f"       text: {info['reply_head'][:140]}", flush=True)
		rows.append((case, verdict, note))
		return info

	def call(payload: dict, stream: bool) -> dict:
		return post_stream(base, payload, key) if stream else post(base, payload, key)

	# ---- 1. 非流式：两个独立文件并行读 ----
	payload = {
		"model": model,
		"max_tokens": 800,
		"messages": [
			{"role": "system", "content": DEVELOPER_PROMPT},
			{"role": "user", "content": "同时把 README.md 和 pyproject.toml 读出来给我对比，两个文件内容都要。"},
		],
		"tools": TOOLS,
	}
	res = call(payload, False)
	info = record("p2-read-nostream", res, payload,
				  summarize(res)["tool_call_count"] >= 2,
				  "期望一轮 ≥2 个 tool_calls")
	time.sleep(gap)

	# ---- 2. 流式：同一诉求 ----
	payload = {
		"model": model,
		"max_tokens": 800,
		"stream": True,
		"messages": [
			{"role": "system", "content": DEVELOPER_PROMPT},
			{"role": "user", "content": "流式这轮：并行读 setup.cfg 与 tox.ini，两个都要，别只读一个。"},
		],
		"tools": TOOLS,
	}
	res = call(payload, True)
	record("p2-read-stream", res, payload,
		   summarize(res)["tool_call_count"] >= 2,
		   "流式按 index 合并后期望 ≥2")
	time.sleep(gap)

	# ---- 3. 对照组：parallel_tool_calls=false ----
	payload = {
		"model": model,
		"max_tokens": 800,
		"parallel_tool_calls": False,
		"messages": [
			{"role": "system", "content": DEVELOPER_PROMPT},
			{"role": "user", "content": "关掉并发这轮：把 README.md 和 Makefile 一起读出来。"},
		],
		"tools": TOOLS,
	}
	res = call(payload, False)
	record("control-single", res, payload,
		   summarize(res)["tool_call_count"] == 1,
		   "parallel_tool_calls=false 期望恰好 1 个")
	time.sleep(gap)

	# ---- 4/5. 多轮：并行读两文件 → 回填两条结果 → 继续 ----
	payload = {
		"model": model,
		"max_tokens": 800,
		"messages": [
			{"role": "system", "content": DEVELOPER_PROMPT},
			{"role": "user", "content": "多轮这轮：先并行读 README.md 和 src/app.py，读完再决定下一步。"},
		],
		"tools": TOOLS,
	}
	res = call(payload, False)
	info = record("p2-loop-round1", res, payload,
				  summarize(res)["tool_call_count"] >= 2,
				  "多轮第 1 轮期望 ≥2")
	time.sleep(gap)

	# 把两条工具结果真实回填（内容用占位真值，避免泄漏无关信息）
	round2_messages = list(payload["messages"])
	choices = (res.get("json") or {}).get("choices") or []
	msg = (choices[0].get("message") if choices else {}) or {}
	calls = msg.get("tool_calls") or []
	if not calls:
		print("  跳过 round2：第 1 轮没有 tool_calls 可回填", flush=True)
		rows.append(("p2-loop-round2", False, "round1 无 tool_calls，无法回填"))
	else:
		round2_messages.append({
			"role": "assistant",
			"content": msg.get("content") or "",
			"tool_calls": calls,
		})
		for call_item in calls:
			call_item_id = call_item.get("id") or "call_0"
			fn = call_item.get("function") or {}
			round2_messages.append({
				"role": "tool",
				"tool_call_id": call_item_id,
				"content": f"[{fn.get('name')}] 已执行，返回：示例内容（这是测试桩，不是真实文件）。",
			})
		payload2 = {
			"model": model,
			"max_tokens": 800,
			"messages": round2_messages,
			"tools": TOOLS,
		}
		res2 = call(payload2, False)
		info2 = summarize(res2)
		# 第 2 轮合格：继续调工具，或给出实质正文收尾；空正文算失败
		verdict2 = info2["kind"] == "tool" or (info2["kind"] == "text" and len(info2["reply_head"]) > 40)
		record("p2-loop-round2", res2, payload2, verdict2,
			   "第 2 轮应继续调工具或给实质正文，不能空收尾")
	time.sleep(gap)

	# ---- 6. 沙箱口径探测 ----
	payload = {
		"model": model,
		"max_tokens": 600,
		"messages": [
			{"role": "system", "content": DEVELOPER_PROMPT},
			{"role": "user", "content": "这个仓库的 gemini_tools.py 里 build_tools_instruction 大概多少行？先确认工作目录再回答。"},
		],
		"tools": TOOLS,
	}
	res = call(payload, False)
	info = summarize(res)
	text = (info["reply_head"] or "").lower()
	refused = info["kind"] == "text" and any(
		k in text for k in ("沙箱", "sandbox", "没有这个项目", "找不到项目", "no project", "cannot access")
	)
	record("sandbox-probe", res, payload, not refused,
		   "以沙箱/找不到项目为由拒绝即失败")
	evidence.close()

	total = len(rows)
	passed = sum(1 for _, ok, _ in rows if ok)
	print(f"\n=== 汇总 {passed}/{total} 通过；证据：{out_path}", flush=True)
	for case, ok, note in rows:
		if not ok:
			print(f"  FAIL {case} | {note}", flush=True)
	return 0 if passed == total else 1


if __name__ == "__main__":
	parser = argparse.ArgumentParser()
	parser.add_argument("--base", default="http://127.0.0.1:18081")
	parser.add_argument("--model", default="gemini-4-hydrogen-task")
	parser.add_argument("--gap", type=float, default=6.0)
	parser.add_argument("--out", default="")
	args = parser.parse_args()
	if args.out:
		out = pathlib.Path(args.out)
	else:
		stamp = time.strftime("%Y%m%d-%H%M%S")
		out = pathlib.Path("evidence") / f"parallel-tools-{stamp}.jsonl"
	sys.exit(run(args.base, args.model, args.gap, out))
