"""工具协议回归：围栏解析、流式闸门、指令拼装。

这些用例不访问 Google，只钉住解析层的行为，供后续改动（契约注入位置、
话术拒绝、Task 下载）有回归闸门。
"""

import json

import gemini_tools as gt

TOOLS = [
	{
		"type": "function",
		"function": {
			"name": "run_command",
			"description": "run a shell command",
			"parameters": {"type": "object", "properties": {"command": {"type": "string"}}},
		},
	},
	{
		"type": "function",
		"function": {"name": "read_file", "parameters": {"type": "object"}},
	},
]


def fence(name: str, arguments: dict) -> str:
	return f"{gt.TOOL_FENCE_OPEN}\n{json.dumps({'name': name, 'arguments': arguments})}\n{gt.TOOL_FENCE_CLOSE}"


# ---------------------------------------------------------------------------
# 围栏解析
# ---------------------------------------------------------------------------


def test_parse_single_fence_keeps_prose():
	text = f"我先看一下目录。\n{fence('run_command', {'command': 'ls'})}\n"
	clean, calls = gt.parse_tool_calls(text)
	assert clean.strip() == "我先看一下目录。"
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "run_command"
	assert json.loads(calls[0]["function"]["arguments"]) == {"command": "ls"}


def test_parse_multiple_fences():
	text = fence("run_command", {"command": "ls"}) + "\n" + fence("read_file", {"path": "a.txt"})
	clean, calls = gt.parse_tool_calls(text)
	assert clean.strip() == ""
	assert [call["function"]["name"] for call in calls] == ["run_command", "read_file"]


def test_parse_inline_fence():
	# 模型有时把整个围栏写在一行里
	text = '```tool_call{"name": "read_file", "arguments": {"path": "b"}}```'
	_clean, calls = gt.parse_tool_calls(text)
	assert len(calls) == 1
	assert json.loads(calls[0]["function"]["arguments"]) == {"path": "b"}


def test_broken_tail_keeps_earlier_calls():
	"""尾块没闭合时，前面已解析的调用必须保留——否则整轮被判死。"""
	text = fence("run_command", {"command": "ls"}) + "\n```tool_call\n{\"name\": \"read_file\", \"argu"
	clean, calls = gt.parse_tool_calls(text)
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "run_command"
	# 未闭合部分原样留在正文里，方便上层发现异常
	assert "```tool_call" in clean


def test_unparseable_fence_dropped_from_text():
	text = "```tool_call\n{not json}\n```\n后面的话"
	clean, calls = gt.parse_tool_calls(text)
	assert calls == []
	assert "not json" not in clean
	assert "后面的话" in clean


def test_flat_arguments_fallback():
	text = '```tool_call\n{"name": "run_command", "command": "pwd"}\n```'
	_clean, calls = gt.parse_tool_calls(text)
	assert len(calls) == 1
	assert json.loads(calls[0]["function"]["arguments"]) == {"command": "pwd"}


def test_content_without_fence_untouched():
	clean, calls = gt.parse_tool_calls("普通回答，没有任何围栏。")
	assert clean == "普通回答，没有任何围栏。"
	assert calls == []


def test_unescaped_quotes_followed_by_comma_or_colon_inside_code():
	"""复盘 2026-12-04 真实失败样本：代码片段里 \"ARG\", expr 或 \"k\": 1 不得误判为 JSON 字符串结束。"""
	text = (
		'```tool_call\n'
		'{"name": "apply_patch", "arguments": {"input": "*** Begin Patch\\n'
		' def f():\n'
		' \tmonkeypatch.setattr(main, "TASK_CATCHUP_DB", str(tmp_path / "missing.sqlite"))\n'
		' \tcfg = {"tier": "PRO"}'
		'\\n*** End Patch"}}\n'
		'```'
	)
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(text)
	assert failures == []
	assert clean == ""
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "apply_patch"
	args = json.loads(calls[0]["function"]["arguments"])
	assert '"TASK_CATCHUP_DB"' in args["input"]
	assert '*** End Patch' in args["input"]


# ---------------------------------------------------------------------------
# tool_choice 与指令拼装
# ---------------------------------------------------------------------------


def test_parse_tool_choice():
	assert gt.parse_tool_choice("none") == ("none", "")
	assert gt.parse_tool_choice("required") == ("required", "")
	assert gt.parse_tool_choice(None) == ("auto", "")
	assert gt.parse_tool_choice({"type": "function", "function": {"name": "read_file"}}) == ("required", "read_file")


def test_instruction_absent_without_tools():
	assert gt.build_tools_instruction([], None) == ("", "")
	assert gt.build_tools_instruction(None, None) == ("", "")
	assert gt.build_tools_instruction(TOOLS, "none") == ("", "")


def test_instruction_lists_tool_names():
	top, bottom = gt.build_tools_instruction(TOOLS, None)
	assert "run_command" in top and "read_file" in top
	# 末尾锚点必须显式否认「没有工具 / 有调用额度」，这是话术产生的主因
	assert "never stop to explain" in bottom
	assert gt.TOOL_FENCE_OPEN in bottom


def test_forced_tool_only_lists_that_tool():
	top, _bottom = gt.build_tools_instruction(TOOLS, {"type": "function", "function": {"name": "read_file"}})
	assert "read_file" in top
	assert "run_command" not in top


# ---------------------------------------------------------------------------
# 流式闸门
# ---------------------------------------------------------------------------


def test_gate_never_leaks_fence_content():
	emitted = []
	gate = gt.ToolFenceGate(emitted.append)
	for chunk in ["先想", "一下```too", "l_call\n{\"name\"", ": \"run_command\"}", "\n```"]:
		gate.push(chunk)
	assert "".join(emitted) == "先想一下"
	clean, calls = gt.parse_tool_calls(gate.sent + "")
	assert calls == []  # 围栏内容从未下发，正文里也不该有调用
	assert clean == "先想一下"


def test_gate_remaining_after_final_text():
	emitted = []
	gate = gt.ToolFenceGate(emitted.append)
	gate.push("第一步")
	final = "第一步，然后结束"
	assert gate.remaining(final) == "，然后结束"
	assert gate.remaining("完全不同") == ""


def test_partial_prefix_len():
	assert gt.partial_prefix_len("abc```tool_c", "```tool_call") == len("```tool_c")
	# 三个反引号本身就是标记的前缀，必须扣住等下一帧，不能先发出去
	assert gt.partial_prefix_len("abc```", "```tool_call") == 3
	assert gt.partial_prefix_len("abc", "```tool_call") == 0


# ---------------------------------------------------------------------------
# 宽松解析与未解析落盘
# ---------------------------------------------------------------------------


def test_relaxed_parse_literal_newline_and_nested_backticks():
	"""字符串里夹真实换行（含嵌套 markdown ```）也能正常拆出 tool_calls。"""
	text = (
		'```tool_call\n'
		'{"name": "write", "arguments": {"content": "@dataclass(frozen=True)\n'
		'class StaticSection:\n'
		'```python\nprint(1)\n```", "file_path": "a.py"}}\n'
		'```'
	)
	clean, calls = gt.parse_tool_calls(text)
	assert clean == ""
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "write"
	args = json.loads(calls[0]["function"]["arguments"])
	assert args["file_path"] == "a.py"
	assert "class StaticSection:" in args["content"]
	assert "```python" in args["content"]


def test_relaxed_parse_invalid_escapes_trailing_commas_and_comments():
	text = (
		'``` tool_calls\n'
		'// leading comment\n'
		'{"name": "run_command", "arguments": {"command": "rg \\d+ C:\\work",},}\n'
		'```'
	)
	clean, calls = gt.parse_tool_calls(text)
	assert clean == ""
	assert len(calls) == 1
	args = json.loads(calls[0]["function"]["arguments"])
	assert args["command"] == r"rg \d+ C:\work"


def test_relaxed_parse_python_dict_multi_object_and_unescaped_quotes():
	py_text = "```tool_call\n{'name': 'read_file', 'arguments': {'path': 'a.txt'}}\n```"
	_, py_calls = gt.parse_tool_calls(py_text)
	assert len(py_calls) == 1 and json.loads(py_calls[0]["function"]["arguments"]) == {"path": "a.txt"}

	multi = (
		'```tool_call\n'
		'{"name": "read_file", "arguments": {"path": "1.txt"}}\n'
		'{"name": "read_file", "arguments": {"path": "2.txt"}}\n'
		'```'
	)
	_, multi_calls = gt.parse_tool_calls(multi)
	assert [json.loads(c["function"]["arguments"])["path"] for c in multi_calls] == ["1.txt", "2.txt"]

	inner_q = '```tool_call\n{"name": "run_command", "arguments": {"command": "echo "hello""}}\n```'
	_, q_calls = gt.parse_tool_calls(inner_q)
	assert len(q_calls) == 1 and json.loads(q_calls[0]["function"]["arguments"]) == {"command": 'echo "hello"'}


def test_record_unparsed_tool_call_writes_jsonl(tmp_path, monkeypatch):
	log_file = tmp_path / "unparsed.jsonl"
	monkeypatch.setenv("GEMINI_UNPARSED_TOOL_CALL_LOG", str(log_file))
	raw = "```tool_call\n{not json at all}\n```"
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(raw)
	assert clean == "" and calls == [] and len(failures) == 1
	gt.record_unparsed_tool_call(
		source="unit_test",
		request_id="req-1",
		model="gemini-4-hydrogen-task",
		cid="c_abc",
		failures=failures,
		raw_text=raw,
	)
	rows = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
	assert len(rows) == 1
	assert rows[0]["source"] == "unit_test"
	assert rows[0]["raw_text"] == raw
	assert rows[0]["failures"][0]["kind"] == "decode_failed"



def test_balance_brackets_repairs_missing_outer_brace():
	# 长参数收尾漏掉最外层 `}`：json 只报 "Expecting ',' delimiter" 指向末字符
	body = '{"name": "write", "arguments": {"content": "a\\nb", "file_path": "/tmp/a.py"}'
	assert body.count("{") == 2 and body.count("}") == 1
	balanced = gt._balance_json_brackets(body)
	assert balanced.count("{") == balanced.count("}")
	objs, err = gt._decode_tool_objects(body)
	assert err == ""
	assert gt.tool_call_name(objs[0]) == "write"
	assert json.loads(gt.tool_call_args(objs[0])) == {"content": "a\nb", "file_path": "/tmp/a.py"}


def test_balance_brackets_closes_truncated_string_and_dangling_colon():
	assert gt._balance_json_brackets('{"content": "abc') == '{"content": "abc"}'
	assert gt._balance_json_brackets('{"content":') == '{"content": null}'
	# 尾部半个转义序列要丢掉，不能补成合法转义
	assert gt._balance_json_brackets('{"content": "abc\\') == '{"content": "abc"}'


def test_balance_brackets_leaves_valid_json_untouched():
	good = '{"name": "write", "arguments": {"content": "x"}}'
	assert gt._balance_json_brackets(good) == good
	assert gt._balance_json_brackets('{"a": "}"}') == '{"a": "}"}'


def test_parse_long_write_call_missing_outer_brace():
	content = "\n".join(f"line{i} = {i}" for i in range(400))
	inner = json.dumps({"content": content, "file_path": "/tmp/big.py", "description": "d"})
	fence = "```tool_call\n" + '{"name": "write", "arguments": ' + inner + "\n```"
	clean, calls = gt.parse_tool_calls(fence)
	assert clean == ""
	assert len(calls) == 1 and calls[0]["function"]["name"] == "write"
	args = json.loads(calls[0]["function"]["arguments"])
	assert args["file_path"] == "/tmp/big.py"
	assert args["content"] == content


def test_parse_unclosed_fence_with_complete_tool_json():
	patch_body = "*** Begin Patch\n*** Update File: model.go\n@@\n\tID int64 `json:\"id\"`\n*** End Patch"
	payload = json.dumps({"id": "call_6", "name": "apply_patch", "arguments": {"input": patch_body}}, ensure_ascii=False)
	for suffix in ("", "\n", "\n``"):
		clean, calls, failures = gt.parse_tool_calls_with_diagnostics("```tool_call\n" + payload + suffix)
		assert clean == ""
		assert failures == []
		assert len(calls) == 1
		assert calls[0]["function"]["name"] == "apply_patch"
		assert json.loads(calls[0]["function"]["arguments"]) == {"input": patch_body}


def test_parse_unclosed_fence_rejects_truncated_json_or_trailing_prose():
	_, calls1, failures1 = gt.parse_tool_calls_with_diagnostics('```tool_call\n{"name": "apply_patch", "arguments": {"input": "abc')
	assert calls1 == []
	assert len(failures1) == 1 and failures1[0]["kind"] == "unclosed_fence"

	_, calls2, failures2 = gt.parse_tool_calls_with_diagnostics('```tool_call\n{"name": "write", "arguments": {}}\n后面还有普通正文')
	assert calls2 == []
	assert len(failures2) == 1 and failures2[0]["kind"] == "unclosed_fence"


def test_parse_unescaped_quotes_with_comments_and_hex_escape():
	"""代码内容含未转义双引号、// 注释与 \\x00 时，先修引号再修转义且不删注释。"""
	fence = (
		'```tool_call\n'
		'{"name": "write", "arguments": {"content": "package main\n'
		'import (\n\t"fmt"\n)\n'
		'// keep comment\n'
		'parts := strings.Split(s, "\\x00")\n", "file_path": "a.go"}}\n'
		'```'
	)
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(fence)
	assert clean == ""
	assert failures == []
	assert len(calls) == 1
	args = json.loads(calls[0]["function"]["arguments"])
	assert args["file_path"] == "a.go"
	assert '"fmt"' in args["content"]
	assert "// keep comment" in args["content"]
	assert "\\x00" in args["content"]


def test_parse_unescaped_quotes_comments_hex_and_missing_outer_brace():
	"""未转义双引号 + // 注释 + \\x00 + 漏写外层 } 组合出现时也能智能恢复。"""
	fence = (
		'```tool_call\n'
		'{"name": "write", "arguments": {"content": "package main\n'
		'import (\n\t"fmt"\n)\n'
		'// keep comment\n'
		'parts := strings.Split(s, "\\x00")\n", "file_path": "a.go"}\n'
		'```'
	)
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(fence)
	assert clean == ""
	assert failures == []
	assert len(calls) == 1
	args = json.loads(calls[0]["function"]["arguments"])
	assert args["file_path"] == "a.go"
	assert "// keep comment" in args["content"]
	assert "\\x00" in args["content"]


def test_recover_raw_command_text_with_unescaped_quotes_and_nested_fences():
	"""脚本正文没做 JSON 编码、且内含 ``` 时，仍按最后一个闭合围栏原样恢复。"""
	command = (
		"python3 - << 'EOF'\n"
		'import os\nbase = os.environ["PAPERCLIP_API_URL"].rstrip("/")\n'
		'print("```bash\n" + base + "\n```")\n'
		'EOF'
	)
	fence = '```tool_call\n{"name": "bash", "arguments": {"command": "' + command + '"}}\n```'
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(fence)
	assert clean == ""
	assert failures == []
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "bash"
	assert json.loads(calls[0]["function"]["arguments"]) == {"command": command}

def test_raw_command_recovery_rejects_prose_and_keeps_valid_json():
	"""散文不匹配工具外壳；合法 JSON 仍走常规解码，不进入原始正文兜底。"""
	prose = '```tool_call\n这是说明文字，不是工具调用\n```'
	_clean, calls, failures = gt.parse_tool_calls_with_diagnostics(prose)
	assert calls == []
	assert len(failures) == 1
	valid = '```tool_call\n' + json.dumps({"name": "run_command", "arguments": {"command": 'echo "ok"'}}) + '\n```'
	_clean, calls, failures = gt.parse_tool_calls_with_diagnostics(valid)
	assert failures == []
	assert json.loads(calls[0]["function"]["arguments"]) == {"command": 'echo "ok"'}


def test_replay_all_unparsed_tool_call_logs():
	"""回放本地记录的所有真实 tool_call 解析失败样例，确保无回归。"""
	from pathlib import Path

	log_path = Path(__file__).resolve().parent.parent / "secrets" / "unparsed_tool_calls.jsonl"
	if not log_path.exists():
		return
	replayed = 0
	for idx, line in enumerate(log_path.read_text(encoding="utf-8").splitlines(), 1):
		if not line.strip():
			continue
		entry = json.loads(line)
		raw = entry.get("raw_text", "")
		# 跳过普通说明文本里误触发的空反引号（里面没有 JSON 工具调用）
		if "{" not in raw:
			continue
		replayed += 1
		_clean, calls, failures = gt.parse_tool_calls_with_diagnostics(raw)
		assert len(calls) >= 1, f"line {idx} failed to parse: {failures}"
		assert failures == [], f"line {idx} had failures: {failures}"
	assert replayed >= 1


def test_parallel_tool_calls_instruction_and_multi_fence_parse():
	top_on, bottom_on = gt.build_tools_instruction(TOOLS)
	assert "multiple ```tool_call blocks" in top_on
	assert "Call at most one tool per turn" not in top_on
	assert "one or more independent blocks" in bottom_on

	top_off, bottom_off = gt.build_tools_instruction(TOOLS, parallel_tool_calls=False)
	assert "Call at most one tool per turn." in top_off
	assert "exactly one marker" in bottom_off

	reply = (
		'```tool_call\n{"name": "read_file", "arguments": {"path": "a.py"}}\n```\n'
		'```tool_call\n{"name": "read_file", "arguments": {"path": "b.py"}}\n```'
	)
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(reply)
	assert clean == ""
	assert failures == []
	assert len(calls) == 2
	assert [json.loads(c["function"]["arguments"])["path"] for c in calls] == ["a.py", "b.py"]


def test_recover_swallowed_tool_name_when_arguments_missing_closing_brace():
	fence = (
		'```tool_call\n'
		'{"arguments":{"action":"call","description":"读取截图","name":"capability"}\n'
		'```'
	)
	clean, calls, failures = gt.parse_tool_calls_with_diagnostics(fence)
	assert clean == ""
	assert failures == []
	assert len(calls) == 1
	assert calls[0]["function"]["name"] == "capability"
	assert json.loads(calls[0]["function"]["arguments"]) == {"action": "call", "description": "读取截图"}
