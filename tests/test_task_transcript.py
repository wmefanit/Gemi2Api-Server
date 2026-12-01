"""锚点匹配：工具轮之后的续接判定。"""
from task_transcript import Transcript, locate_tail


def session(tail, key='s1'):
	return {'session_key': key, 'tail': tail, 'metadata': ['c_1', 'r_1', 'rc_1'],
			'pending': None, 'receipt': None, 'configuration': {}, 'updated_at': 1}


def tool_turn():
	return [
		{'role': 'user', 'content': '跑一下测试'},
		{'role': 'assistant', 'content': None, 'tool_calls': [
			{'id': 'c1', 'type': 'function', 'function': {'name': 'Bash', 'arguments': '{"command": "pytest"}'}}]},
	]


def test_tool_result_right_after_tool_call_resumes_same_session():
	"""客户端在工具调用后补上了结果，就该续在原会话上。"""
	saved = Transcript(tool_turn()).stamps
	incoming = [
		*tool_turn(),
		{'role': 'tool', 'tool_call_id': 'c1', 'content': 'exit=0\n2 passed'},
		{'role': 'assistant', 'content': '测试全绿'},
		{'role': 'user', 'content': '再跑一次'},
	]
	head, offset, size, reason = locate_tail(Transcript(incoming), [session(saved)])
	assert head is not None and reason == 'tail_match', (reason, size)
	assert offset == 2, offset


def test_missing_tool_result_opens_new_session():
	"""客户端丢了工具结果、直接接用户消息：不能接在旧会话后面。"""
	saved = Transcript(tool_turn()).stamps
	incoming = [*tool_turn(), {'role': 'user', 'content': '换个问题'}]
	head, offset, size, reason = locate_tail(Transcript(incoming), [session(saved)])
	assert head is None and reason == 'anchor_miss', (reason, size)
