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


def test_link_alias_preserves_destination_and_prefers_exact_anchor():
	user = {'role': 'user', 'content': '链接在哪？'}
	followup = {'role': 'user', 'content': '再解释一下'}
	old = {'role': 'assistant', 'content': '[invalid URL](https://example.org/a)'}
	new = {'role': 'assistant', 'content': '[a](https://example.org/a)'}
	old_session = session(Transcript([user, old]).stamps, 'old')
	other_session = session(Transcript([user, old]).stamps, 'other')
	exact_session = session(Transcript([user, new]).stamps, 'exact')

	incoming = Transcript([user, new, followup])
	assert locate_tail(incoming, [old_session])[0] == old_session
	assert locate_tail(incoming, [old_session, exact_session])[0] == exact_session
	other_session['updated_at'] = 2
	assert locate_tail(incoming, [old_session, other_session])[3] == 'ambiguous_anchor'

	for content in ('[b](https://example.org/b)', '[a](https://example.org/a?different=1)',
					'[custom](https://example.org/a)', '[a](https://example.org/a) changed prose'):
		changed = {'role': 'assistant', 'content': content}
		assert locate_tail(Transcript([user, changed, followup]), [old_session])[0] is None


def test_link_alias_cannot_replace_a_tool_result_or_change_tool_arguments():
	user, assistant = tool_turn()
	assistant['content'] = '[invalid URL](https://example.org/a)'
	saved = session(Transcript([user, assistant]).stamps)
	repaired = {**assistant, 'content': '[a](https://example.org/a)'}
	result = {'role': 'tool', 'tool_call_id': 'c1', 'content': 'passed'}
	assert locate_tail(Transcript([user, repaired, result]), [saved])[0] == saved
	assert locate_tail(Transcript([user, repaired, {'role': 'user', 'content': 'next'}]), [saved])[0] is None
	assert not Transcript([assistant]).stamps[0].agrees(Transcript([{**repaired, 'tool_calls': []}]).stamps[0])
	changed_call = {**repaired['tool_calls'][0], 'function': {'name': 'Bash', 'arguments': '{"command": "pytest -q"}'}}
	assert not Transcript([assistant]).stamps[0].agrees(Transcript([{**repaired, 'tool_calls': [changed_call]}]).stamps[0])
