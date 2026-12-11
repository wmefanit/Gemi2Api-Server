"""锚点匹配：工具轮之后的续接判定。"""
from task_transcript import Transcript, digest, locate_tail, normalize_messages_for_hash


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


def test_inline_image_is_part_of_anchor_and_same_bytes_match():
	def user(data_url):
		return {'role': 'user', 'content': [
			{'type': 'text', 'text': '看这张图'},
			{'type': 'image_url', 'image_url': {'url': data_url, 'filename': 'screen.png'}},
		]}

	first = Transcript([user('data:image/png;base64,ZmFrZQ=='),
		{'role': 'assistant', 'content': '图里有一个按钮'}])
	reencoded = Transcript([user('data:image/png;base64,ZmFr\nZQ=='),
		{'role': 'assistant', 'content': '图里有一个按钮'}])
	different = Transcript([user('data:image/png;base64,b3RoZXI='),
		{'role': 'assistant', 'content': '图里有一个按钮'}])

	assert first.stamps[0].agrees(reencoded.stamps[0])
	assert not first.stamps[0].agrees(different.stamps[0])

	old = session(first.stamps, 'image-session')
	followup = {'role': 'user', 'content': '左下角是什么？'}
	matched, offset, _, reason = locate_tail(Transcript([user('data:image/png;base64,ZmFrZQ=='),
		{'role': 'assistant', 'content': '图里有一个按钮'}, followup]), [old])
	assert matched == old and offset == 2 and reason == 'tail_match'
	changed, _, _, _ = locate_tail(Transcript([user('data:image/png;base64,b3RoZXI='),
		{'role': 'assistant', 'content': '图里有一个按钮'}, followup]), [old])
	assert changed is None


def test_inline_attachment_request_hash_uses_decoded_bytes_not_url_spelling():
	def message(data_url):
		return {'role': 'user', 'content': [
			{'type': 'text', 'text': '看这张图'},
			{'type': 'image_url', 'image_url': {'url': data_url, 'filename': 'screen.png'}},
		]}

	compact = message('data:image/png;base64,ZmFrZQ==')
	wrapped = message('data:image/png;base64,ZmFr\nZQ==')
	unpadded = message('data:image/png;base64,ZmFrZQ')
	other = message('data:image/png;base64,b3RoZXI=')
	assert digest(normalize_messages_for_hash([compact])) == digest(normalize_messages_for_hash([wrapped]))
	assert digest(normalize_messages_for_hash([compact])) == digest(normalize_messages_for_hash([unpadded]))
	assert digest(normalize_messages_for_hash([compact])) != digest(normalize_messages_for_hash([other]))
	assert 'ZmFr' not in str(Transcript([compact]).stamps[0].to_json())
	renamed = message('data:image/png;base64,ZmFrZQ==')
	renamed['content'][1]['image_url']['filename'] = 'different.png'
	assert digest(normalize_messages_for_hash([compact])) != digest(normalize_messages_for_hash([renamed]))
	assert not Transcript([compact]).stamps[0].agrees(Transcript([renamed]).stamps[0])


def test_attachment_order_and_mime_are_part_of_anchor_identity():
	first = {
		'role': 'user',
		'content': [
			{'type': 'text', 'text': 'compare'},
			{'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,YQ=='}},
			{'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,Yg=='}},
		],
	}
	reversed_images = {**first, 'content': [*first['content'][:1], *reversed(first['content'][1:])]}
	different_mime = {**first, 'content': [*first['content'][:1],
		{'type': 'image_url', 'image_url': {'url': 'data:image/jpeg;base64,YQ=='}}, first['content'][2]]}
	stamp = Transcript([first]).stamps[0]
	assert not stamp.agrees(Transcript([reversed_images]).stamps[0])
	assert not stamp.agrees(Transcript([different_mime]).stamps[0])


def test_input_audio_block_is_extracted_as_audio_attachment():
	from task_transcript import extract_attachments

	attachments = extract_attachments({'role': 'user', 'content': [
		{'type': 'text', 'text': '听一下'},
		{'type': 'input_audio', 'input_audio': {'data': 'YXVkaW8=', 'format': 'wav'}},
	]})
	assert len(attachments) == 1
	item = attachments[0]
	assert item['type'] == 'file'
	assert item['mime'] == 'audio/wav'
	assert item['filename'] == 'audio.wav'
	assert item['data'] == b'audio'


def test_input_audio_identity_tracks_bytes_and_format():
	from task_transcript import extract_attachments

	def ident(data, fmt):
		return extract_attachments({'role': 'user', 'content': [
			{'type': 'input_audio', 'input_audio': {'data': data, 'format': fmt}}]})[0]['identity']

	assert ident('YXVkaW8=', 'wav') != ident('YXVkaW8=', 'mp3')
	assert ident('YXVkaW8=', 'wav') != ident('b3RoZXI=', 'wav')


def test_input_audio_without_data_is_rejected():
	import pytest

	from task_transcript import extract_attachments

	with pytest.raises(ValueError):
		extract_attachments({'role': 'user', 'content': [
			{'type': 'input_audio', 'input_audio': {'format': 'wav'}}]})


def test_input_audio_is_hashed_by_identity():
	normalized = normalize_messages_for_hash([{'role': 'user', 'content': [
		{'type': 'text', 'text': '听'},
		{'type': 'input_audio', 'input_audio': {'data': 'YXVkaW8=', 'format': 'wav'}},
	]}])
	assert normalized[0]['content'][1]['type'] == 'input_audio'
	assert 'attachment_identity' in normalized[0]['content'][1]
