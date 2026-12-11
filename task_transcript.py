"""为 Task 续接构造与模型和工具配置无关的有序消息锚点。"""
import hashlib
import json
import re
import base64
from collections import defaultdict
from dataclasses import dataclass
from itertools import product

from gemini_markdown import link_label_variants


MIN_ANCHOR_MESSAGES = 2
# 客户端改写过的历史只能靠最近几轮确认；匹配太短时不做续接，改由上层另开会话。
CONFLICT_MIN_ANCHOR = 3
MAX_STORED_MESSAGES = 128
INSTRUCTION_ROLES = {'system', 'developer'}
# 仅剥离开头的思考块，保留回复正文中间的同名字面标签。上游有几种写法都要认：
# 独占多行、`<think> 一句话 </think>` 行内、以及客户端截断后没有闭合标签的残块。
THOUGHT_PREFIX = re.compile(
    r'\A\s*<think\b[^>]*>(?:[\s\S]*?</think\s*>|[\s\S]*?(?=\n[^\S\n]*\n|\Z))',
    re.IGNORECASE,
)
# OpenaiGateway 会给只有 tool_calls 的空 assistant 正文补这段占位文案。
EMPTY_TOOL_CONTENT = '正执行工具'
# 客户端会把工具轮的占位正文渲染成「工具名:正执行工具」再回传。
TOOL_LABEL_CONTENT = re.compile(r'\A[^\n:：]{1,40}[:：]\s*' + re.escape(EMPTY_TOOL_CONTENT) + r'\Z')
# 客户端每轮重写历史里的 user 消息：新的提示补充拼进来、旧的裁掉。
# 这些块和对话内容无关，只有正文才是用户真正说过的话。
#
# 两类分开处理，都不写死标签名——客户端随时会加新标记
# （<agent>、<runtime-memory-file> 都是这么漏出来的）：
#   1. 成对/自闭合标签：可能在任意位置，整块删
#   2. 独占一行的方括号块或 §：补充块总追加在末尾，从它开始截断
TAG_BLOCK = re.compile(
    r'<([a-zA-Z][\w:-]*)(?:\s[^>]*?)?>.*?</\1>'
    r'|<[a-zA-Z][\w:-]*(?:\s[^>]*?)?/>',
    re.DOTALL,
)
TAIL_MARKER = re.compile(r'^\s*(?:\[[^\[\]]*\]|§)\s*$', re.MULTILINE)


def _visible(text):
    return THOUGHT_PREFIX.sub('', text, count=1).strip()


def _normalized_text(text):
    """折叠空白符，容忍客户端对普通文本响应做换行/空格微调。"""
    return ' '.join(_visible(text).split())


def _stable_head(text):
    """去掉客户端每轮改写的补充块之后的正文。"""
    text = TAG_BLOCK.sub('', text)
    match = TAIL_MARKER.search(text)
    if match:
        text = text[:match.start()]
    return text.strip()


def _canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _text(content):
    if content is None:
        return ''
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        text = []
        for part in content:
            if not isinstance(part, dict):
                raise ValueError('Invalid message content part')
            if part.get('type') in {'text', 'input_text', 'output_text'} and isinstance(part.get('text'), str):
                text.append(part['text'])
            elif part.get('type') in {'image_url', 'file', 'input_file', 'document', 'input_audio'}:
                continue
            else:
                raise ValueError('Unsupported cross-gateway message content part')
        return '\n'.join(text)
    raise ValueError('Cross-gateway matching currently requires text-only messages')


def extract_attachments(message):
    """Decode supported inline data-URL attachments without persisting their bytes."""
    content = message.get('content')
    if not isinstance(content, list):
        return []
    attachments = []
    for part in content:
        if not isinstance(part, dict):
            continue
        kind = part.get('type')
        if kind == 'image_url':
            descriptor = part.get('image_url') or {}
            data_url = descriptor.get('url') if isinstance(descriptor, dict) else None
            filename = descriptor.get('filename') if isinstance(descriptor, dict) else None
            attachment_type = 'image'
        elif kind in {'file', 'input_file', 'document'}:
            descriptor = part.get(kind) or {}
            data_url = (descriptor.get('file_data') or descriptor.get('data') or descriptor.get('content')
                        if isinstance(descriptor, dict) else None)
            filename = (descriptor.get('filename') or descriptor.get('name')
                        if isinstance(descriptor, dict) else None)
            attachment_type = 'file'
        elif kind == 'input_audio':
            # OpenAI 音频块：裸 base64 + format，没有 data URL 头，这里补成统一的 data URL。
            descriptor = part.get('input_audio') or {}
            raw = descriptor.get('data') if isinstance(descriptor, dict) else None
            fmt = re.sub(r'[^a-z0-9]', '', str(descriptor.get('format') or 'wav').lower()) if isinstance(descriptor, dict) else ''
            filename = descriptor.get('filename') if isinstance(descriptor, dict) else None
            data_url = f'data:audio/{fmt or "wav"};base64,{raw}' if isinstance(raw, str) and raw.strip() else None
            filename = str(filename or f'audio.{fmt or "wav"}')
            attachment_type = 'file'
        else:
            continue
        if not isinstance(data_url, str) or not data_url.startswith('data:') or ',' not in data_url:
            raise ValueError('Inline attachment must include a data URL with file contents')
        header, payload = data_url.split(',', 1)
        if ';base64' not in header.lower():
            raise ValueError('Inline attachment data URL must use base64 encoding')
        mime = header[5:].split(';', 1)[0].strip().lower()
        if not mime or '/' not in mime:
            raise ValueError('Inline attachment data URL has no valid MIME type')
        if attachment_type == 'image' and not mime.startswith('image/'):
            raise ValueError('image_url attachment must use an image MIME type')
        try:
            encoded = re.sub(r'\s+', '', payload)
            if len(encoded) % 4 == 1:
                raise ValueError('invalid base64 length')
            data = base64.b64decode(encoded + '=' * (-len(encoded) % 4), altchars=b'-_', validate=True)
        except (ValueError, base64.binascii.Error) as error:
            raise ValueError('Inline attachment contains invalid base64 data') from error
        filename = str(filename or ('image' if attachment_type == 'image' else 'attachment'))
        filename = filename.replace('\\', '/').rsplit('/', 1)[-1].strip() or 'attachment'
        content_hash = hashlib.sha256(data).hexdigest()
        identity = digest([attachment_type, mime, filename, content_hash])
        attachments.append({
            'type': attachment_type,
            'mime': mime,
            'filename': filename,
            'data': data,
            'content_hash': content_hash,
            'identity': identity,
        })
    return attachments


def normalize_messages_for_hash(messages):
    """Hash attachment bytes by identity, not by their data-URL serialization."""
    normalized = []
    for message in messages:
        item = dict(message)
        content = item.get('content')
        if isinstance(content, list):
            attachments = iter(extract_attachments(message))
            normalized_parts = []
            for part in content:
                if isinstance(part, dict) and part.get('type') in {'image_url', 'file', 'input_file', 'document', 'input_audio'}:
                    attachment = next(attachments)
                    normalized_parts.append({'type': part.get('type'), 'attachment_identity': attachment['identity']})
                else:
                    normalized_parts.append(part)
            item['content'] = normalized_parts
        normalized.append(item)
    return normalized


@dataclass(frozen=True)
class Stamp:
    semantic: str
    fallback: str
    legacy: str = ''
    #: 仅 user 消息有值：去掉客户端每轮改写的补充块后的正文摘要。
    head: str = ''
    #: assistant 带了工具调用：客户端若没回工具结果，就不能接到这段之后。
    tool_turn: bool = False
    #: 只允许占位链接标题变化，URL、其余正文和工具参数仍参与匹配。
    link_aliases: tuple[str, ...] = ()
    attachment: str = ''

    def agrees(self, other, *, allow_link_label=True):
        if self.attachment != other.attachment:
            return False
        if self.semantic and other.semantic:
            if (self.semantic == other.semantic or self.legacy == other.semantic
                    or other.legacy == self.semantic):
                return True
            if self.head and self.head == other.head:
                return True
            if (not self.tool_turn and not other.tool_turn
                    and self.fallback and self.fallback == other.fallback):
                return True
            return bool(allow_link_label and self.tool_turn == other.tool_turn and (
                self.semantic in other.link_aliases or other.semantic in self.link_aliases
                or any(alias in other.link_aliases for alias in self.link_aliases)
            ))
        return bool(self.fallback and self.fallback == other.fallback)

    def keys(self):
        return tuple(key for key in (self.semantic, self.fallback, self.legacy, self.head,
                                     self.attachment, *self.link_aliases) if key)

    def to_json(self, *, include_link_label=True):
        value = {'semantic': self.semantic, 'fallback': self.fallback, 'head': self.head,
                 'tool_turn': self.tool_turn}
        if include_link_label and self.link_aliases:
            value['link_aliases'] = self.link_aliases
        if self.attachment:
            value['attachment'] = self.attachment
        return value

    @classmethod
    def from_json(cls, value):
        aliases = tuple(value.get('link_aliases', ()))
        if value.get('link_label'):
            aliases += (value['link_label'],)
        return cls(value['semantic'], value['fallback'], '', value.get('head', ''),
                   bool(value.get('tool_turn')), aliases, value.get('attachment', ''))


def _tool_calls(message):
    calls = []
    ids = set()
    for index, call in enumerate(message.get('tool_calls') or []):
        call_id = call.get('id')
        function = call.get('function') or {}
        name, arguments = function.get('name'), function.get('arguments') or '{}'
        if isinstance(arguments, str):
            arguments = json.loads(arguments)
        if (not isinstance(call_id, str) or not call_id or call_id in ids
                or not isinstance(name, str) or not name or not isinstance(arguments, dict)):
            raise ValueError('Invalid or duplicate assistant tool call')
        ids.add(call_id)
        calls.append((call_id, [index, name, arguments]))
    return calls


class Transcript:
    """Conversation semantics omit mutable client config and normalize opaque tool-call ids."""

    def __init__(self, messages):
        self.messages = messages
        self.stamps = []
        self.message_indices = []
        self.blocks = []
        self.attachments = []
        self.instructions = []
        self.unpaired = set()
        calls_by_id = {}
        for index, message in enumerate(messages):
            role = message['role']
            text = _text(message.get('content'))
            attachments = extract_attachments(message)
            for attachment in attachments:
                self.attachments.append({'message_index': index, **attachment})
            attachment_identity = digest([item['identity'] for item in attachments]) if attachments else ''
            if role in INSTRUCTION_ROLES:
                self.blocks.append(f'{role.capitalize()}: {text}')
                self.instructions.append((index, self.blocks[-1]))
                continue
            speaker = [role, message.get('name'), text]
            if attachment_identity:
                speaker.append(attachment_identity)
            fallback = ''
            legacy = ''
            head = ''
            link_aliases = ()
            if role == 'user':
                calls_by_id.clear()
                semantic = speaker
                head = digest(_stable_head(text))
                block = f'Human: {text}'
                if attachments:
                    block += '\n' + '\n'.join(f"[Attachment: {item['filename']}]" for item in attachments)
            elif role == 'assistant':
                calls = _tool_calls(message)
                calls_by_id = dict(calls)
                arguments = [call for _, call in calls]
                visible = _visible(text)
                if calls and (visible == EMPTY_TOOL_CONTENT or TOOL_LABEL_CONTENT.match(visible)):
                    visible = ''
                semantic = [role, message.get('name'), visible, arguments]
                if visible != text:
                    legacy = digest([*speaker, arguments])
                link_aliases = tuple(digest([role, message.get('name'), variant, arguments])
                                     for variant in link_label_variants(visible))
                if not calls and visible:
                    fallback = digest([role, message.get('name'), _normalized_text(text)])
                block = f'Assistant: {text}'
                for call_id, (_, name, arguments) in calls:
                    block += '\n```tool_call\n' + _canonical({
                        'id': call_id, 'name': name, 'arguments': arguments,
                    }) + '\n```'
            elif role == 'tool':
                call_id = message.get('tool_call_id')
                if not isinstance(call_id, str) or not call_id:
                    raise ValueError('Tool result has no tool_call_id')
                call = calls_by_id.pop(call_id, None)
                name = message.get('name') or (call[1] if call else '')
                if call and name != call[1]:
                    raise ValueError('Tool result name does not match its call')
                if not call:
                    self.unpaired.add(index)
                fallback = digest([role, call_id, text])
                semantic = [role, call, text] if call else None
                label = _canonical({'name': name, 'tool_call_id': call_id})
                block = f'Tool result {label}:\n{text}'
            else:
                raise ValueError(f'Unsupported cross-gateway message role: {role}')
            self.stamps.append(Stamp(digest(semantic) if semantic is not None else '', fallback, legacy,
                                     head, bool(role == 'assistant' and calls), link_aliases,
                                     attachment_identity))
            self.message_indices.append(index)
            self.blocks.append(block)

    def render(self, offset=0, *, configuration=(), validate=True):
        if validate and any(index >= offset for index in self.unpaired):
            raise ValueError('Missing context: a tool result has no matching assistant call')
        return '\n\n'.join([*configuration, *self.blocks[offset:], 'Assistant: '])


def is_client_rewind(transcript, saved):
    """Recognize an earlier completed exchange; never use it as upstream metadata."""
    history = transcript.stamps[:-1]
    size = len(history)
    if transcript.messages[-1]['role'] != 'user' or not MIN_ANCHOR_MESSAGES <= size < len(saved):
        return False
    reply = transcript.messages[transcript.message_indices[size - 1]]
    if reply['role'] != 'assistant' or reply.get('tool_calls') or not _visible(_text(reply.get('content'))):
        return False
    # A clipped client can still supply the whole matching portion of an older exchange.
    return any(all(a.agrees(b) for a, b in zip(history, saved[end - size:end]))
               for end in range(size, len(saved)))


def locate_tail(transcript, sessions):
    """Match confirmed heads only, not arbitrary positions in an upstream conversation."""
    incoming = transcript.stamps[:-1]  # there must be input left to send
    if len(incoming) < MIN_ANCHOR_MESSAGES:
        return None, 0, 0, 'insufficient_anchor'

    index = defaultdict(dict)
    for session in sessions:
        saved = session['tail']
        if len(saved) >= MIN_ANCHOR_MESSAGES:
            for keys in product(*(stamp.keys() for stamp in saved[-MIN_ANCHOR_MESSAGES:])):
                index[keys][session['session_key']] = session

    candidates = []
    for end in range(len(incoming), MIN_ANCHOR_MESSAGES - 1, -1):
        nearby = {}
        for keys in product(*(stamp.keys() for stamp in incoming[end - MIN_ANCHOR_MESSAGES:end])):
            nearby.update(index.get(keys, {}))
        for session in nearby.values():
            size = 0
            label_matches = 0
            for i, b in zip(range(end - 1, -1, -1), reversed(session['tail'])):
                if not incoming[i].agrees(b, allow_link_label=False):
                    if not incoming[i].agrees(b):
                        break
                    label_matches += 1
                size += 1
            if size >= MIN_ANCHOR_MESSAGES:
                conflict = size < min(end, len(session['tail']))
                candidates.append((session, transcript.message_indices[end - 1] + 1, size, conflict, label_matches))

    if not candidates:
        return None, 0, 0, 'anchor_miss'
    compatible = [item for item in candidates if not item[3]]
    match_reason = 'tail_match' if compatible else 'history_conflict'
    # 尾部匹配长度相同时，优先用没有替换过链接名的候选。
    contenders = compatible or candidates
    score = max((item[2], -item[4]) for item in contenders)
    longest = score[0]
    best = [item for item in contenders if (item[2], -item[4]) == score]
    if not compatible:
        # 客户端会压缩/改写较早的消息（例如丢掉旧的 system-reminder），
        # 于是前面几轮对不上、最近的几轮却完全一致。只要最近的匹配够长且唯一，
        # 仍然只补锚点之后的消息：上游保留自己的完整历史，客户端改写的部分不会被发送。
        sessions = {item[0]['session_key'] for item in best}
        if longest < CONFLICT_MIN_ANCHOR or len(sessions) > 1:
            return None, 0, longest, 'ambiguous_anchor' if len(sessions) > 1 else 'history_conflict'
    elif len(best) != 1:
        # 仅靠改名后出现相同的候选时，不能按更新时间猜是哪段会话。
        if best[0][4]:
            return None, 0, longest, 'ambiguous_anchor'
        # 客户端重写掉装饰后，被放弃的旧断点和新断点可能看起来一模一样。
        # 只有「最近一次真正推进过的断点」严格更新时才敢选它，否则保持不猜。
        newest = max(item[0].get('updated_at') or 0 for item in best)
        fresh = [item for item in best if (item[0].get('updated_at') or 0) == newest]
        if not newest or len(fresh) != 1:
            return None, 0, longest, 'ambiguous_anchor'
        best = fresh
    session, offset, size, _, _ = best[0]
    # 上一轮是工具调用：只有客户端在锚点之后紧接着补上了工具结果才能接。
    # 看锚点后面那一条，不看整段请求的最后一条——客户端继续对话时最后一条是新的用户消息，
    # 按它判断会把每轮正常的工具结果都当成丢失，每次都另开会话。
    if session['tail'][-1].tool_turn:
        following = transcript.messages[offset] if offset < len(transcript.messages) else None
        if following is None or following.get('role') != 'tool':
            return None, 0, size, 'anchor_miss'
    # 同一断点的重复片段不能仅因第一次出现在裁剪边界就优先命中。
    if any(other['session_key'] == session['session_key'] and boundary != offset and length >= size
           for other, boundary, length, _, _ in candidates):
        return None, 0, size, 'ambiguous_anchor'
    return session, offset, size, match_reason
