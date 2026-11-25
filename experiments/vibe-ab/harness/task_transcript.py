"""Build model- and tool-independent, ordered dialogue anchors for Task sessions."""
import hashlib
import json
from collections import defaultdict
from dataclasses import asdict, dataclass
from itertools import product


MIN_ANCHOR_MESSAGES = 2
MAX_STORED_MESSAGES = 128
INSTRUCTION_ROLES = {'system', 'developer'}


def _canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _text(content):
    if content is None:
        return ''
    if isinstance(content, str):
        return content
    if isinstance(content, list) and all(isinstance(part, dict) and part.get('type') in {
            'text', 'input_text', 'output_text'} and isinstance(part.get('text'), str) for part in content):
        return '\n'.join(part['text'] for part in content)
    raise ValueError('Cross-gateway matching currently requires text-only messages')


@dataclass(frozen=True)
class Stamp:
    semantic: str
    fallback: str

    def agrees(self, other):
        if self.semantic and other.semantic:
            return self.semantic == other.semantic
        return bool(self.fallback and self.fallback == other.fallback)

    def keys(self):
        return tuple(key for key in (self.semantic, self.fallback) if key)

    def to_json(self):
        return asdict(self)

    @classmethod
    def from_json(cls, value):
        return cls(value['semantic'], value['fallback'])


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
        self.instructions = []
        self.unpaired = set()
        calls_by_id = {}
        for index, message in enumerate(messages):
            role = message['role']
            text = _text(message.get('content'))
            if role in INSTRUCTION_ROLES:
                self.blocks.append(f'{role.capitalize()}: {text}')
                self.instructions.append((index, self.blocks[-1]))
                continue
            speaker = [role, message.get('name'), text]
            fallback = ''
            if role == 'user':
                calls_by_id.clear()
                semantic = speaker
                block = f'Human: {text}'
            elif role == 'assistant':
                calls = _tool_calls(message)
                calls_by_id = dict(calls)
                semantic = [*speaker, [call for _, call in calls]]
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
            self.stamps.append(Stamp(digest(semantic) if semantic is not None else '', fallback))
            self.message_indices.append(index)
            self.blocks.append(block)

    def render(self, offset=0, *, configuration=(), validate=True):
        if validate and any(index >= offset for index in self.unpaired):
            raise ValueError('Missing context: a tool result has no matching assistant call')
        return '\n\n'.join([*configuration, *self.blocks[offset:], 'Assistant: '])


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
            for i, b in zip(range(end - 1, -1, -1), reversed(session['tail'])):
                if not incoming[i].agrees(b):
                    break
                size += 1
            if size >= MIN_ANCHOR_MESSAGES:
                conflict = size < min(end, len(session['tail']))
                candidates.append((session, transcript.message_indices[end - 1] + 1, size, conflict))

    if not candidates:
        return None, 0, 0, 'anchor_miss'
    compatible = [item for item in candidates if not item[3]]
    if not compatible:
        return None, 0, max(item[2] for item in candidates), 'history_conflict'
    # A repeated short tail near the end must not beat a longer unique match above it.
    longest = max(item[2] for item in compatible)
    best = [item for item in compatible if item[2] == longest]
    if len(best) != 1:
        return None, 0, longest, 'ambiguous_anchor'
    session, offset, size, _ = best[0]
    # 同一断点的重复片段不能仅因第一次出现在裁剪边界就优先命中。
    if any(other['session_key'] == session['session_key'] and boundary != offset and length >= size
           for other, boundary, length, _ in candidates):
        return None, 0, size, 'ambiguous_anchor'
    return session, offset, size, 'tail_match'
