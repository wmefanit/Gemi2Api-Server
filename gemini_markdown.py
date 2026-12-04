"""从 Markdown 链接目标恢复占位标题，保留原始地址。"""

import re
from urllib.parse import urlsplit


_LABELS = ("[invalid url](", "[`invalid url`](", "[[invalid url]](", r"[\[invalid url\]](")
_LABEL_PREFIX_LENGTH = max(map(len, _LABELS))
_WEB_SCHEMES = ("http", "https")
_SCHEME = re.compile(r"^[a-z][a-z0-9+.-]*:", re.IGNORECASE)
_TOKEN = re.compile(r"`+|~+|[\\\[]")
_SHOWN_LABEL = re.compile(r"\[((?:[^\[\]\\\r\n]|\\[^\r\n])+)\]\(")
_LINK_END = re.compile(
    r"[ \t]*(?:<(?P<angled>[^<>\r\n]+)>|"
    r"(?P<plain>(?:[^()<>\s\\]|\\[()]|\([^()<>\s]*\))+))"
    r"(?:[ \t]+(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|\([^()\r\n]*\)))?[ \t]*\)",
    re.IGNORECASE,
)
_MAX_LINK_CHARS = 16_384


def _link_labels(target):
    """返回新显示名和旧版域名，供渲染与续聊匹配共用。"""
    if target.startswith(("//", "\\")) or any(ord(char) < 32 or ord(char) == 127 for char in target):
        return None
    try:
        parts = urlsplit(target)
        host = None
        if parts.scheme in _WEB_SCHEMES:
            if parts.username is not None or not parts.hostname or "\\" in parts.netloc:
                return None
            parts.port  # 校验端口格式，不改变目标地址。
            host = parts.hostname.encode("idna").decode("ascii")
            if not re.fullmatch(r"[a-zA-Z0-9_.:-]+", host):
                return None
        elif parts.scheme or parts.netloc or ":" in parts.path.split("/", 1)[0]:
            return None
    except (ValueError, UnicodeError):
        return None
    leaf = parts.path.rstrip("/").rsplit("/", 1)[-1]
    if not leaf:
        return (host, host) if host else None
    leaf = re.sub(r"\\([()])", r"\1", leaf)
    return re.sub(r"([\\`*_\[\]<>&])", r"\\\1", leaf), host


def _read_link(text, start, final, match_rendered):
    """返回链接尾位置和显示名，None 表示还需要后续分片。"""
    limit = min(len(text), start + _MAX_LINK_CHARS)
    prefix = text[start:start + _LABEL_PREFIX_LENGTH].lower()
    shown = None
    for label in _LABELS:
        if prefix.startswith(label):
            target_start = start + len(label)
            break
    else:
        if match_rendered and (match := _SHOWN_LABEL.match(text, start, limit)):
            shown, target_start = match[1], match.end()
        elif not final and any(label.startswith(prefix) for label in _LABELS):
            return None
        else:
            return start + 1, None

    match = _LINK_END.match(text, target_start, limit)
    if match:
        labels = _link_labels(match["angled"] or match["plain"])
        if labels and (shown is None or shown in labels):
            return match.end(), (*labels, text[target_start - 2:match.end()])
        # 普通链接不消费整条，内部语法照常交给代码/转义扫描。
        return (match.end() if shown is None else start + 1), None

    # 路径可以没有 scheme。对半截目标只缓冲一行，最多 _MAX_LINK_CHARS。
    target = text[target_start:limit].lstrip(" \t").removeprefix("<").lower()
    scheme = _SCHEME.match(target)
    if (not final and limit - start < _MAX_LINK_CHARS and "\n" not in target and "\r" not in target
            and not target.startswith("//") and (not scheme or scheme[0][:-1] in _WEB_SCHEMES)):
        return None
    return start + 1, None


class LinkLabelStream:
    """跨响应分片保留半截链接，并跳过 Markdown 代码。"""

    def __init__(self):
        self._tail = ""
        self._code = ""
        self._fenced = False
        self._indent = 0
        self._indented = False
        self._previous = ""

    def _advance(self, text):
        if not text:
            return
        self._previous = text[-1]
        if "\n" in text:
            self._indent = 0
            self._indented = False
            text = text.rsplit("\n", 1)[-1]
        if self._indent is not None:
            stripped = text.lstrip(" \t")
            for char in text[:len(text) - len(stripped)]:
                self._indent += (4 - self._indent % 4) if char == "\t" else 1
            self._indented = self._indent >= 4
            if stripped:
                self._indent = None

    def feed(self, text, *, final=False, clean_plain=None, _matches=None):
        data = self._tail + text
        output = []
        pos = plain_start = 0

        def append_plain(end):
            if end > plain_start:
                plain = data[plain_start:end]
                output.append(clean_plain(plain) if clean_plain else plain)

        while match := _TOKEN.search(data, pos):
            start, end = match.span()
            self._advance(data[pos:start])
            pos = start
            token = match[0]
            if token == "[" and not self._code and not self._indented and self._previous != "!":
                link = _read_link(data, start, final, _matches is not None)
                if link is None:
                    break
                end, labels = link
                if labels is not None:
                    label, host, suffix = labels
                    append_plain(start)
                    output.append(f"[{label}{suffix}")
                    plain_start = end
                    if _matches is not None:
                        _matches.append((start, end, host, suffix))
            elif token == "\\" and not self._code:
                if end == len(data) and not final:
                    break
                end = min(end + 1, len(data))
            elif token[0] in "`~" and (self._code or not self._indented):
                at_margin = self._indent is not None and self._indent <= 3
                if end == len(data) and not final and (token[0] == "`" or at_margin):
                    break
                if self._fenced:
                    if at_margin and token[0] == self._code[0] and len(token) >= len(self._code):
                        line, sep, _ = data[end:].partition("\n")
                        if not line.strip(" \t\r"):
                            if not sep and not final:
                                break
                            self._code, self._fenced = "", False
                elif self._code:
                    if token == self._code:
                        self._code = ""
                elif at_margin and len(token) >= 3:
                    self._code, self._fenced = token, True
                elif token[0] == "`":
                    self._code = token
            self._advance(data[start:end])
            pos = end
        else:
            self._advance(data[pos:])
            pos = len(data)
        self._tail = data[pos:]
        append_plain(pos)
        return "".join(output)


def repair_link_labels(text):
    if "invalid url" not in text.lower():
        return text
    return LinkLabelStream().feed(text, final=True)


def link_label_variants(text):
    """给断点匹配生成占位、旧域名及新路径三种正文表示。"""
    if "](" not in text:
        return ()
    matches = []
    current = LinkLabelStream().feed(text, final=True, _matches=matches)
    if not matches:
        return ()
    legacy, placeholders = [], []
    pos = 0
    for start, end, host, suffix in matches:
        plain = text[pos:start]
        legacy.extend((plain, f"[{host or 'invalid URL'}{suffix}"))
        placeholders.extend((plain, f"[invalid URL{suffix}"))
        pos = end
    legacy.append(text[pos:])
    placeholders.append(text[pos:])
    return tuple(dict.fromkeys(variant for variant in (current, "".join(legacy), "".join(placeholders)) if variant != text))
