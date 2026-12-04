import pytest

from gemini_markdown import LinkLabelStream, repair_link_labels
from main import postprocess_text


@pytest.mark.parametrize(
    ('raw', 'expected'),
    [
        ('[invalid URL](https://docs.example.org/guide?q=1#top)', '[guide](https://docs.example.org/guide?q=1#top)'),
        ('[invalid URL](/mnt/data/code/namehere/aiway/2api-kit/gateway/config.py)',
         '[config.py](/mnt/data/code/namehere/aiway/2api-kit/gateway/config.py)'),
        ('[invalid URL](gateway/app.py)', '[app.py](gateway/app.py)'),
        ('说明 [invalid URL](https://docs.example.org/a_(b)?q=%2F&v=2#top)。',
         r'说明 [a\_(b)](https://docs.example.org/a_(b)?q=%2F&v=2#top)。'),
        ('[[Invalid URL]](<https://example.org/a> "标题")',
         '[a](<https://example.org/a> "标题")'),
        (r'[\[invalid URL\]](http://example.org:8080/a)',
         '[a](http://example.org:8080/a)'),
        ('[`invalid URL`](https://example.org/)', '[example.org](https://example.org/)'),
    ],
)
def test_link_label_keeps_original_destination_across_stream_splits(raw, expected):
    assert repair_link_labels(raw) == expected
    assert postprocess_text(raw) == expected
    for split in range(len(raw) + 1):
        stream = LinkLabelStream()
        assert stream.feed(raw[:split]) + stream.feed(raw[split:], final=True) == expected


def test_non_links_and_code_keep_their_original_text():
    raw = (
        '保留 [invalid URL]、[invalid URL](javascript:void(0))、[invalid URL](https://)\n'
        '![invalid URL](https://example.org/picture.png) [自己的标题](https://example.org/a)\n'
        '[docs.example.org](https://docs.example.org/guide) gateway.app run.py\n'
        '[invalid URL](file:///etc/passwd) [invalid URL](//example.org/a)\n'
        r'\[invalid URL](https://example.org/a)' '\n'
        '`[invalid URL](https://example.org/a)`\n'
        '    [invalid URL](gateway/config.py)\n'
        '```md\n[`invalid URL`](https://www.google.com/search?q=foo)\n```\n'
        '~~~md\n[invalid URL](https://example.org/a)\n~~~\n'
        '```tool_call\n{"arguments":{"text":"[invalid URL](https://example.org/a)"}}\n```\n'
    )
    assert repair_link_labels(raw) == raw
    assert postprocess_text(raw) == raw
    stream = LinkLabelStream()
    assert ''.join(stream.feed(char) for char in raw) + stream.feed('', final=True) == raw


def test_link_destination_bypasses_legacy_google_search_rewrite():
    url = 'https://www.google.com/search?q=%E6%B5%8B%E8%AF%95&hl=zh-CN'
    assert postprocess_text(f'[`invalid URL`]({url})') == f'[search]({url})'
