"""核对中断的 Task 生成是否在原会话完成。"""
import json

from gemini_webapi.constants import GRPC
from gemini_webapi.types import RPCData
from gemini_webapi.utils import extract_json_from_response, get_nested_value

from task_transcript import digest

# 上游明确回答“这轮没有落地”；查询本身的失败用异常/None 表示，两者不能混为一谈。
ABSENT = object()


async def completed_turn(client, previous, prompt_digest):
    """Return only a finalized direct successor with the exact submitted prompt."""
    cid, rid, rcid = previous
    response = await client._batch_execute([RPCData(
        rpcid=GRPC.LIST_CONVERSATION_TURNS,
        payload=json.dumps([cid, 2, None, 1, [1], [4], None, 1]),
    )], close_on_error=False, current_retry=0)
    for part in extract_json_from_response(response.text):
        body = get_nested_value(part, [2])
        if not body:
            continue
        turns = get_nested_value(json.loads(body), [0])
        if not isinstance(turns, list) or len(turns) < 2:
            continue
        latest, preceding = turns[:2]
        latest_rid = get_nested_value(latest, [0, 1])
        candidates = get_nested_value(latest, [3, 0]) or []
        parents = get_nested_value(preceding, [3, 0]) or []
        if (get_nested_value(latest, [0, 0]) != cid or get_nested_value(preceding, [0, 0]) != cid
                or get_nested_value(preceding, [0, 1]) != rid or not latest_rid or latest_rid == rid
                or len(parents) != 1 or get_nested_value(parents[0], [0]) != rcid
                or digest(get_nested_value(latest, [2, 0, 0])) != prompt_digest or len(candidates) != 1):
            continue
        candidate = candidates[0]
        candidate_id = get_nested_value(candidate, [0])
        if candidate_id and get_nested_value(candidate, [8, 0]) == 2:
            text, *_ = client._parse_candidate(candidate, cid, latest_rid, candidate_id)
            return [cid, latest_rid, candidate_id], text
    return None
