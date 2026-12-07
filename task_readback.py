"""核对中断的 Task 生成是否在原会话完成。"""
import json

from gemini_webapi.constants import GRPC
from gemini_webapi.types import RPCData
from gemini_webapi.utils import extract_json_from_response, get_nested_value

from task_transcript import digest

# 上游明确回答“这轮没有落地”；查询本身的失败用异常/None 表示，两者不能混为一谈。
ABSENT = object()
# 上游在思考/生成中超时过久（超过 PENDING_STALE_SECONDS），需要弃用旧会话并换号重建。
STALE_ABSENT = object()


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
        if not isinstance(turns, list):
            continue
        if len(turns) >= 2:
            latest, preceding = turns[:2]
            latest_rid = get_nested_value(latest, [0, 1])
            candidates = get_nested_value(latest, [3, 0]) or []
            parents = get_nested_value(preceding, [3, 0]) or []
            if (get_nested_value(latest, [0, 0]) == cid and get_nested_value(preceding, [0, 0]) == cid
                    and get_nested_value(preceding, [0, 1]) == rid and latest_rid and latest_rid != rid
                    and len(parents) == 1 and get_nested_value(parents[0], [0]) == rcid
                    and digest(get_nested_value(latest, [2, 0, 0])) == prompt_digest):
                if len(candidates) == 1:
                    candidate = candidates[0]
                    candidate_id = get_nested_value(candidate, [0])
                    if candidate_id and get_nested_value(candidate, [8, 0]) == 2:
                        text, *_ = client._parse_candidate(candidate, cid, latest_rid, candidate_id)
                        return [cid, latest_rid, candidate_id], text
                # 提问已落进会话但候选回复尚未完结（如正在深入思考），保留挂账继续等
                return None
        if turns and get_nested_value(turns[0], [0, 0]) == cid and get_nested_value(turns[0], [0, 1]) == rid:
            # 上游最新一轮仍是旧 rid，确认本轮提问压根没送进去
            return ABSENT
    return None
