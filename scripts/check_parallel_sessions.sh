#!/usr/bin/env bash
# 并发两个不同会话，记录各自耗时与结果（本机验证用）。
set -u
K=$(cat /root/.g2a-18081-key)
cd /mnt/data/code/Gemi2Api-Server || exit 1
run() {
  local name=$1 word=$2
  curl -sS -m 150 -o "/tmp/g2a-$name.json" -w "%{http_code} %{time_total}\n" \
    -H "Authorization: Bearer $K" -H 'Content-Type: application/json' \
    -d "{\"model\":\"gemini-4-hydrogen-task\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with exactly the word: $word\"}]}" \
    http://127.0.0.1:18081/v1/chat/completions > "/tmp/g2a-$name.meta"
}
run p1 alpha &
run p2 beta &
wait
for n in p1 p2; do
  echo -n "$n "; cat "/tmp/g2a-$n.meta"
done > /tmp/g2a-par.result
python3 - <<'PY' >> /tmp/g2a-par.result 2>&1
import json
for n in ('p1', 'p2'):
    try:
        d = json.load(open(f'/tmp/g2a-{n}.json'))
    except Exception as error:
        print(n, 'unreadable', error)
        continue
    if 'choices' in d:
        print(n, d['choices'][0]['message'].get('content'))
    else:
        print(n, d)
PY
