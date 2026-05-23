#!/usr/bin/env bash
# 运行 pkg/log 单测 + 全类型 e2e（Kafka 与本地文件）。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$ROOT/.." && pwd)"

echo "== 1) pkg/log go test =="
(cd "$REPO/pkg/log" && go test ./...)

echo ""
echo "== 2) build examples/e2e-all-types =="
(cd "$ROOT" && go build -o /tmp/e2e-all-types ./e2e-all-types)

cd "$ROOT"

echo ""
echo "== 3) e2e Kafka 模式（需本机 Kafka；ELK 可选）==="
OUT_K=$(/tmp/e2e-all-types --config ./log-kafka-demo.json)
echo "$OUT_K"
SID_K=$(echo "$OUT_K" | sed -n 's/^session_id=//p')
sleep 4
if curl -sf "http://localhost:9200/" >/dev/null 2>&1; then
  HITS=$(curl -s "http://localhost:9200/app-logs-*/_search" -H 'Content-Type: application/json' \
    -d "{\"query\":{\"term\":{\"session_id\":\"$SID_K\"}},\"size\":20}")
  COUNT=$(echo "$HITS" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['hits']['total']['value'] if isinstance(d['hits']['total'], int) else d['hits']['total']['value'])" 2>/dev/null || echo "?")
  echo "ES hits for session_id=$SID_K : $COUNT (expect 6 if bridge consumed)"
else
  echo "(skip ES: localhost:9200 not reachable)"
fi

echo ""
echo "== 4) e2e 本地文件模式 =="
rm -rf "$ROOT/e2e-local-out"
OUT_L=$(/tmp/e2e-all-types --config ./log-local-demo.json)
echo "$OUT_L"
SID_L=$(echo "$OUT_L" | sed -n 's/^session_id=//p')
for f in root system access ext_api websocket sql; do
  test -f "$ROOT/e2e-local-out/${f}.log" || { echo "missing ${f}.log"; exit 1; }
done
if ! grep -q "$SID_L" "$ROOT/e2e-local-out"/*.log; then
  echo "session_id not found in local logs"
  exit 1
fi
echo "local files OK (6 log types, session present)"

echo ""
echo "== done =="
