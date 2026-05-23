#!/usr/bin/env bash
# 端到端验证：Kafka → kafka-es-bridge → Elasticsearch
# 注意：向容器内 producer 传数据必须使用 docker exec -i（否则 stdin 进不去，topic 里不会有消息）

set -euo pipefail
cd "$(dirname "$0")"

MSG_ID="verify-$(date +%s)"
TS_MS=$(($(date +%s) * 1000))
LOG_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)
ES_URL="${ES_URL:-http://localhost:9200}"
CURL_MAX_TIME="${CURL_MAX_TIME:-10}"

echo "== 1) 检查容器 =="
docker compose ps

echo ""
echo "== 2) 检查 kafka-es-bridge 订阅的 topics ==="
BRIDGE_TOPICS=$(docker inspect kafka-es-bridge --format '{{range .Config.Env}}{{println .}}{{end}}' | grep KAFKA_TOPICS | cut -d= -f2)
echo "  bridge KAFKA_TOPICS: $BRIDGE_TOPICS"
if echo "$BRIDGE_TOPICS" | grep -q "app-logs-access"; then
    echo "  ✓ bridge 订阅了按类型分的 topics"
else
    echo "  ✗ bridge 只订阅了 app-logs，缺少按类型分的 topics（app-logs-access 等）"
    echo "    修复: 更新 docker-compose.yml 中 KAFKA_TOPICS，然后 docker compose up -d kafka-es-bridge"
fi

echo ""
echo "== 3) 向 Kafka topic app-logs-system 写入一条 JSON ==="
JSON=$(printf '{"timestamp":%s,"log_time":"%s","level":"INFO","type":"system","host":"verify-host","message":"e2e verify %s","session_id":"%s"}' "$TS_MS" "$LOG_TIME" "$MSG_ID" "$MSG_ID")
echo "$JSON" | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic app-logs-system

echo ""
echo "== 4) 等待 bridge 刷盘（默认 BATCH_FLUSH_MS=2000）==="
sleep 4

echo ""
echo "== 5) kafka-es-bridge 最近日志 =="
docker logs kafka-es-bridge 2>&1 | tail -15

echo ""
echo "== 6) Elasticsearch 中检索 message =="
HITS=""
for attempt in 1 2 3; do
  HITS=$(curl -sS --max-time "$CURL_MAX_TIME" "$ES_URL/app-logs-*/_search" \
    -H 'Content-Type: application/json' \
    -d "{\"size\":3,\"query\":{\"bool\":{\"should\":[{\"term\":{\"session_id.keyword\":\"$MSG_ID\"}},{\"match_phrase\":{\"message\":\"$MSG_ID\"}}],\"minimum_should_match\":1}}}") || HITS=""
  if echo "$HITS" | grep -q "$MSG_ID"; then
    break
  fi
  echo "  attempt $attempt: not visible yet"
  sleep 2
done
echo "$HITS" | head -c 2000
echo ""

if echo "$HITS" | grep -q "$MSG_ID"; then
  echo ""
  echo ">>> 结果: 链路 OK（Kafka → bridge → ES）"
  exit 0
fi

echo ""
echo ">>> 结果: 未在 ES 中查到该条日志，请检查:"
echo "    - docker logs kafka-es-bridge"
echo "    - 是否用了 docker exec -i（无 -i 则 Kafka 收不到输入）"
echo "    - KAFKA_TOPICS 是否包含 app-logs"
exit 1
