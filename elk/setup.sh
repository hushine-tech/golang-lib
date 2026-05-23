#!/bin/bash
set -e

echo "=============================================="
echo "  ELK + Kafka 环境设置脚本"
echo "=============================================="

echo ""
echo "[0/6] Kafka listener 提示..."
KAFKA_HOST="${KAFKA_HOST:-192.168.88.10}"
echo "  容器内客户端使用 kafka:9092"
echo "  宿主机/远程客户端使用 ${KAFKA_HOST}:19092"

# 等待服务就绪
echo ""
echo "[1/6] 等待 Elasticsearch 就绪..."
until curl -s http://localhost:9200 >/dev/null 2>&1; do
    echo "  Elasticsearch 不可用，等待 5 秒..."
    sleep 5
done
echo "  ✓ Elasticsearch 已就绪"

echo ""
echo "[2/6] 创建 ILM Policy..."
curl -X PUT "http://localhost:9200/_ilm/policy/app-logs-policy" \
  -H "Content-Type: application/json" \
  -d @$(dirname "$0")/kafka-connect/ilm-policy.json
echo "  ✓ ILM Policy 已创建"

echo ""
echo "[3/6] 创建 Index Template..."
curl -X PUT "http://localhost:9200/_index_template/app-logs-template" \
  -H "Content-Type: application/json" \
  -d @$(dirname "$0")/kafka-connect/elasticsearch-index-template.json
echo "  ✓ Index Template 已创建"

# 等待 Kibana 就绪
echo ""
echo "[4/6] 等待 Kibana 就绪..."
until curl -s http://localhost:5601/api/status | grep -q '"level":"available"'; do
    echo "  Kibana 不可用，等待 5 秒..."
    sleep 5
done
echo "  ✓ Kibana 已就绪"

echo ""
echo "[5/6] 创建 Kibana Index Pattern..."
curl -X POST "http://localhost:5601/api/index_patterns/index_pattern" \
  -H "Content-Type: application/json" \
  -H "kbn-xsrf: true" \
  -d '{
    "attributes": {
      "title": "app-logs*",
      "timeFieldName": "timestamp"
    }
  }' 2>/dev/null || echo "  (Index Pattern 可能已存在)"
echo "  ✓ Kibana Index Pattern 已创建"

echo ""
echo "[6/6] 检查 kafka-es-bridge（Kafka → Elasticsearch）..."
if docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^kafka-es-bridge$'; then
  echo "  ✓ kafka-es-bridge 容器运行中（日志由 Kafka 批量写入 ES）"
else
  echo "  ⚠ 未检测到 kafka-es-bridge 容器，请确认 docker-compose 已包含该服务"
fi

echo ""
echo "=============================================="
echo "  环境设置完成！"
echo "=============================================="
echo ""
echo "  服务地址:"
echo "  - Kafka Broker（容器内）: kafka:9092"
echo "  - Kafka Broker（宿主机/远程）: ${KAFKA_HOST}:19092"
echo "  - Elasticsearch: http://localhost:9200"
echo "  - Kibana: http://localhost:5601"
echo "  - Kafka Connect（可选）: http://localhost:8083"
echo ""
echo "  下一步:"
echo "  1. 容器服务使用 kafka:9092"
echo "  2. 宿主机/远程源码服务使用 ${KAFKA_HOST:-192.168.88.10}:19092"
echo "  3. Kafka 会自动创建 topics（按日志类型: app-logs-access, app-logs-system 等）"
echo "  4. kafka-es-bridge 消费这些 topics 并写入 ES 索引 app-logs-YYYY.MM.DD"
echo "  5. 在 Kibana（索引模式 app-logs-*）查看日志"
echo ""
echo "  ⚠ 常见问题:"
echo "  - Go 服务日志没进 Kafka: 检查 brokers 是否使用 ${KAFKA_HOST}:19092，以及 Kafka advertised listener 是否一致"
echo "  - Kafka 有数据但 ELK 无数据: 检查 kafka-es-bridge 的 KAFKA_TOPICS 是否包含所有日志类型 topic"
echo "  - 验证链路: ./verify-pipeline.sh"
echo ""
echo "=============================================="
