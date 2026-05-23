# ELK Deployment Guide

本部署指南介绍如何部署 ELK 栈（Kafka + Elasticsearch + Kibana）。

## 架构

```
App → Kafka (app-logs topic) → kafka-es-bridge → Elasticsearch ← Kibana
```

**Kafka 使用 KRaft 模式，无需 Zookeeper。**

## 前置要求

- Docker 和 Docker Compose 已安装
- 网络中可访问 `app-logs-net`
- 内存至少 4GB

## 快速部署

### 1. 创建外部网络

```bash
docker network create app-logs-net
```

> `elk/docker-compose.yml` 使用外部网络 `app-logs-net`，其他容器可通过 `kafka:9092` / `elasticsearch:9200` 直接访问。

### 2. 启动 ELK 栈

```bash
cd elk
docker compose up -d
```

### 3. 等待服务就绪

```bash
# 检查 Elasticsearch
curl http://localhost:9200

# 检查 Kibana
curl http://localhost:5601/api/status
```

### 4. 运行验证脚本

```bash
./verify-pipeline.sh
```

验证脚本会：
- 向 Kafka 写入测试消息
- 等待 kafka-es-bridge 刷盘
- 从 Elasticsearch 查询确认消息写入

---

## docker-compose.yml 配置

```yaml
services:
  kafka:
    image: apache/kafka:3.7.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_NODE_ID: 1
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    volumes:
      - kafka_data:/var/lib/kafka/data
    networks:
      - elk
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "timeout 5 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 10

  kafka-es-bridge:
    build: ./kafka-es-bridge
    depends_on:
      kafka: { condition: service_healthy }
      elasticsearch: { condition: service_healthy }
    environment:
      KAFKA_BROKERS: kafka:9092
      KAFKA_TOPICS: app-logs
      ES_URL: http://elasticsearch:9200
      ES_INDEX_PREFIX: app-logs
    networks:
      - elk
    restart: unless-stopped

  elasticsearch:
    image: elasticsearch:8.11.0
    environment:
      - discovery.type=single-node
      - xpack.security.enabled=false
      - "ES_JAVA_OPTS=-Xms2g -Xmx2g"
    volumes:
      - es_data:/usr/share/elasticsearch/data
    ports:
      - "9200:9200"
    networks:
      - elk
    restart: unless-stopped

  kibana:
    image: kibana:8.11.0
    depends_on:
      elasticsearch: { condition: service_healthy }
    ports:
      - "5601:5601"
    networks:
      - elk
    restart: unless-stopped

volumes:
  es_data:
  kafka_data:

networks:
  elk:
    external: true
    name: app-logs-net
```

---

## Kafka KRaft 模式说明

Kafka 3.7.0+ 支持 KRaft（无需 Zookeeper）：

| 旧架构 | 新架构（KRaft） |
|--------|----------------|
| Zookeeper | 不需要 |
| Kafka 2.7.x | Kafka 3.7.0+ |
| 双组件部署 | 单组件部署 |

**KRaft 单节点配置要点：**
- `KAFKA_PROCESS_ROLES: broker,controller` — 同时作为 broker 和 controller
- `KAFKA_NODE_ID: 1` — 单节点 ID
- `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093` — 控制器选举列表

---

## 服务端口

| 服务 | 地址 | 说明 |
|------|------|------|
| Elasticsearch | `localhost:9200` | 日志存储 |
| Kibana | `localhost:5601` | 可视化 |
| Kafka | `localhost:9092` | 消息队列（容器内 `kafka:9092`） |
| kafka-es-bridge | (容器内) | Kafka → ES 桥接 |

---

## 索引命名

```
{prefix}-{yyyy.MM.dd}
```

示例：`app-logs-2026.04.05`

---

## 验证管道

```bash
./verify-pipeline.sh
```

验证步骤：
1. 检查容器状态
2. 向 Kafka topic `app-logs` 写入 JSON
3. 等待 kafka-es-bridge 刷盘（默认 2s）
4. 从 Elasticsearch 查询确认

---

## 常见问题

### Kafka 无法启动

检查日志：
```bash
docker logs kafka
```

确认 healthcheck 命令可用：
```bash
docker exec kafka ls /opt/kafka/bin/
```

### kafka-es-bridge 未写入

```bash
docker logs kafka-es-bridge
```

确认 Kafka topic 存在：
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Kibana 无数据

```bash
curl -s "localhost:9200/_cat/indices/app-logs-*?v"
```

确认数据写入后再创建 Index Pattern。

---

## 生产环境安全

启用 Elasticsearch 安全认证：

```yaml
elasticsearch:
  environment:
    - xpack.security.enabled=true
    - ELASTIC_PASSWORD=your-secure-password
```

更新 kafka-es-bridge 环境变量：
```yaml
kafka-es-bridge:
  environment:
    ES_USERNAME: elastic
    ES_PASSWORD: your-secure-password
```
