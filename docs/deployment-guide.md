# 日志 SDK 部署指南

> **相关文档**:
> - **[elk-deployment.md](./elk-deployment.md)** — ELK 栈(Kafka + Elasticsearch + Kibana)部署
> - **[jaeger-deployment.md](./jaeger-deployment.md)** — Jaeger 分布式追踪部署
> - **[linux-deployment.md](./linux-deployment.md)** — Linux 服务器逐步部署 + 远程连接 Kafka

## 概述

统一日志系统支持：
- **本地文件**：本地调试和备份
- **Kafka**：金融级可靠传输，投递到 ELK

## 架构图

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           业务系统（Binance 策略交易）                           │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        SDK (InitLog)                                │   │
│  │                                                                     │   │
│  │   session_id ←───────── context.Background() / WithSessionID()      │   │
│  │                                                                     │   │
│  │   log.Info(ctx, "access", "GET /api/users")                        │   │
│  │            │                                                         │   │
│  │            ▼                                                         │   │
│  │   ┌─────────────────┐    ┌─────────────────┐                      │   │
│  │   │  LocalWriter   │    │ KafkaProducer   │                      │   │
│  │   │  (*.log file)   │    │  (async send)   │                      │   │
│  │   └─────────────────┘    └────────┬────────┘                      │   │
│  └─────────────────────────────────────┼───────────────────────────────┘   │
└───────────────────────────────────────────┼─────────────────────────────────┘
                                            │
                    ┌───────────────────────┴───────────────────────┐
                    │                                               │
                    ▼                                               ▼
        ┌───────────────────────┐                     ┌───────────────────────┐
        │     本地日志文件         │                     │       Kafka           │
        │  /var/log/app/*.log    │                     │   localhost:9092       │
        └───────────────────────┘                     └───────────┬───────────┘
                                                                    │
                                          ┌─────────────────────────┼─────────────────────────┐
                                          │                         │                         │
                                          ▼                         ▼                         ▼
                               ┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐
                               │ kafka-es-bridge  │      │ 未来: 其它       │      │ 未来: Flink /    │
                               │  Kafka → ES      │      │ consumer 组      │      │  数仓 Sink 等    │
                               └────────┬─────────┘      └──────────────────┘      └──────────────────┘
                                        │
                                        ▼
                               ┌───────────────────────┐
                               │ Elasticsearch + Kibana │
                               └───────────────────────┘
```

## 配置文件格式

### JSON 格式 (log.json)

```json
{
  "output_dir": "/var/log/app",
  "kafka": {
    "enabled": true,
    "brokers": ["localhost:9092"],
    "topic": "app-logs"
  },
  "local_file": {
    "enabled": true
  }
}
```

### YAML 格式 (log.yaml)

```yaml
output_dir: /var/log/app
kafka:
  enabled: true
  brokers:
    - localhost:9092
  topic: app-logs
local_file:
  enabled: true
```

### 字段说明

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| output_dir | string | 是 | 本地日志目录 |
| kafka.enabled | bool | 否 | 是否启用 Kafka（默认 false）|
| kafka.brokers | []string | kafka.enabled=true 时必填 | Kafka 地址 |
| kafka.topic | string | kafka.enabled=true 时必填 | Topic 名称 |
| kafka.topic_prefix | string | 否 | 非空时按日志类型发到 `{prefix}-{type}`（如 `app-logs-access`），**不再使用** `kafka.topic`；须与 `kafka-es-bridge` 的 `KAFKA_TOPICS` 一致 |
| local_file.enabled | bool | 否 | 是否启用本地文件（默认 true）|

## Golang SDK 使用

### 1. 安装依赖

```bash
go get github.com/hushine-tech/golang-lib/pkg/log
```

### 2. 初始化和使用

```go
package main

import (
    "context"
    "log"

    "github.com/hushine-tech/golang-lib/pkg/log"
)

func main() {
    // 初始化（启动时一次）
    if err := log.InitLog("log.json"); err != nil {
        panic(err)
    }
    defer log.Close()

    // 设置 session_id（可选）
    ctx := context.Background()
    ctx = log.WithSessionID(ctx, "my-session-123")

    // 基本日志
    log.Info(ctx, "root", "Application started")
    log.Info(ctx, "access", "GET /api/users")

    // Access 日志
    log.Access(ctx, log.AccessLogEntry{
        Method:        "POST",
        Path:          "/api/trade",
        RequestHeader: map[string]string{"Content-Type": "application/json"},
        RequestParams: map[string]any{"symbol": "BTCUSDT", "side": "BUY"},
        RequestBody:   `{"symbol":"BTCUSDT"}`,
        ResponseBody:  `{"orderId":12345}`,
        HTTPStatus:    200,
        LatencyMs:     42,
    })

    // 外部 API 日志（url：路由语义；full_url：完整地址含域名）
    log.ExtAPI(ctx, log.ExtAPILogEntry{
        APIName:       "Binance",
        URL:           "GET /api/v3/order",
        FullURL:       "https://api.binance.com/api/v3/order",
        RequestBody:   `{"symbol":"BTCUSDT"}`,
        ResponseBody:  `{"orderId":12345}`,
        HTTPStatus:    200,
        LatencyMs:     150,
        RequestParams: map[string]any{"symbol": "BTCUSDT"},
    })

    // SQL 日志
    log.SQL(ctx, log.SQLLogEntry{
        Statement:    "INSERT INTO orders VALUES ('BTCUSDT', 'BUY', 100)",
        RowsAffected: 1,
        LatencyMs:    5,
    })

    // WebSocket 日志（接收行情帧）
    log.WebSocket(ctx, log.WebSocketLogEntry{
        URL:       "GET /ws/btcusdt@kline_1m",
        FullURL:   "wss://stream.binance.com:9443/ws/btcusdt@kline_1m",
        EventType: "kline",
        Direction: "recv",
        Frame:     `{"e":"kline","s":"BTCUSDT","k":{"t":1710938625000}}`,
        LatencyMs: 3,
    })
}
```

### 3. 日志格式

```json
{
  "timestamp": 1710938625123,
  "log_time": "2026-03-20T15:30:25.123+08:00",
  "level": "INFO",
  "type": "access",
  "host": "trading-server-01",
  "message": "GET /api/users",
  "session_id": "my-session-123"
}
```

## Python SDK 使用

### 1. 安装

```bash
pip install py-log
```

### 2. 初始化和使用

```python
import log

# 初始化
logger = log.init_log("log.json")

# 使用 session context manager
with log.session("my-session-123"):
    log.info(None, log.Type.ACCESS, "GET /api/users")
    log.info(None, log.Type.ROOT, "Application started")

    # Access 日志
    logger.access_log(None, log.AccessLog(
        method="POST",
        path="/api/trade",
        request_header={"Content-Type": "application/json"},
        request_body='{"symbol":"BTCUSDT"}',
        response_body='{"orderId":12345}',
        http_status=200,
        request_params={"symbol": "BTCUSDT", "side": "BUY"},
        latency_ms=42,
    ))

    # 外部 API 日志
    logger.ext_api_log(None, log.ExtAPILog(
        api_name="Binance",
        url="GET /api/v3/order",
        full_url="https://api.binance.com/api/v3/order",
        request_header={},
        request_body='{"symbol":"BTCUSDT"}',
        response_body='{"orderId":12345}',
        http_status=200,
        latency_ms=150,
        request_params={"symbol": "BTCUSDT"},
    ))

    # SQL 日志
    logger.sql_log(None, log.SQLLog(
        statement="INSERT INTO orders VALUES ('BTCUSDT', 100)",
        rows_affected=1,
        latency_ms=5
    ))

    # WebSocket 日志（接收行情帧）
    logger.websocket_log(None, log.WebSocketLog(
        url="GET /ws/btcusdt@kline_1m",
        full_url="wss://stream.binance.com:9443/ws/btcusdt@kline_1m",
        event_type="kline",
        direction="recv",
        frame='{"e":"kline","s":"BTCUSDT","k":{"t":1710938625000}}',
        latency_ms=3,
    ))

# 关闭
log.close()
```

## ELK 部署

### 1. 创建共享 Docker 网络（external）

```bash
docker network create app-logs-net
```

> 若提示已存在可忽略。`elk/docker-compose.yml` 使用 external network `app-logs-net`，便于其它容器通过 `--network app-logs-net` 直接接入。

### 2. 启动 ELK Stack

```bash
cd elk
docker-compose up -d

# 等待服务就绪
./setup.sh
```

### 3. Kafka → Elasticsearch（kafka-es-bridge）

**设计目标**：业务只往 Kafka 写日志，与 Kibana/ES 解耦；以后要在 Kafka 上挂告警、归档、数仓等，只需增加 **新的 consumer（不同 `group.id`）**，无需改业务。

`elk/docker-compose.yml` 已包含 **`kafka-es-bridge`** 服务：从配置的 topic 消费 JSON，使用 `_bulk` 写入 ES，索引名为 `app-logs-YYYY.MM.DD`（日期优先取自消息里的 `timestamp` 毫秒或 `log_time`）。

默认订阅单个 topic：`app-logs`（与 SDK 默认 `kafka.topic` 一致）。

若 SDK 启用了 **`topic_prefix`**（按类型拆 topic：`{prefix}-root`、`{prefix}-access`、`{prefix}-websocket` 等），请在 compose 里把 `kafka-es-bridge` 的 `KAFKA_TOPICS` 改成逗号分隔列表，例如：

```yaml
environment:
  KAFKA_TOPICS: myapp-logs-system,myapp-logs-access,myapp-logs-ext_api,myapp-logs-websocket,myapp-logs-sql,myapp-logs-root
```

详细环境变量见 `elk/kafka-es-bridge/README.md`。

**可选**：仍保留 **Kafka Connect**（`localhost:8083`），便于日后接入官方/第三方 Connector；写入 ES 的路径已由 `kafka-es-bridge` 承担，一般**不必**再装 Elasticsearch Sink 插件。

### 2.1 端到端自检（推荐）

在写入 Kibana 前，可先验证 **Kafka → kafka-es-bridge → Elasticsearch**：

```bash
cd elk
chmod +x verify-pipeline.sh
./verify-pipeline.sh
```

**常见误判**：用 `docker exec`（没有 `-i`）配合 heredoc/管道给 `kafka-console-producer` 时，**数据不会进容器**，topic 里始终没有消息，bridge 看起来「卡住」。正确写法见 `elk/kafka-es-bridge/README.md`（必须使用 `docker exec -i`）。

### 3. Kibana 查看日志

1. 打开 http://localhost:5601
2. 进入 **Stack Management** → **Index Patterns**
3. 创建索引模式 `app-logs-*`
4. 选择 `timestamp` 作为时间字段
5. 进入 **Discover** 查看日志

### 4. Kibana 查询示例

```
# 查看所有 access 日志
type: "access"

# 查看特定 session
session_id: "my-session-123"

# 查看 SQL 慢查询
type: "sql" AND latency_ms > 100

# 查看 WebSocket 日志（如行情帧）
type: "websocket"

# 查看错误日志
level: "ERROR"
```

## 配置模式

### 模式 1：仅本地文件（调试用）

```json
{
  "output_dir": "/var/log/app",
  "kafka": {
    "enabled": false
  },
  "local_file": {
    "enabled": true
  }
}
```

### 模式 2：仅 Kafka（生产用）

```json
{
  "output_dir": "/tmp",  // 仍需临时目录
  "kafka": {
    "enabled": true,
    "brokers": ["kafka:29092"],
    "topic": "app-logs"
  },
  "local_file": {
    "enabled": false
  }
}
```

### 模式 3：本地 + Kafka（推荐）

```json
{
  "output_dir": "/var/log/app",
  "kafka": {
    "enabled": true,
    "brokers": ["kafka:29092"],
    "topic": "app-logs"
  },
  "local_file": {
    "enabled": true
  }
}
```

若设置 `topic_prefix`（按类型拆 topic），需同步修改 `elk/docker-compose.yml` 里 `kafka-es-bridge` 的 `KAFKA_TOPICS` 为逗号分隔的各 topic 列表（见下文「Kafka → Elasticsearch」）。

### 容器化业务接入（external network 模式）

业务容器和日志系统在同一台宿主机时，推荐加入 `app-logs-net` 并使用容器 DNS：

```bash
docker run --rm --network app-logs-net <your-image>
```

业务配置：

```json
{
  "kafka": {
    "enabled": true,
    "brokers": ["kafka:29092"],
    "topic": "app-logs"
  }
}
```

若业务不在 `app-logs-net`（或在另一台机器），使用宿主机可达地址：`<host-ip>:9092`。

## 可靠性保证

| 机制 | 说明 |
|------|------|
| SyncProducer | 等待 Kafka Broker ack 才返回 |
| 重试机制 | 失败重试 3 次，指数退避 |
| 本地 Fallback | 持续失败时写入本地 fallback 文件 |
| Buffer Channel | 非阻塞，业务不等待 |

## 故障排查

### 日志丢失检查

1. 检查 Kafka Broker 是否运行
2. 检查 `LOG_FALLBACK_DIR` 目录下是否有 fallback 文件
3. 查看 Elasticsearch 索引是否正常

### Kafka 连接问题

```bash
# 测试 Kafka 连接（单 topic 模式与默认 bridge 一致）
kafka-console-consumer --bootstrap-server localhost:9092 --topic app-logs
```

### 查看 Fallback 文件

```bash
ls -la /var/log/app/fallback_*.log
cat /var/log/app/fallback_*.log
```

## Docker 部署示例

```dockerfile
FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY . .
RUN go build -o myapp .

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /app/myapp .
COPY log.json .
CMD ["./myapp"]
```

```yaml
# docker-compose.yml
services:
  myapp:
    image: myapp:latest
    volumes:
      - ./log.json:/app/log.json:ro
      - app-logs:/var/log/app
    environment:
      - LOG_FALLBACK_DIR=/var/log/app

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports:
      - "9092:9092"

  elasticsearch:
    image: elasticsearch:8.11.0

  kibana:
    image: kibana:8.11.0

volumes:
  app-logs:
```