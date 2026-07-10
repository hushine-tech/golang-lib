# Elemental

一套 Go 语言的日志和中间件库，支持多类型日志采集、传输和存储。

## 核心功能

| 组件 | 说明 |
|---|---|
| **pkg/log** | 日志核心库，支持 Kafka、Elasticsearch 输出 |
| **middleware** | HTTP / gRPC / Kafka / SQL / WebSocket 中间件，自动记录请求/响应日志 |
| **log-shipper** | 日志采集器，支持文件轮转和 checkpoint 持久化 |
| **elk/kafka-es-bridge** | Kafka → Elasticsearch 数据桥接 |

## 日志类型

所有日志统一以 JSON 格式输出到 Kafka / Elasticsearch，支持以下类型：

| 类型 | 来源 | 说明 |
|---|---|---|
| `ext_api` | httpclient | HTTP 请求，包含 URL、状态码、延迟、请求参数、响应体 |
| `websocket` | wsclient | WebSocket 消息，包含方向、帧内容 |
| `sql` | sqlmiddleware | SQL 写操作，包含语句、影响行数、延迟 |
| `grpc_access` | grpc interceptor | gRPC 服务端 unary 请求，包含方法、状态、延迟 |
| `grpc_ext` | grpc interceptor | gRPC 扩展日志 |
| `kafka_sent` | kafka middleware | Kafka 消息发送，包含 topic、partition、offset |
| `kafka_recv` | kafka middleware | Kafka 消息消费 |

## 目录结构

```
elemental/
├── pkg/
│   └── log/              # 日志核心库
│       ├── logger.go          # Logger 主入口
│       ├── entry.go           # 日志条目结构
│       ├── config.go          # 配置加载
│       ├── kafka.go           # Kafka 输出
│       ├── elasticsearch.go   # Elasticsearch 输出
│       ├── format.go          # JSON 格式化
│       ├── global.go          # 全局 logger
│       └── session.go         # Session 管理
├── middleware/
│   ├── httpclient/       # HTTP 客户端中间件
│   ├── wsclient/         # WebSocket 客户端中间件
│   ├── grpc/             # gRPC Server Unary Interceptor
│   ├── kafka/            # KafkaProducerMiddleware
│   └── sqlmiddleware/    # SQL 写操作拦截
├── examples/
│   ├── binance-kline/    # Binance K线采集示例
│   ├── binance-ws/       # Binance WebSocket 示例
│   └── e2e-all-types/    # 全日志类型端到端示例
├── elk/
│   └── kafka-es-bridge/  # Kafka → Elasticsearch 桥接
├── log-shipper/
│   ├── cmd/              # 主程序入口
│   └── internal/
│       ├── config/       # 配置
│       ├── harvester/   # 日志收割
│       ├── rotation/    # 文件轮转
│       └── checkpoint/  # checkpoint 持久化
└── docs/                # 部署文档
```

## Middleware 日志格式

### ext_api（HTTP 请求）

```json
{
  "type": "ext_api",
  "api_name": "futures_kline_rest",
  "url": "GET /fapi/v1/klines",
  "full_url": "https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1m",
  "http_status": 200,
  "latency_ms": 45,
  "request_params": {"symbol": "BTCUSDT", "interval": "1m"},
  "response_body": "[...]"
}
```

### websocket（WebSocket 消息）

```json
{
  "type": "websocket",
  "full_url": "wss://stream.binance.com:9443/ws/btcusdt@kline_1m",
  "event_type": "recv",
  "direction": "recv",
  "frame": "{\"k\":{...}}"
}
```

### sql（数据库写入）

```json
{
  "type": "sql",
  "statement": "INSERT INTO futures_klines_BTCUSDT_2026 ...",
  "rows_affected": 1,
  "latency_ms": 3
}
```

### grpc_access（gRPC 服务端请求）

```json
{
  "type": "grpc_access",
  "method": "/pb.MarketDataService/GetKlines",
  "peer_addr": "127.0.0.1:54321",
  "latency_ms": 12,
  "status_code": "OK"
}
```

### kafka_sent（Kafka 消息发送）

```json
{
  "type": "kafka_sent",
  "topic": "market-data",
  "partition": 0,
  "offset": 12345
}
```

## 部署

### Kafka + Elasticsearch 部署

详见 [docs/elk-deployment.md](docs/elk-deployment.md)。

### Linux 部署

详见 [docs/linux-deployment.md](docs/linux-deployment.md)。

## 使用示例

```go
import (
    "net/http"

    "github.com/hushine-tech/golang-lib/middleware/httpclient"
)

req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
if err != nil {
    return err
}
client := httpclient.New(http.DefaultClient, loggerAdapter, "binance")
resp, err := client.Do(ctx, req)
// 请求会自动记录 ext_api 日志到 Kafka
```

```go
import (
    grpcmw "github.com/hushine-tech/golang-lib/middleware/grpc"
    "google.golang.org/grpc"
)

grpcServer := grpc.NewServer(
    grpc.UnaryInterceptor(grpcmw.UnaryServerInterceptor(loggerAdapter)),
)
```

## 依赖

- **Go**: 1.25.0
- **Kafka**: 消息队列
- **Elasticsearch**: 日志存储（可选）
- **PostgreSQL / TimescaleDB**: SQL 日志存储（可选）

## 相关项目

- [scraper](https://github.com/hushine-tech/scraper) — 使用 elemental 构建的加密货币数据采集服务
