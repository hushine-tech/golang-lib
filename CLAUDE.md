# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**Elemental** — Go 日志和中间件库，通过 Kafka 将结构化 JSON 日志发送到 ELK，同时支持本地文件和 Elasticsearch 直写。模块路径：`github.com/hushine-tech/golang-lib`。

## Build & Test Commands

```bash
# Build all packages
go build ./...

# Run all tests
go test ./...

# Run tests for a specific package
go test ./middleware/httpserver/...

# Run a single test by name
go test ./middleware/httpserver/... -run TestMiddleware_BasicGET

# Run with race detector (recommended for middleware code)
go test -race ./...

# Build and run end-to-end demo
go run ./examples/e2e-all-types/main.go
```

No Makefile, linter config, or CI pipeline exists. Tests use the standard `testing` package only.

## Architecture

### Log Pipeline

```
业务代码 → middleware (自动采集) → pkg/log 全局函数 → 3 个后端
                                                      ├── 本地文件 (logger.go)
                                                      ├── Kafka (kafka.go, 10k 缓冲, 3次重试)
                                                      └── Elasticsearch (elasticsearch.go, HTTP 直写)
```

`pkg/log/global.go` 是中枢：`InitLog(configPath)` 初始化所有后端，全局函数 (`Info`, `Access`, `GRPCExt` 等) 将日志分发到已启用的后端。每个后端调用被 `safeBackendCall` 包装，单个后端 panic 不会传播到业务层。

### Core Logging (`pkg/log/`)

- **Logger 接口** (`logger.go`): 13 个方法 — 5 个通用级别 (`Info/Debug/Warn/Error/Fatal`) + 8 个结构化类型 (`Access/ExtAPI/SQL/WebSocket/GRPCAccess/GRPCExt/KafkaSent/KafkaRecv`)
- **日志类型** (`types.go`): 10 种 `LogType`，每种对应独立的 Entry struct 和独立的日志文件/Kafka topic
- **Session 追踪** (`session.go`): `WithSessionID(ctx, id)` / `GetSessionID(ctx)` 在 context 中传播 session ID
- **公共字段**: 所有日志包含 `timestamp`(ms)、`log_time`(RFC3339Nano)、`level`、`type`、`host`、`message`(≤65536 字符)、`session_id`

### Middleware 设计模式

所有 middleware 遵循统一模式：

1. **小接口注入** — 每个 middleware 定义私有的最小 logger 接口（如 `accessLogger`），只暴露需要的方法，不依赖完整的 `Logger`
2. **结构化 Entry** — 使用 `pkg/log/types.go` 中预定义的 Entry struct
3. **Panic Recovery** — 服务端 middleware（httpserver/grpc/sqlmiddleware）用 `defer recover()` 捕获 handler panic，写 Fatal 日志，返回错误响应；客户端 middleware（grpcclient）仅在日志写入层 recover

### Middleware 清单

| 包 | 角色 | 公开 API | 日志类型 | Panic Recovery |
|---|---|---|---|---|
| `middleware/httpserver` | HTTP 服务端 | `Middleware(logger) func(http.Handler) http.Handler` | `AccessLogEntry` | handler panic → 500 |
| `middleware/grpc` | gRPC 服务端 | `UnaryServerInterceptor(logger)` | `GRPCAccessLogEntry` | handler panic → Internal |
| `middleware/grpcclient` | gRPC 客户端 | `UnaryClientInterceptor(logger)` / `StreamClientInterceptor(logger)` | `GRPCExtLogEntry` | logCall 内 recover |
| `middleware/httpclient` | HTTP 客户端 | `New(client, logger, apiName)` → `Client.Do(ctx, req)` | `ExtAPILogEntry` | 无 |
| `middleware/sqlmiddleware` | SQL | `New(next, logger)` → `Middleware.ExecContext(ctx, query, args)` | `SQLLogEntry` | panic → error |
| `middleware/wsclient` | WebSocket | `New(dialer, logger)` → `Client.Connect/Send/Recv/Close` | `WebSocketLogEntry` | 无 |
| `middleware/kafka` | Kafka 生产者 | `NewKafkaProducerMiddleware(producer, logger)` → `Send(ctx, topic, key, value)` | `KafkaSentLogEntry` | 无 |

### 辅助服务

- **`elk/kafka-es-bridge/`** — 独立进程，消费 Kafka → 批量写入 ES（`/_bulk` API），配置通过环境变量
- **`log-shipper/`** — 独立进程，监控本地日志文件 → 批量写入 ES，支持 checkpoint 持久化和文件轮转检测

## Key Dependencies

- `github.com/IBM/sarama` — Kafka 客户端
- `google.golang.org/grpc` — gRPC
- `github.com/gorilla/websocket` — WebSocket
- `github.com/google/uuid` — Session ID 生成

## Configuration

日志配置通过 JSON/YAML 文件加载（`pkg/log/config.go`），支持三路输出独立开关：

```yaml
output_dir: "/var/log/app"
local_file:
  enabled: true
kafka:
  enabled: true
  brokers: ["kafka:29092"]
  topic: "app-logs"
  topic_prefix: "app-logs"    # 按日志类型生成 topic: app-logs-ext_api
elasticsearch:
  enabled: false
  addresses: ["http://elasticsearch:9200"]
  index_prefix: "app-logs"    # 按日期生成 index: app-logs-2026.01.01
```

示例配置见 `examples/log-kafka-demo.json` 和 `examples/log-local-demo.json`。
