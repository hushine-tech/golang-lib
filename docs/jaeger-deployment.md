# Jaeger Tracing 部署指南

本文档介绍如何部署 Jaeger 分布式追踪栈,以及业务服务如何通过 OTLP 协议接入。
结构与 [elk-deployment.md](./elk-deployment.md) 保持一致 —— 同一份 docker-compose.yml 同时管理 ELK 和 Jaeger,两者公用 `app-logs-net` 网络。

## 架构

```
┌──────────────────────┐                         ┌────────────────────────────┐
│  业务服务 (每一个)     │                         │  jaeger-all-in-one         │
│                      │                         │  (单容器打包 5 组件)         │
│  interceptor 抓 span │                         │                            │
│          ↓           │  OTLP HTTP (:4318)      │  Collector      ← 接收     │
│  BatchSpanProcessor  │  ─────────────────────→ │     ↓                      │
│  (~2s 批量 flush)    │  protobuf over HTTP     │  In-memory 存储              │
│          ↓           │                         │     ↓                      │
│  OTLPSpanExporter    │                         │  Query API                 │
└──────────────────────┘                         │     ↓                      │
      ×4 服务                                     │  UI (:16686)   ← 浏览器访问 │
   core-service                               └────────────────────────────┘
   quant-handler
   strategy-service (Python)
   scraper
```

SDK 集成和日志路径是**同构**的,对照:

|      | 日志 | Tracing |
|------|------|---------|
| 采集库 | `golang-lib/pkg/log` / `strategy-library/utils/log` | OpenTelemetry SDK |
| 采集点 | middleware 自动记录 | interceptor 在 gRPC 边界 start/end span |
| 传输 | Kafka (`app-logs-*` topic) | OTLP HTTP `:4318` |
| 接收 + 批处理 | `kafka-es-bridge`(独立进程) | Jaeger Collector(和 Jaeger 打包) |
| 存储 | Elasticsearch | Jaeger in-memory(可换 badger / ES) |
| 展示 | Kibana | Jaeger UI |

唯一结构差:日志走 Kafka 解耦,tracing 服务直连 Jaeger。OTLP exporter 内置重试 + batch,短暂网络抖动可吸收;生产规模再考虑拆出独立 OTel Collector(见文末"升级路径")。

## 前置要求

- Docker + Docker Compose 已装
- 外部网络 `app-logs-net` 已建(ELK 已在用,一般已存在)
- 主机内存 ≥ 1GB 给 Jaeger all-in-one(`-Xms1g -Xmx1g` 级别)

## 快速部署

### 1. 确认 `app-logs-net` 网络存在

```bash
docker network ls | grep app-logs-net
# 若不存在:
docker network create app-logs-net
```

### 2. 启动 Jaeger

Jaeger 的 service 定义已经在同一个 `elk/docker-compose.yml` 里,和 ELK 共享网络。

```bash
cd elk
docker compose up -d jaeger
```

> **绕过依赖健康检查**:如果 Kafka 容器 healthcheck 偶发 unhealthy 会阻止
> `docker compose up`,用 `--no-deps` 跳过:
> ```bash
> docker compose up -d --no-deps jaeger
> ```

### 3. 等待服务就绪

```bash
# UI (应返回 HTML)
curl -fsS http://localhost:16686/ > /dev/null && echo "UI OK"

# 查询 API (应返回 JSON)
curl -fsS http://localhost:16686/api/services
# => {"data":["jaeger-all-in-one",...],"total":...}
```

### 4. 触发端到端验证

业务服务 restart + 发一次触发跨服务调用的 HTTP,然后跑:

```bash
bash scripts/verify_tracing.sh
```

该脚本做了:
- POST `/api/auth/signup` 触发 quant-handler → core-service
- 等 OTLP batch flush(默认 7s)
- 查询 Jaeger API,确认 trace 覆盖 {quant-handler, core-service}
- 查询 ES `app-logs-*`,确认 `trace_id` 字段已落盘

---

## docker-compose.yml 配置

`elk/docker-compose.yml` 里的 Jaeger 段:

```yaml
services:
  jaeger:
    image: jaegertracing/all-in-one:1.57
    container_name: jaeger
    ports:
      - "16686:16686"   # Jaeger Query UI + API
      - "16685:16685"   # Jaeger Query gRPC API
      - "4318:4318"     # OTLP HTTP receiver ← 业务服务打这个
      - "4317:4317"     # OTLP gRPC receiver
      - "14268:14268"   # Jaeger Thrift HTTP receiver (legacy)
      - "14250:14250"   # Jaeger gRPC native receiver (legacy)
    environment:
      - COLLECTOR_OTLP_ENABLED=true
      # 默认是 in-memory 存储(重启丢历史);要持久化见"升级路径"
    networks:
      - elk
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://localhost:16686/api/services || exit 1"]
      interval: 15s
      timeout: 5s

networks:
  elk:
    external: true
    name: app-logs-net
```

**all-in-one 把以下 5 个组件打包成单进程**:

| 组件 | 作用 |
|------|------|
| Agent (legacy) | 老 UDP 批量转发(1.35+ 起官方不推荐) |
| Collector | **OTLP / Jaeger / Zipkin 接收端**,验证、批处理、限流 |
| Query | 搜索 API + UI 后端(:16685/:16686) |
| In-memory 存储 | 默认后端,进程重启就丢历史 |
| Sampling | 采样控制(默认 always_on,全量采集) |

生产规模拆开见文末。

---

## 服务端口

| 端口 | 协议 | 角色 |
|----:|------|------|
| **4318** | OTLP HTTP | 业务服务上报端(默认用这个) |
| 4317 | OTLP gRPC | 上报端(protobuf over gRPC,速率略高) |
| 14250 | Jaeger gRPC native | Jaeger 原生协议(旧 Jaeger client) |
| 14268 | Jaeger Thrift HTTP | 旧协议 |
| **16686** | HTTP | **浏览器访问 UI**、Query REST API |
| 16685 | gRPC | Query gRPC API(给自动化工具用) |
| 14269 | HTTP | `/metrics` (Collector 自身 Prometheus 指标) |

---

## 业务服务如何接入

### Go 服务(`core-service` / `quant-handler` / `scraper`)

Go 服务复用 `golang-lib` 三处:

1. **`pkg/log/tracer.go` 的 `InitTracerFromConfig`** — 初始化全局 TracerProvider
2. **`middleware/grpc.UnaryServerInterceptor`** — gRPC server 入站抽取 traceparent + 起 SERVER span
3. **`middleware/grpcclient.UnaryClientInterceptor`** — gRPC client 出站注入 traceparent + 起 CLIENT span

main.go 骨架:

```go
import (
    grpcmw "github.com/hushine-tech/golang-lib/middleware/grpc"
    grpcclientmw "github.com/hushine-tech/golang-lib/middleware/grpcclient"
    elog "github.com/hushine-tech/golang-lib/pkg/log"
)

func main() {
    cfg, _ := config.Load(*configPath)

    // 1. 先 init 日志
    logger.InitWithConfig(&cfg.Log)

    // 2. 再 init tracer —— 顺序关键:interceptor 在 NewServer 时抓全局 tracer
    tracerShutdown, err := elog.InitTracerFromConfig(cfg.Log.Tracing)
    if err != nil {
        log.Printf("init tracer: %v (continuing without tracing)", err)
    }
    defer tracerShutdown(context.Background())

    // 3. 建 gRPC server/client,挂 middleware
    grpcSrv := grpc.NewServer(
        grpc.UnaryInterceptor(grpcmw.UnaryServerInterceptor(logger.Instance())),
    )
    conn, _ := grpc.DialContext(ctx, targetAddr,
        grpc.WithTransportCredentials(insecure.NewCredentials()),
        grpc.WithUnaryInterceptor(grpcclientmw.UnaryClientInterceptor(logger.Instance())),
    )
    // ...
}
```

`scraper` 是个例外:历史原因它继续从 `log-config.json` 里读 tracing 配置(不走 `config.yaml`),init 用的是 `elog.InitTracer("log-config.json")`。其余 3 个 Go 服务都从 `config.yaml` 的 `log.tracing:` 读。

### Python 服务(`strategy-service`)

Python 侧三处:

1. **`strategy-library/utils/log/tracer.py` 的 `init_tracer(service_name, endpoint)`**
2. **`strategy-library/utils/log/grpc_interceptors.ServerAccessInterceptor`** — Python gRPC server 入站
3. **`strategy-library/utils/log/grpc_interceptors.ClientExtInterceptor`** — Python gRPC client 出站

`hushine-runtime start`（实现位于 `strategy-service/strategy_service/cli/hushine_runtime.py`）:

```python
from strategy_service.config import Config

def _init_tracer(cfg: Config) -> None:
    t = cfg.log.tracing
    if not t.enabled:
        return
    try:
        from utils.log.tracer import init_tracer
        init_tracer(service_name=t.service_name, endpoint=t.endpoint)
    except Exception as e:
        logger.warning("init_tracer failed: %s", e)

def main() -> None:
    cfg = Config.load(args.config); cfg.apply_env_overrides()

    _init_log_with_kafka(cfg)
    _init_tracer(cfg)                       # ← 必须在 RuntimeChannel client/server setup 前
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        interceptors=[ServerAccessInterceptor()],
    )
    # ...
```

对于 gRPC client:

```python
from utils.log import ClientExtInterceptor

channel = grpc.insecure_channel(addr)
channel = grpc.intercept_channel(
    channel, ClientExtInterceptor(target_service=addr),
)
stub = pb_grpc.SomeServiceStub(channel)
```

**Optional dependency**:`opentelemetry` 不装时 `ClientExtInterceptor` / `ServerAccessInterceptor` **优雅退回到纯日志**(仍写 grpc_access / grpc_ext,但 span 不起、metadata 不注入 traceparent)。最小容器 / 单测环境下不需要安装 OTel 包。

---

## 配置

每个服务的 `config.yaml`(或 scraper 的 `log-config.json`)里 `log.tracing:` 字段:

```yaml
log:
  tracing:
    enabled: true                          # opt-in;false 时挂 noop provider
    endpoint: "http://192.168.66.13:4318"  # OTLP HTTP receiver
    service_name: "core-service"         # Jaeger UI 里显示的 service 名
```

### Env var override(Python / Go 一致)

| Env var | 作用 |
|---------|------|
| `LOG_TRACING_ENABLED`      | true/false,覆盖 `log.tracing.enabled` |
| `LOG_TRACING_ENDPOINT`     | OTLP URL,覆盖 `log.tracing.endpoint` |
| `LOG_TRACING_SERVICE_NAME` | 覆盖 `log.tracing.service_name`(部署多实例时区分用) |

---

## 验证

### 快速:verify_tracing.sh

```bash
bash scripts/verify_tracing.sh
# => ✓ found trace: <trace_id>
# => ✓ services in trace: core-service,quant-handler
# => ✓ ES has N log entries carrying this trace_id
```

预期服务集可覆盖更广(含 strategy-service；order.v1 由 core-service 承载):

```bash
EXPECT_SERVICES=quant-handler,core-service,strategy-service \
  RUN_E2E=1 bash scripts/verify_tracing.sh
```

`RUN_E2E=1` 需要预先 seed 账号 + 挂载策略(见 `strategy-service/scripts/seed_test_strategies.py`)。

### 手动排错:Jaeger API

```bash
# 1. 列已注册服务(应该包含所有业务服务)
curl -s http://192.168.66.13:16686/api/services

# 2. 查询最近 5 分钟 service=quant-handler 的 trace
END=$(date +%s)000000
START=$((END - 300000000))
curl -s "http://192.168.66.13:16686/api/traces?service=quant-handler&limit=5&start=$START&end=$END" \
  | python3 -m json.tool | head -20

# 3. 查具体某个 trace 的完整 span 树
curl -s "http://192.168.66.13:16686/api/traces/<trace_id>" | python3 -m json.tool
```

### 日志关联(Kibana)

trace_id 作为 keyword 字段索引在 `app-logs-*`:

```
type : "grpc_access" AND trace_id : "<trace_id>"
```

在 Kibana 选 **Last 15 minutes** 时间窗,应该看到同一条 trace 涉及的所有服务的所有 log 行。

---

## 常见问题

### 所有 log 里 `trace_id` / `span_id` 都是空字符串

**可能原因 1** — 服务进程的 TracerProvider 是 **noop**:
- 检查服务启动日志有没有 `init tracer: ... continuing without tracing`
- 检查 `log.tracing.enabled` 是不是 false
- 检查 Jaeger 容器是不是在跑(`curl :4318/v1/traces` 应该 405)

**可能原因 2** — OTel SDK 版本冲突,`init_tracer` 静默 fail:
- 已知 bug:Go 侧 `semconv/v1.26.0` 和 SDK 默认的 `v1.40.0` 冲突,`resource.Merge` 抛 "conflicting Schema URL"。`tracer.go` 已用 `resource.NewSchemaless` 绕开 —— 用 golang-lib ≥ 当前 HEAD 就没问题
- 已知 bug:Python 侧 OTel 1.20+ `CompositeTextMapPropagator` 改名 `CompositePropagator`。`strategy-library/utils/log/tracer.py` 已用双名 import 兼容 —— 用 strategy-library ≥ 当前 HEAD 就没问题

**可能原因 3** — Python interceptor 缓存了 noop tracer:
- 已知 bug(已修):`grpc_interceptors.py` 不能在 module 顶层 `_TRACER = get_tracer(...)`,因为 import 时 `init_tracer` 还没跑,ProxyTracerProvider 还是 noop。要用 `_get_tracer()` 每次调用时取。**当前 HEAD 代码已经是这样**

### Jaeger UI 里 trace 只有 1 个 span(断链)

调用方没注入 traceparent。排查:
- 客户端有没有挂 `UnaryClientInterceptor`(Go)或 `ClientExtInterceptor`(Python)
- `middleware/grpc/interceptor.go` 里 `otel.GetTextMapPropagator()` 要在 `InitTracerFromConfig` 后才返回正确 propagator —— 同样,init 顺序不对就坏

### `docker compose up jaeger` 因 kafka unhealthy 被卡

Jaeger 本身跟 Kafka 没有运行时依赖,是 compose 里的 `depends_on.condition: service_healthy` 把它们绑了一起。Kafka 偶发 healthcheck failed 时 Jaeger 也起不来。绕开:

```bash
docker compose up -d --no-deps jaeger
```

---

## 升级路径

### 级别 1:持久化存储(30 秒改动)

默认 in-memory,容器重启丢历史 trace。换成 badger(本地文件):

```yaml
jaeger:
  image: jaegertracing/all-in-one:1.57
  environment:
    - COLLECTOR_OTLP_ENABLED=true
    - SPAN_STORAGE_TYPE=badger
    - BADGER_EPHEMERAL=false
    - BADGER_DIRECTORY_VALUE=/badger/data
    - BADGER_DIRECTORY_KEY=/badger/key
  volumes:
    - jaeger_data:/badger
# volumes 段:
volumes:
  jaeger_data:
```

换 Elasticsearch(和日志共用):

```yaml
jaeger:
  environment:
    - SPAN_STORAGE_TYPE=elasticsearch
    - ES_SERVER_URLS=http://elasticsearch:9200
```

### 级别 2:前置 OTel Collector(中等改动)

流量到千 RPS 级别、需要采样 / 脱敏 / 多后端导出时,在业务服务和 Jaeger 之间插一层独立 Collector:

```yaml
otel-collector:
  image: otel/opentelemetry-collector-contrib:latest
  command: ["--config=/etc/otelcol/config.yaml"]
  ports:
    - "4318:4318"    # 现在业务打这里
  configs:
    - otelcol-config

jaeger:
  image: jaegertracing/all-in-one:1.57
  # 4318 不再向外暴露,只接收 otel-collector 内部转发
  environment:
    - COLLECTOR_OTLP_ENABLED=true
```

`otel-collector-config.yaml` 的 pipeline:

```yaml
receivers:
  otlp:
    protocols:
      http: { endpoint: 0.0.0.0:4318 }
processors:
  batch: {}
  tail_sampling:
    policies:
      - { name: errors-always, type: status_code, status_code: { status_codes: [ERROR] } }
      - { name: slow-always,  type: latency,     latency:     { threshold_ms: 500 } }
      - { name: rest-10pct,   type: probabilistic, probabilistic: { sampling_percentage: 10 } }
exporters:
  otlp/jaeger:
    endpoint: jaeger:4317
    tls: { insecure: true }
service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch, tail_sampling]
      exporters: [otlp/jaeger]
```

业务服务**不改代码**,`config.yaml` 里 endpoint 仍然是 `http://192.168.66.13:4318`,只是这次打到 OTel Collector 而非 Jaeger。

### 级别 3:Jaeger 各组件分离 + Elasticsearch 存储

大规模集群或高可用需求,拆成独立容器:`jaeger-collector` / `jaeger-query` / Elasticsearch / Kafka(写入缓冲) / `jaeger-ingester`。这一级一般配合 Kubernetes + Operator 部署,不在本仓库 compose 管辖内。

---

## 参考

- OpenTelemetry Python SDK: <https://opentelemetry.io/docs/languages/python/>
- OpenTelemetry Go SDK: <https://opentelemetry.io/docs/languages/go/>
- Jaeger docs: <https://www.jaegertracing.io/docs/>
- OTLP spec: <https://github.com/open-telemetry/opentelemetry-specification/tree/main/specification/protocol>
- W3C Trace Context: <https://www.w3.org/TR/trace-context/>
