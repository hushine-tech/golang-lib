# kafka-es-bridge

将 Kafka 中的 **JSON 日志消息**（与 Go/Python SDK 产出格式一致）批量写入 **Elasticsearch**，实现：

- **业务与下游解耦**：业务只向 Kafka 生产；检索、告警、归档由独立服务完成。
- **易扩展**：同一批 topic 上可再挂其它 consumer（不同 `group.id`），把日志同步到对象存储、风控、数仓等，而不改业务代码。

## 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `KAFKA_BROKERS` | `kafka:29092` | 逗号分隔 |
| `KAFKA_TOPICS` | `app-logs` | 逗号分隔；若 SDK 使用 `topic_prefix`，需列出各类型 topic |
| `KAFKA_GROUP_ID` | `kafka-es-bridge` | Consumer group |
| `ES_URL` | `http://elasticsearch:9200` | ES 根地址 |
| `ES_INDEX_PREFIX` | `app-logs` | 索引名 `{prefix}-{yyyy.MM.dd}`，日期取自消息 `timestamp`（毫秒）或 `log_time` |
| `BATCH_SIZE` | `200` | 批量条数 |
| `BATCH_FLUSH_MS` | `2000` | 最长等待时间再刷写 |
| `DROP_INVALID_JSON` | `true` | 非 JSON 消息是否跳过并提交 offset（避免毒消息卡死） |

## SDK `topic_prefix` 与订阅列表

当 `topic_prefix` 非空时，Go SDK 会按日志类型写入 topic：`{prefix}-{type}`，其中 `type` 为 `system`、`access`、`ext_api`、`websocket`、`sql`、`root`。

示例 `KAFKA_TOPICS`：

```text
myapp-logs-system,myapp-logs-access,myapp-logs-ext_api,myapp-logs-websocket,myapp-logs-sql,myapp-logs-root
```

## 本地构建（二进制）

在 **`elk/kafka-es-bridge` 目录**下执行（与 `go.mod` 同目录）：

```bash
cd elk/kafka-es-bridge
go build -o kafka-es-bridge .
```

## Docker

### 方式一：与 ELK 一起（推荐）

由仓库根目录 `elk/docker-compose.yml` 中的 `kafka-es-bridge` 服务**自动构建镜像并启动**：

```bash
cd elk
docker compose build kafka-es-bridge
docker compose up -d kafka-es-bridge
```

### 方式二：单独构建镜像（不经过 compose）

在**仓库根目录**执行（`Dockerfile` 的构建上下文必须是 `elk/kafka-es-bridge`，以便复制 `go.mod` / 源码）：

```bash
docker build -t kafka-es-bridge:latest -f elk/kafka-es-bridge/Dockerfile elk/kafka-es-bridge
```

## 常见问题：bridge「收不到」消息

在宿主机用 `docker exec` 往 `kafka-console-producer` 喂数据时，**必须加 `-i`**，否则标准输入不会进容器，**topic 里实际 0 条消息**，bridge 会一直空闲。

正确示例：

```bash
echo '{"timestamp":1730000000000,"log_time":"2024-10-27T00:00:00Z","level":"INFO","type":"root","host":"h","message":"hi","session_id":"s1"}' \
  | docker exec -i kafka kafka-console-producer --bootstrap-server localhost:9092 --topic app-logs
```

端到端自检脚本（Kafka → bridge → ES）：

```bash
cd elk && chmod +x verify-pipeline.sh && ./verify-pipeline.sh
```

调试 bridge 内部（消费/重平衡日志）：

```yaml
environment:
  DEBUG_BRIDGE: "1"
```
