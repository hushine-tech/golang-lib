# Linux 环境部署指南（Kafka + ELK + kafka-es-bridge）

本文说明在 **Linux 服务器** 上从零部署本仓库提供的日志基础设施：**每一步在做什么**、**各组件职责**、以及 **数据如何流动**。适用于在另一台机器上复现与上线前评估。

> 与「SDK 接入、log.json 配置」相关的概要仍见 [deployment-guide.md](./deployment-guide.md)；本文侧重 **基础设施部署与原理**。

---

## 一、整体原理（为什么要这些组件）

### 1.1 设计目标

- **业务解耦**：业务进程只负责把结构化日志发到 **Kafka**（或可选写本地文件），不关心 Kibana、索引模板、ILM 等细节。
- **可靠缓冲**：Kafka 作为持久化消息队列，消费端故障时消息仍可保留（需合理配置 retention；当前 compose 为单节点开发形态）。
- **可扩展**：同一批 Topic 上可增加 **其它 Consumer Group**（告警、归档、数仓），无需改业务代码。
- **可观测**：**Elasticsearch** 存检索数据，**Kibana** 做查询与大盘。

### 1.2 数据流（端到端）

```
业务 (Go/Python SDK, InitLog)
        │
        │  JSON 一行一条（含 timestamp / log_time / type / session_id 等）
        ▼
   Kafka Topic（如 app-logs，或 topic_prefix 下的多 Topic）
        │
        │  Consumer Group: kafka-es-bridge
        ▼
   kafka-es-bridge（批量 _bulk 写入）
        ▼
   Elasticsearch 索引 app-logs-YYYY.MM.DD
        │
        ▼
   Kibana（Discover / 仪表盘）
```

### 1.3 与「直接写 ES」的区别

本方案通过 **Kafka** 做边界：业务不直连 ES，避免 ES 抖动或变更影响业务；后续新增下游只消费 Kafka 即可。

---

## 二、组件一览（Compose 里都是干什么的）

| 组件 | 镜像/构建 | 作用 | 说明 |
|------|-----------|------|------|
| ~~Zookeeper~~ | ~~`cp-zookeeper:7.5.0`~~ | ~~协调 Kafka~~ | **已废弃**，使用 Kafka KRaft 模式无需 Zookeeper。 |
| **Kafka** | `cp-kafka:7.5.0` | 日志总线 | 接收 SDK 生产的 JSON；按 Topic 分区持久化；供 bridge 与其它 consumer 订阅。 |
| **kafka-es-bridge** | 本仓库 `elk/kafka-es-bridge` 构建 | Kafka → ES | 订阅配置的 Topic，攒批后调 ES **`_bulk` API**；按消息内时间写入 `app-logs-*.MM.dd`。 |
| **Elasticsearch** | `elasticsearch:8.11.0` | 存储与检索 | 存文档、倒排索引；本 compose **关闭安全认证**（仅适合内网/开发）。数据在卷 `es_data`。 |
| **Kibana** | `kibana:8.11.0` | 可视化 | 连同一 ES；用索引模式 `app-logs-*` 查日志。 |
| **Kafka Connect**（可选） | `cp-kafka-connect:7.5.0` | 集成框架 | **当前写入 ES 不依赖它**；预留日后接 JDBC、S3 等 Connector。REST 默认 `8083`。 |

### 2.1 网络与监听（非常重要）

- **Docker 内部**：服务名互通，例如 bridge 连 `kafka:29092`、`http://elasticsearch:9200`。
- **External network**：compose 使用 external network `app-logs-net`，其它容器可通过 `docker run --network app-logs-net ...` 直接接入。
- **宿主机上的业务**：默认 compose 将 Kafka 暴露为 **`宿主机:9092`**，且 `KAFKA_ADVERTISED_LISTENERS` 里 **`PLAINTEXT_HOST` 为 `localhost:9092`**。
  - **业务与 Docker 在同一台 Linux 上**：`log.json` 里 `brokers: ["127.0.0.1:9092"]` 或 `localhost:9092` 即可。
  - **业务容器加入 app-logs-net**：`log.json` 里使用 `brokers: ["kafka:29092"]`（推荐）。
  - **业务在另一台机器上**：必须把 `PLAINTEXT_HOST` 改成 **该 Kafka 宿主机可被访问的 IP/域名:9092**（见下文「远程业务机」），否则客户端会连到错误的 advertised 地址而失败。

---

## 三、部署前准备

### 3.1 软件

- **Docker Engine**（建议 20.10+）
- **Docker Compose** v2（`docker compose` 子命令）

验证：

```bash
docker version
docker compose version
```

### 3.2 资源建议（当前 compose 默认值）

| 项目 | 建议 |
|------|------|
| 内存 | **≥ 8GB** 物理内存较稳妥（Elasticsearch 默认 `-Xms2g -Xmx2g`，另有 Kafka、Kibana 等） |
| 磁盘 | ES 数据卷会增长；预留日志与索引空间 |
| CPU | 2 核可用，生产建议更高 |

### 3.3 获取代码

```bash
git clone <你的仓库地址> logger
cd logger
```

以下命令默认在 **`logger/elk`** 目录执行。

---

## 四、逐步部署（每一步在做什么）

### 步骤 1：启动所有容器

```bash
docker network create app-logs-net
cd elk
docker compose up -d
```

**作用**：

- 按依赖顺序拉起 ZK → Kafka →（可选）Connect、ES → Kibana、并 **构建/启动 kafka-es-bridge**。
- 使用 external network `app-logs-net`，各服务与外部业务容器可在同一网络互通。
- ES 使用命名卷 **`es_data`** 持久化数据（删容器不丢索引，除非删卷）。

**查看状态**：

```bash
docker compose ps
```

### 步骤 2：运行 `setup.sh`（初始化 ES / Kibana 侧规则）

```bash
chmod +x setup.sh start.sh stop.sh verify-pipeline.sh
./setup.sh
```

**`setup.sh` 逐步做什么**：

| 顺序 | 动作 | 目的 |
|------|------|------|
| 1 | 等待 `http://localhost:9200` 可访问 | 确保 ES 已就绪 |
| 2 | `PUT _ilm/policy/app-logs-policy` | **ILM**：定义索引生命周期（热/温/删除等策略，具体以 `kafka-connect/ilm-policy.json` 为准） |
| 3 | `PUT _index_template/app-logs-template` | **索引模板**：新建 `app-logs-*` 时自动套用字段类型（`timestamp` 为 date、`type` 为 keyword 等） |
| 4 | 等待 Kibana 可用 | 避免后续 API 失败 |
| 5 | 尝试创建 Kibana 索引模式（可能因版本 API 差异失败，可改 UI 操作） | 让你在 Discover 里选 `app-logs-*` |
| 6 | 检查 `kafka-es-bridge` 容器是否在跑 | 确认 Kafka→ES 管道进程存在 |

### 步骤 3：验证 Kafka → bridge → ES（强烈推荐）

```bash
./verify-pipeline.sh
```

**作用**：用 **`docker exec -i`** 向 Kafka 写入一条 JSON（避免无 `-i` 导致 0 字节、误判 bridge 故障），等待刷盘后去 ES 检索。

成功时终端应提示 **链路 OK**，且 `docker logs kafka-es-bridge` 中可见类似 **`indexed N event(s) into Elasticsearch`**。

### 步骤 4：浏览器打开 Kibana

- 地址：`http://<服务器IP>:5601`（本机则 `http://127.0.0.1:5601`）
- **Stack Management → Data Views / Index Patterns**：创建 **`app-logs-*`**
- 时间字段选 **`timestamp`**（或与模板一致的 date 字段）
- **Discover** 中按 `session_id`、`type`、`message` 检索

### 步骤 5：业务侧配置 `log.json` 并启动业务

- **容器业务（同机且已加入 app-logs-net）**：`"brokers": ["kafka:29092"]`（推荐）
- **宿主机业务（同机）**：`"brokers": ["127.0.0.1:9092"]`
- **topic** 与 compose 中 `kafka-es-bridge` 的 **`KAFKA_TOPICS`** 一致（默认 `app-logs`）
- 若使用 **`topic_prefix`**：bridge 的 `KAFKA_TOPICS` 需列出所有 `{prefix}-{type}` topic（含 `websocket`，见 `elk/kafka-es-bridge/README.md`）

---

## 五、远程业务机连接本机 Kafka（另一台 Linux / 容器外）

默认 `docker-compose.yml` 中：

```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
```

**仅当客户端也使用 `localhost:9092` 连到 Kafka 宿主机时才正确**。若业务在 **另一台机器**，客户端会拿到 `localhost` 作为 broker 地址，**连回自己**，必然失败。

**改法（示例）**：把 `localhost` 换成 **Kafka 宿主机内网 IP**（如 `10.0.0.5`）：

```yaml
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://10.0.0.5:9092
```

然后：

```bash
docker compose up -d kafka --force-recreate
```

业务配置：

```json
"kafka": { "enabled": true, "brokers": ["10.0.0.5:9092"], "topic": "app-logs" }
```

**安全组/防火墙**：对业务网段开放 **9092**（仅 Kafka）；Kibana **5601**、ES **9200** 按需要限制来源 IP。

生产环境建议：TLS、SASL、ES 开启认证——需另行改 compose 与 SDK（当前仓库为开发向默认）。

---

## 六、常用运维命令

```bash
# 查看 bridge 是否写入 ES
docker logs -f kafka-es-bridge

# 查看 ES 索引
curl -s "http://127.0.0.1:9200/_cat/indices/app-logs-*?v"

# 停止整套环境
docker compose down

# 停止并删除 ES 数据（危险）
docker compose down -v
```

---

## 七、故障排查速查

| 现象 | 可能原因 | 处理 |
|------|----------|------|
| Kibana 无数据 | Topic 无消息 / bridge 未跑 / ES 不可达 | `verify-pipeline.sh`；`docker logs kafka-es-bridge` |
| 手工测 Kafka 无消息 | `docker exec` 未加 **`-i`** | 管道/ heredoc 必须用 `docker exec -i kafka ...` |
| 远程连不上 Kafka | `ADVERTISED_LISTENERS` 仍为 localhost | 改为服务器 IP 并重建 Kafka 容器 |
| ES OOM | 内存不足 | 调大机器内存或降低 `ES_JAVA_OPTS` |

---

## 八、文档与脚本索引

| 路径 | 说明 |
|------|------|
| `elk/docker-compose.yml` | 全部服务定义 |
| `elk/setup.sh` | ES ILM、索引模板、Kibana 初始化 |
| `elk/verify-pipeline.sh` | 端到端链路自检 |
| `elk/kafka-es-bridge/README.md` | bridge 环境变量与 topic_prefix |
| `docs/deployment-guide.md` | SDK、log.json、模式说明 |

---

## 九、部署流程小结（可复制 checklist）

1. Linux 安装 Docker + Compose，保证内存与磁盘。  
2. `cd elk && docker compose up -d`。  
3. `./setup.sh`。  
4. `./verify-pipeline.sh` 通过。  
5. Kibana 创建 `app-logs-*` 数据视图，Discover 验证。  
6. 业务 `log.json` 指向正确 `brokers`（同机 `127.0.0.1`，异机需改 Kafka advertised）。  
7. （可选）开放防火墙、上生产级安全与多副本 Kafka/ES。
