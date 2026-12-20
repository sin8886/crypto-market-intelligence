# Crypto Market Intelligence

一个面向 Binance Spot 行情的本地市场数据平台示例。项目从公开行情流采集原始数据，使用 Kafka 传递事件，运行 Flink 校验与事件时间聚合，将明细和分析结果写入 ClickHouse，并通过 FastAPI、WebSocket 与 React 仪表盘提供查询和展示。

> 项目定位：本地开发、演示用的数据工程项目。当前不提供交易下单功能，也不是高可用生产集群。

## 功能概览

- **实时采集**：订阅 BTCUSDT、ETHUSDT 的 depth、trade、bookTicker 和 1 分钟 Kline 公共流。
- **Kafka RAW**：按事件类型写入 Kafka topic；保存原始 JSON 和 Kafka partition/offset。
- **流式校验**：Flink 校验行情事件，将可用事件、隔离事件和交易窗口指标写入不同 topic。
- **订单簿**：通过 Binance REST snapshot 与 depth WebSocket 初始化本地订单簿，发布带版本号的可信快照及盘口指标。
- **分层存储**：压缩 JSONL RAW 归档、Parquet DWD，以及 ClickHouse DWD/DWS/ADS 和质量审计表。
- **读取与回放**：HTTP API 查询概览、盘口、交易窗口和数据质量；RAW 回放支持时间区间、分页和 Kafka offset 缺口标注。
- **实时界面**：React 仪表盘展示行情概览、盘口、交易窗口、Kline 历史和服务健康状态。
- **验证工具**：包括测试、跨层对账、存储采样和 ClickHouse 查询基准。

## 架构

```mermaid
flowchart LR
  Binance[Binance Spot REST / WebSocket] --> Collector[行情采集器]
  Collector --> Kafka[(Kafka RAW topics)]
  Kafka --> Flink[Flink 校验与事件时间窗口]
  Kafka --> Archive[压缩 JSONL RAW / Parquet DWD]
  Kafka --> DWD[ClickHouse DWD 消费者]
  Binance --> Book[订单簿快照同步器]
  Book --> Kafka
  Flink --> Kafka
  Kafka --> Analytics[ClickHouse 分析消费者]
  DWD --> CH[(ClickHouse)]
  Analytics --> CH
  CH --> API[FastAPI]
  Archive --> API
  API --> UI[React 仪表盘]
```

### 数据流

1. `market-collector` 采集 Binance 公共流并写入 `market.depth.raw`、`market.trade.raw`、`market.bookticker.raw`、`market.kline.raw`。
2. Flink 作业消费 depth/trade，输出 `market.events.valid`、`market.quarantine.raw`、`market.trade.aggregate` 等结果。
3. 归档消费者保存带校验和的压缩 JSONL segment，并生成 Parquet DWD 文件；另外的消费者把明细、聚合指标和质量审计写入 ClickHouse。
4. FastAPI 从 ClickHouse 和 RAW 归档提供只读接口，仪表盘从 API 获取历史数据，并用 WebSocket 收实时事件。

## 技术栈

| 层       | 技术                                          |
| -------- | --------------------------------------------- |
| 行情源   | Binance Spot 公共 REST / WebSocket            |
| 消息     | Apache Kafka 3.9，KRaft 单节点本地模式        |
| 流处理   | Apache Flink 1.20.1、Java 17、Kafka connector |
| 存储     | JSONL.GZ、Parquet、ClickHouse                 |
| API      | Python 3.12、FastAPI、aiokafka                |
| 前端     | React、TypeScript、Vite                       |
| 本地运行 | Docker Compose、WSL Ubuntu                    |

## 环境要求

- Windows + WSL2 Ubuntu（推荐）或 Linux。
- Docker Desktop，启用 WSL integration，并能运行 Docker Compose。
- Java 17、Maven（用于构建 Flink job）。
- Node.js 22.12 或更新版本（用于开发仪表盘）。
- Python 3.12（仅在宿主机运行测试/API/脚本时需要；完整 Compose 服务使用镜像）。

以下命令均在 **WSL Ubuntu 终端**、项目根目录执行。PowerShell 命令不能直接粘贴到 Bash。项目路径示例：`/mnt/d/桌面/Crypto-Market-Intelligence`。

## 快速启动

### 1. 启动 Kafka、ClickHouse 和平台服务

```bash
cd /mnt/d/桌面/Crypto-Market-Intelligence
docker compose up -d kafka clickhouse
docker compose run --rm kafka-topics
docker compose --profile pipeline --profile flink up -d --build
docker compose ps
```

### 2. 构建并提交 Flink 作业

在同一个 WSL 项目根目录运行：

```bash
mvn -f flink-job/pom.xml -DskipTests clean package
docker cp flink-job/target/market-validation-job-1.0.0.jar \
  "$(docker compose ps -q flink-jobmanager):/tmp/market-validation-job.jar"
docker compose exec flink-jobmanager \
  /opt/flink/bin/flink run -d -m flink-jobmanager:8081 \
  /tmp/market-validation-job.jar --brokers kafka:29092
docker compose exec flink-jobmanager \
  /opt/flink/bin/flink list -m localhost:8081
```

### 3. 启动前端开发服务器

在**另一个 WSL 终端**执行：

```bash
cd /mnt/d/桌面/Crypto-Market-Intelligence/frontend
npm install
npm run dev
```

打开以下页面：

- 仪表盘：<http://localhost:5173>
- API 文档：<http://localhost:8000/docs>
- Flink Dashboard：<http://localhost:8081>

第一次启动后等一会儿，让 RAW 归档、Flink 和 ClickHouse 消费者写入数据。页面暂时显示无历史 Kline 或空数据时，先检查 Kafka topic、Flink 作业和消费者 lag。

## 常用检查

```bash
# 查看容器与健康状态
docker compose --profile pipeline --profile flink ps

# 查看 Flink 作业
docker compose exec flink-jobmanager \
  /opt/flink/bin/flink list -m localhost:8081

# API liveness 与概览
curl -fsS http://localhost:8000/healthz
curl -fsS http://localhost:8000/api/v1/overview

# 查看全部 Kafka 消费组 lag
docker compose exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --all-groups --describe

# 跨层对账（在 market-api 容器运行，可读共享归档卷）
docker compose exec market-api \
  python scripts/validation/pipeline_reconciliation.py
```

## API 与实时消息

主要 HTTP 接口：

| 路径                                    | 用途                                       |
| --------------------------------------- | ------------------------------------------ |
| `GET /healthz`                          | API 进程健康检查                           |
| `GET /api/v1/overview`                  | ClickHouse、数据新鲜度和质量概览           |
| `GET /api/v1/orderbook/{symbol}/latest` | 查询最新可信盘口指标                       |
| `GET /api/v1/metrics/trades`            | 查询历史交易窗口指标                       |
| `GET /api/v1/quality`                   | 查询质量审计汇总                           |
| `GET /api/v1/replay/raw`                | 分页读取时间区间内的 RAW 归档和 offset gap |

API 文档列出完整参数和响应结构：<http://localhost:8000/docs>。实时通道地址是 `ws://localhost:8000/ws/market`，支持 `trades` 和 `book` 订阅；RAW 回放 WebSocket 地址是 `ws://localhost:8000/ws/replay`。

## 数据分层

- **RAW**：保留来源 payload、接收时间和 Kafka 坐标；压缩 JSONL segment 通过 manifest 记录文件数、记录数和 SHA-256。
- **DWD**：将交易、depth 更新和订单簿快照转换为有类型的明细事实，保留来源 topic/partition/offset。
- **DWS**：按 event-time 或 processing-time 形成可复用的交易窗口及盘口分析指标。
- **ADS**：为 API 和仪表盘提供面向查询的聚合投影。
- **OPS / Quality**：存放审计和 backfill 运行记录，便于追踪异常来源。

更多 schema 和指标含义见 [`docs/clickhouse-data-model.md`](docs/clickhouse-data-model.md) 与 [`docs/metric-definitions.md`](docs/metric-definitions.md)。

## 测试与质量检查

在 WSL 项目根目录、已安装项目依赖的虚拟环境中执行：

```bash
source .venv/bin/activate
PYTHONPATH=src pytest
ruff check src tests scripts
docker compose config -q
```

针对单项功能的测试和真实服务验证见 [`docs/operations-runbook.md`](docs/operations-runbook.md)。ClickHouse 基准命令为：

```bash
docker compose exec market-api \
  python scripts/validation/clickhouse_analytics_benchmark.py
```

## 当前验收说明

项目主体链路、API、仪表盘、RAW/DWD/DWS/ADS 和本地运维已实现。Day 46 的“在线订单簿与归档回放精确一致性”验证暂缓：在线订单簿发布器与 RAW 采集器各自连接 Binance WebSocket，二者收到的 depth 更新序列不同。这个验收工具缺口不阻止现有采集、盘口服务、API 或仪表盘使用；不要据此宣称两条独立流已经完成精确 update-ID parity。

## 目录结构

```text
src/crypto_platform/       Python API、Kafka 客户端、订单簿、存储和处理逻辑
scripts/ingest/            采集、归档和 ClickHouse 消费脚本
scripts/validation/        对账、性能和存储验证脚本
flink-job/                 Flink Java 作业与 Dockerfile
clickhouse/init/           ClickHouse RAW/DWD/DWS/ADS/OPS DDL
frontend/                  React + TypeScript 仪表盘
tests/                     Python 单元与集成测试
docs/                      数据合同、API、运维及项目说明
```

## 停止服务

```bash
# 停止 Compose 服务，保留命名卷中的本地 Kafka、ClickHouse 和归档数据
docker compose --profile pipeline --profile flink down

# 仅停止应用服务，保留 Kafka / ClickHouse
docker compose --profile pipeline stop
```

不要使用 `docker compose down -v`，除非确实准备删除本地持久化数据。

## 文档导航

- [运维操作手册](docs/operations-runbook.md)
- [项目演讲与 Day 50 录制脚本](docs/day50-project-presentation-guide.md)
- [Market API 指南](docs/market-api.md)
- [ClickHouse 数据模型](docs/clickhouse-data-model.md)
- [Kafka 本地部署](docs/kafka-local.md)
- [Flink 本地部署](docs/flink-local.md)
- [指标定义](docs/metric-definitions.md)
- [前端仪表盘说明](docs/frontend-dashboard.md)
