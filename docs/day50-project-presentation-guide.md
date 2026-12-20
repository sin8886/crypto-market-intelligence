# 项目演讲与 Day 50 录制操作手册

适用于项目答辩、课程汇报或录制演示视频。建议视频时长 6–8 分钟。所有命令都在 **WSL Ubuntu 终端**执行；浏览器只打开界面和 API 文档，不在浏览器地址栏输入 shell 命令。

## 一、录制前准备

### 设备与窗口

1. Windows 桌面打开屏幕录制软件，选择录制整个屏幕或浏览器与终端所在区域，确认麦克风正常。
2. 打开 VS Code 或 Windows Terminal，进入 WSL Ubuntu。
3. 浏览器预先准备三个标签页：
   - `http://localhost:5173`：项目仪表盘。
   - `http://localhost:8000/docs`：FastAPI 文档。
   - `http://localhost:8081`：Flink Dashboard。
4. 关闭无关窗口和通知；终端字体调大，浏览器缩放调到适合录制的大小。
5. 确保录制画面不包含 SSH passphrase、密码、`.env` 文件内容或个人凭据。

### 终端安排

- **终端 A：项目与 Docker Compose**，用于启动、状态检查、Kafka lag 和停止服务。
- **终端 B：前端开发服务器**，保持 `npm run dev` 运行。
- Flink 构建和提交命令可在终端 A 运行。API 已由 Compose 的 `market-api` 服务启动，无须另开 Uvicorn。

### 启动服务

在终端 A：

```bash
cd /mnt/d/桌面/Crypto-Market-Intelligence
docker compose up -d kafka clickhouse
docker compose run --rm kafka-topics
docker compose --profile pipeline --profile flink up -d --build
docker compose ps
```

等 Kafka、ClickHouse、Flink JobManager 和 API 显示 healthy；其他消费者显示 Up。构建并提交 Flink 作业：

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

在终端 B：

```bash
cd /mnt/d/桌面/Crypto-Market-Intelligence/frontend
npm install
npm run dev
```

首次启动需要等数据写入。确认 Kafka / RAW 归档已有行情后再录页面，避免仪表盘空白。

## 二、逐段讲解与画面安排

### 0:00–0:30｜开场

**画面**：仪表盘 Overview 页面。

**讲稿**：

> 大家好，我今天介绍的是 Crypto Market Intelligence，一个面向 Binance Spot 公共行情的本地实时数据平台。它把实时采集、Kafka 消息、Flink 流处理、分层存储、只读 API 和可视化仪表盘连成一条完整的数据链路。项目用于行情分析和数据工程演示，不包含交易下单。

### 0:30–1:30｜先看最终效果

**画面**：在仪表盘从 Overview 切换 Order book、History；指出 freshness、盘口和交易窗口。说明空数据或 stale 状态代表实际数据新鲜度，不是预置样例。

**讲稿**：

> 这里是最终用户界面。顶部展示中间价、价差、成交量和 CVD。下面可以看到 Kline 历史、数据健康、盘口和交易窗口。前端不自行生成行情：历史数据来自 ClickHouse 和 RAW 归档，实时信息通过后端 WebSocket 获取。数据暂时缺失时，界面会明确显示 unavailable 或 stale。

### 1:30–2:30｜解释架构和数据流

**画面**：打开 README 的 Mermaid 架构图，或在终端展示仓库结构：

```bash
cd /mnt/d/桌面/Crypto-Market-Intelligence
find src/crypto_platform scripts/ingest flink-job clickhouse/init frontend -maxdepth 2 -type f | head -60
```

**讲稿**：

> 行情采集器订阅 Binance 的 depth、trade、bookTicker 和 Kline，保留到 Kafka RAW topic。Flink 读取交易和盘口事件，做 schema 校验、异常隔离和事件时间窗口聚合。归档消费者把原始事件保存为带 manifest 和校验和的压缩 JSONL，并生成 Parquet DWD；ClickHouse 消费者继续写入 DWD、DWS、ADS 和质量审计。FastAPI 对外提供只读查询，React 页面负责展示。

### 2:30–3:30｜展示实时 API 和流任务

**画面**：先切换到 `http://localhost:8000/docs`，展开 `/api/v1/overview` 或 `/api/v1/metrics/trades`；再切换到 Flink Dashboard 的 Running Jobs。

**讲稿**：

> API 文档列出了健康、概览、订单簿、历史交易指标和质量审计接口。时间参数要求带时区，价格数量通过十进制字符串保留精度。Flink Dashboard 显示市场校验作业正在运行。我们也可以在终端用命令确认：

在终端 A 输入：

```bash
curl -fsS http://localhost:8000/healthz
docker compose exec flink-jobmanager \
  /opt/flink/bin/flink list -m localhost:8081
```

### 3:30–4:30｜展示 Kafka 与存储

**画面**：终端 A 检查 topic 和消费者 lag；再切换回仪表盘的数据健康卡片。

```bash
docker compose exec kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

docker compose exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --all-groups --describe
```

**讲稿**：

> Kafka topic 是服务之间的边界，消费者组 lag 可以帮助判断下游是否追上。RAW 保留来源和 offset；DWD 是有类型的明细；DWS 是可复用的窗口指标；ADS 面向页面查询；OPS 保存质量与回填运行记录。这样出现差异时可以从指标追溯到 Kafka 来源坐标和原始记录。

### 4:30–5:30｜展示对账和可复现验证

**画面**：在终端运行对账脚本。命令结束后展示输出中的 `passed` 和各层计数：

```bash
docker compose exec market-api \
  python scripts/validation/pipeline_reconciliation.py
```

如果演示环境没有足够数据或脚本报告 coverage 尚未就绪，不要剪辑成成功；可以改为展示测试命令：

```bash
source .venv/bin/activate
PYTHONPATH=src pytest tests/test_market_api.py tests/test_orderbook_replay.py
```

**讲稿**：

> 这个对账脚本检查归档 manifest 和 checksum，并对比 RAW、DWD 和分析层中的记录。测试覆盖 API、回放和核心逻辑。性能数字必须结合机器、数据量和运行时间来解释，不能当成所有环境都能达到的承诺。

### 5:30–6:15｜说明边界和 Day 46

**画面**：回到 README 的“当前验收说明”，或保持终端展示项目文档。

**讲稿**：

> 当前有一个可选的精确 parity 验收没有完成：在线订单簿发布器与 RAW 采集器分别建立 Binance WebSocket 连接，因此两边收到的 depth update ID 序列不完全相同。它不影响现有行情采集、订单簿发布、API 查询、归档或仪表盘功能，但我们不会声称已经验证了两条独立流的精确回放一致性。若后续要求这个验收，需要让在线快照和离线回放基于同一条有缓冲同步机制的事件流。

### 6:15–6:40｜结束

**画面**：回到仪表盘 Overview。

**讲稿**：

> 总结一下，这个项目打通了从公共行情采集、流式处理和分层存储，到只读 API 与仪表盘的完整本地链路，并提供了可复现的对账和性能验证工具。谢谢大家。

## 三、录制检查清单

- [ ] 仪表盘能打开，数据卡片状态与后端实际状态一致。
- [ ] API healthz 返回成功，Swagger 页面能加载。
- [ ] Flink job 状态与讲稿描述一致。
- [ ] Kafka topic 与 lag 输出在录制时刷新过。
- [ ] 对账结果没有被剪成错误的成功结论。
- [ ] 不展示 token、密码、SSH passphrase、个人目录外敏感文件。
- [ ] 视频结尾说明当前限制，不暗示 Day 46 parity 已通过。

## 四、结束后停止服务

视频录完后在终端 A：

```bash
docker compose --profile pipeline --profile flink down
```

此命令保留 Docker 命名卷中的 Kafka、ClickHouse、RAW 归档和 Flink checkpoint 数据。不要用 `docker compose down -v`，除非准备删除本地数据。
