# Flink S3 实时 ETL

PyFlink 1.20 流式作业 — 持续监控 S3 目录，实时读取 JSON 文件，ETL 处理后多路输出：正常数据写入 staging，异常数据写入 error。

## 架构

```
                    ┌──────────────┐
                    │ 数据生成器    │  每分钟生成一个 JSON 文件
                    └──────┬───────┘
                           │
                           ▼
┌──────────────────────────────────────────────────┐
│  S3: pcd-ue1-01/flink-rt-source/YYYYMMDD-HH/    │  源数据（时间分区）
└──────────────────────┬───────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────┐
│  PyFlink 1.20 (EMR j-2K0V01M0F5UX2)             │
│                                                  │
│  FileSource (monitor_continuously, 10s)          │
│       │                                          │
│       ▼                                          │
│  ProcessFunction (Side Output 多路分流)           │
│       │                    │                     │
│   主流 (正常)          侧输出 (异常)              │
│       │                    │                     │
│       ▼                    ▼                     │
│  StagingSink          ErrorSink                  │
└───────┬────────────────────┬─────────────────────┘
        │                    │
        ▼                    ▼
┌────────────────────┐ ┌────────────────────┐
│ flink-rt-staging/  │ │ flink-rt-error/    │
│ yyyy-MM-dd--HH/   │ │ yyyy-MM-dd--HH/   │
│ (ETL 后正常数据)   │ │ (解析/校验失败)    │
└────────────────────┘ └────────────────────┘
```

## 文件结构

```
flink-s3/
├── src/
│   └── s3_streaming_etl.py      # PyFlink ETL 主程序 (多路输出: staging + error)
├── scripts/
│   ├── data_generator.py        # S3 测试数据生成器
│   └── submit_job.sh            # EMR 作业提交脚本 (支持 application/session 两种模式)
└── README.md
```

## 快速开始

### 1. 生成测试数据

```bash
# 回填过去 10 分钟的数据（快速测试）
python3 scripts/data_generator.py --backfill 10

# 持续运行 — 每分钟生成一个文件
python3 scripts/data_generator.py

# 仅生成一次
python3 scripts/data_generator.py --once
```

数据写入路径: `s3://pcd-ue1-01/flink-rt-source/YYYYMMDD-HH/events_YYYYMMDD_HHMMSS_<uuid>.json`

### 2. 提交 Flink 作业

支持两种部署模式。**推荐使用 yarn-application 模式**（资源隔离更好、无需持久 Session）。

#### 方式一: yarn-application 模式 (默认，推荐)

```bash
# 首次使用：在 EMR 上构建 venv.zip (约 5-10 分钟)
./scripts/submit_job.sh --setup-venv

# 提交作业
./scripts/submit_job.sh

# 查看状态
./scripts/submit_job.sh --status

# 停止作业
./scripts/submit_job.sh --stop
```

**手动在 EMR Master 上执行：**

```bash
# 0. 前置：构建 venv.zip (首次)
curl -sL https://raw.githubusercontent.com/apache/flink/release-1.20/flink-python/dev/setup-pyflink-virtual-env.sh | bash

# 1. 准备 shipfiles 目录
mkdir -p /home/hadoop/shipfiles
cp /home/hadoop/venv.zip /home/hadoop/shipfiles/
cp /home/hadoop/s3_streaming_etl.py /home/hadoop/shipfiles/

# 2. 提交作业
/usr/lib/flink/bin/flink run-application -t yarn-application \
    -Dyarn.application.name=pyflink-s3-etl \
    -Dyarn.ship-files=/home/hadoop/shipfiles \
    -Dpipeline.operator-chaining=false \
    -Dpython.requirements= \
    -pyarch shipfiles/venv.zip \
    -pyclientexec venv.zip/venv/bin/python3 \
    -pyexec venv.zip/venv/bin/python3 \
    -pyfs shipfiles \
    -pym s3_streaming_etl

# 3. 查看作业
flink list -t yarn-application -Dyarn.application.id=<APPLICATION_ID>

# 4. 停止作业
yarn application -kill <APPLICATION_ID>
```

> **关键参数说明:**
> - `-pym s3_streaming_etl` (不是 `-py`)：必须用模块模式，因为 `-py` 在 yarn-application 下有路径解析问题
> - `-pyfs shipfiles`：将 shipfiles 目录加入 PYTHONPATH，使 `-pym` 能找到模块
> - `-pyarch shipfiles/venv.zip`：分发虚拟环境到所有容器
> - `-Dpython.requirements=`：覆盖 EMR 默认的 pyreq.txt 配置（否则容器内会报文件不存在）

#### Checkpoint 恢复

当作业异常终止或手动停止后，可以从最近的 externalized checkpoint 恢复，避免重新读取历史数据：

```bash
# 使用提交脚本
./scripts/submit_job.sh --restore s3://pcd-ue1-01/flink-checkpoints/<job-id>/chk-N

# 手动在 EMR Master 上执行
# 1. 查看可用 checkpoint
aws s3 ls s3://pcd-ue1-01/flink-checkpoints/ --recursive | grep _metadata

# 2. 从指定 checkpoint 恢复
/usr/lib/flink/bin/flink run-application -t yarn-application \
    -Dyarn.application.name=pyflink-s3-etl-restored \
    -Dyarn.ship-files=/home/hadoop/shipfiles \
    -Dpipeline.operator-chaining=false \
    -Dpython.requirements= \
    -pyarch shipfiles/venv.zip \
    -pyclientexec venv.zip/venv/bin/python3 \
    -pyexec venv.zip/venv/bin/python3 \
    -pyfs shipfiles \
    -pym s3_streaming_etl \
    -s s3://pcd-ue1-01/flink-checkpoints/<job-id>/chk-N
```

> **注意**: `-s` 参数指定 checkpoint 目录路径（包含 `chk-N`，不包含 `_metadata`）。恢复后作业会从 checkpoint 记录的位置继续读取，不会重复处理已处理的文件。

#### 方式二: yarn-session 模式 (备用)

```bash
# 使用提交脚本
./scripts/submit_job.sh --session

# 或手动在 EMR Master 上执行
# 1. 启动 Flink YARN Session
/usr/lib/flink/bin/yarn-session.sh -d -nm FlinkSession -jm 1600m -tm 1728m -s 2

# 2. 提交作业
flink run -t yarn-session -d -p 2 -py /home/hadoop/s3_streaming_etl.py

# 3. 查看作业
flink list -t yarn-session -Dyarn.application.id=<APPLICATION_ID>

# 4. 停止 Session（同时停止所有作业）
yarn application -kill <APPLICATION_ID>
```

### 3. 监控作业

```bash
# 查看 YARN 应用
yarn application -list

# 查看 Flink 作业 (application 模式)
flink list -t yarn-application -Dyarn.application.id=<APP_ID>

# 查看 YARN 应用日志 (应用结束后)
yarn logs -applicationId <APP_ID>

# 使用提交脚本
./scripts/submit_job.sh --status
```

### 4. 验证输出

```bash
# 查看目标目录
aws s3 ls s3://pcd-ue1-01/flink-rt-target/ --recursive

# 查看某小时的数据
aws s3 ls s3://pcd-ue1-01/flink-rt-target/2026-02-25--11/

# 下载并查看
aws s3 cp s3://pcd-ue1-01/flink-rt-target/2026-02-25--11/events-xxx.json - | head -5
```

## 数据格式

### 源数据（每行一个 JSON）

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "purchase",
  "event_time": "2026-02-25T09:15:30.123Z",
  "user_id": "user_00042",
  "session_id": "a1b2c3d4",
  "page": "/checkout",
  "device": "mobile",
  "browser": "chrome",
  "country": "US",
  "duration_ms": 5200,
  "amount": 149.99,
  "currency": "USD"
}
```

### ETL 后输出（新增字段）

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "purchase",
  "event_time": "2026-02-25T09:15:30.123Z",
  "user_id": "user_00042",
  "session_id": "a1b2c3d4",
  "page": "/checkout",
  "device": "mobile",
  "browser": "chrome",
  "country": "US",
  "duration_ms": 5200,
  "amount": 149.99,
  "currency": "USD",
  "processed_at": "2026-02-25T09:16:01.234Z",
  "event_hour": "2026-02-25T09"
}
```

### ETL 处理逻辑

| 步骤 | 说明 |
|------|------|
| JSON 解析 | 解析每行 JSON，跳过格式错误行 |
| 必需字段校验 | 检查 event_id, event_type, event_time, user_id |
| event_type 标准化 | 转小写 + 去空格 |
| 处理时间 | 添加 `processed_at` UTC 时间戳 |
| 事件小时提取 | 从 event_time 提取 `event_hour` |
| duration_ms 修正 | 负值→0，超过3600000→3600000 |
| amount 精度 | 保留两位小数 |

## 配置参数

在 `src/s3_streaming_etl.py` 顶部修改:

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `BUCKET` | pcd-ue1-01 | S3 桶名 |
| `SOURCE_PATH` | s3://pcd-ue1-01/flink-rt-source | 监控目录 |
| `STAGING_PATH` | s3://pcd-ue1-01/flink-rt-staging | ETL 后正常数据输出目录 |
| `ERROR_PATH` | s3://pcd-ue1-01/flink-rt-error | 异常数据输出目录 |
| `MONITOR_INTERVAL_MS` | 10000 (10s) | S3 新文件扫描间隔 |
| `CHECKPOINT_INTERVAL_MS` | 60000 (1min) | Checkpoint 间隔 |
| `CHECKPOINT_DIR` | s3://pcd-ue1-01/flink-checkpoints | Externalized Checkpoint 存储目录 |
| `ROLLING_INTERVAL_MS` | 600000 (10min) | 输出文件滚动间隔 |
| `INACTIVITY_INTERVAL_MS` | 300000 (5min) | 无数据时文件滚动 |
| `MAX_PART_SIZE` | 128MB | 单个 part 文件最大大小 |

## 部署模式对比

| 特性 | yarn-application (推荐) | yarn-session |
|------|------------------------|--------------|
| 资源隔离 | ✅ 每个作业独立 | ❌ 共享 Session |
| 依赖管理 | venv.zip 打包分发 | 依赖 EMR 节点环境 |
| 部署复杂度 | 首次需构建 venv.zip | 简单 |
| 适用场景 | 生产环境 | 开发测试 |
| 作业提交 | `-pym` 模块模式 | `-py` 脚本模式 |

## 注意事项

1. **Checkpoint 必须开启** — FileSink 在 STREAMING 模式下依赖 checkpoint 将 part 文件从 in-progress 提交为 finished 状态
2. **文件可见性延迟** — 输出文件在 inactivity_interval (5min) + 下一次 checkpoint 后才变为可读状态
3. **S3 路径格式** — EMR 上使用 `s3://`（EMRFS），不要用 `s3a://`
4. **隐藏文件过滤** — FileSource 默认跳过 `.` 和 `_` 开头的文件
5. **并行度** — 建议根据数据量调整，默认 parallelism=2
6. **yarn-application 模式必须用 `-pym`** — 不要用 `-py`，因为 PythonDriver 会在 `python-archives/` 目录下解析路径导致 FileNotFoundException
7. **python.requirements 必须覆盖** — EMR 默认配置了 `/etc/flink/conf/pyreq.txt`，在 yarn-application 容器中不存在，需要用 `-Dpython.requirements=` 清空
8. **Operator Chaining 默认禁用** — 提交脚本中通过 `-Dpipeline.operator-chaining=false` 禁用，便于在 Flink Web UI 中观察每个算子的指标。如需启用以提升性能，移除该参数或改为 `true`

## EMR 集群信息

- **集群 ID**: j-2K0V01M0F5UX2
- **区域**: us-east-1
- **Flink 版本**: 1.20.0-amzn-6
- **Flink 安装路径**: /usr/lib/flink
- **Python**: 3.9

## FileSink 文件状态转换

FileSink 在 STREAMING 模式下写入 S3 时，文件会经历以下状态：

```
                   写入数据               滚动触发                Checkpoint 成功
  ┌──────────┐  ──────────>  ┌───────────────────┐  ──────────>  ┌──────────────────┐  ──────────>  ┌──────────┐
  │  (无文件) │              │   In-Progress      │              │   Pending         │              │ Finished │
  └──────────┘              │ _events-xxx.json   │              │ _events-xxx.json  │              │events-xxx│
                            │  _tmp_yyy          │              │                   │              │  .json   │
                            └───────────────────┘              └──────────────────┘              └──────────┘
```

### 状态说明

| 状态 | S3 文件名特征 | 说明 |
|------|-------------|------|
| **In-Progress** | `_` 前缀 + `_tmp_xxx` 后缀 | 正在写入，对下游不可见 |
| **Pending** | `_` 前缀，无 `_tmp` 后缀 | 等待 checkpoint 确认 |
| **Finished** | 无 `_` 前缀（正常文件名） | 已提交，下游可安全读取 |

### 什么时候文件从 In-Progress 转为 Finished？

文件 finalize 需要 **两步**，缺一不可：

1. **滚动触发** — 以下任一条件满足时，当前 part 文件关闭（In-Progress → Pending）：
   - 距上次写入超过 `INACTIVITY_INTERVAL_MS`（默认 5 分钟无新数据）
   - 文件打开时间超过 `ROLLING_INTERVAL_MS`（默认 10 分钟）
   - 文件大小超过 `MAX_PART_SIZE`（默认 128MB）

2. **Checkpoint 成功** — 下一次 checkpoint 完成后，Pending 文件正式提交（Pending → Finished）

### 端到端延迟估算

**最快情况**（持续有数据流入）：
```
文件写满 128MB 或到达 10min 滚动间隔
  → 等待下一次 checkpoint (最多 60s)
  → 文件 Finished
≈ 10min + 60s ≈ 11 分钟
```

**数据停止后**（最常见场景）：
```
最后一条数据写入
  → 等待 inactivity_interval (5min)
  → 文件滚动 (In-Progress → Pending)
  → 等待下一次 checkpoint (最多 60s)
  → 文件 Finished
≈ 5min + 60s ≈ 6 分钟
```

> **注意**: 如果作业被 `yarn application -kill` 强制终止，In-Progress 文件不会被 finalize。
> 需要等作业正常 cancel（`flink cancel`）或依赖 checkpoint 恢复。

## 踩坑记录与解决方案

在 EMR 6.x + Flink 1.20 上部署 PyFlink yarn-application 模式的过程中，遇到了多个问题。记录如下供参考。

### 问题 1: `-py` 路径在 yarn-application 模式下找不到文件

**现象**：
```
NoSuchFileException: /mnt/tmp/pyflink/.../python-archives/shipfiles/s3_streaming_etl.py
```

**原因**：
Flink 的 `PythonDriver` 在使用 `-pyarch` 时，会将 `python-archives/` 目录设为 Python 进程的工作目录 (CWD)。
`-py shipfiles/s3_streaming_etl.py` 会被解析为 `python-archives/shipfiles/s3_streaming_etl.py`，而文件实际在 `shipfiles/s3_streaming_etl.py`（容器工作目录下）。

这是 Flink 官方已知的行为，[官方文档明确建议](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/cli/)：
> It's suggested to use `-pym` to specify the program entrypoint instead of `-py`

**解决**：用 `-pym`（模块模式）替代 `-py`（脚本模式）：
```bash
# ❌ 错误
-py shipfiles/s3_streaming_etl.py

# ✅ 正确
-pyfs shipfiles -pym s3_streaming_etl
```
`-pym` 使用 `python -m module_name`，通过 PYTHONPATH 查找模块，不受 CWD 影响。`-pyfs shipfiles` 将 shipfiles 目录加入 PYTHONPATH。

### 问题 2: YARN 容器内找不到 pyflink 模块

**现象**：
```
ModuleNotFoundError: No module named 'pyflink'
```

**原因**：yarn-application 模式下，作业在 YARN 容器中运行，容器内没有 EMR Master 上的 Python 环境。

**解决**：使用 Flink 官方的 `setup-pyflink-virtual-env.sh` 脚本构建 `venv.zip`，通过 `-pyarch` 分发到所有容器：
```bash
# 在 EMR Master 上构建
curl -sL https://raw.githubusercontent.com/apache/flink/release-1.20/flink-python/dev/setup-pyflink-virtual-env.sh | bash

# 提交时指定
-pyarch shipfiles/venv.zip \
-pyexec venv.zip/venv/bin/python3 \
-pyclientexec venv.zip/venv/bin/python3
```

### 问题 3: python.requirements 文件在容器内不存在

**现象**：
```
FileNotFoundException: /etc/flink/conf/pyreq.txt (No such file or directory)
```

**原因**：EMR 的 `flink-conf.yaml` 默认配置了 `python.requirements: /etc/flink/conf/pyreq.txt`。
这个文件只在 EMR Master 上存在，YARN 容器内没有这个路径。

**解决**：提交时覆盖为空值：
```bash
-Dpython.requirements=
```

### 问题 4: pyflink-udf-runner.sh 权限不足

**现象**：
```
Permission denied: pyflink/bin/pyflink-udf-runner.sh
```

**原因**：将 pyflink 以 zip 文件分发到容器后，可执行权限丢失。

**解决**：不要手动打包 pyflink。使用官方 `setup-pyflink-virtual-env.sh` 构建的 venv.zip，其内部权限设置正确。

### 问题 5: EMR Step 无法使用 S3 路径作为 `-py` 参数

**现象**：通过 EMR Step 提交时，`flink run -py s3://bucket/script.py` 不工作。

**原因**：`flink run` 的 `-py` 参数需要本地文件路径，不支持直接读取 S3。

**解决**：先用 `aws s3 cp` 下载脚本到本地，再提交：
```bash
aws s3 cp s3://bucket/script.py /home/hadoop/script.py
flink run -py /home/hadoop/script.py
```

### 问题总结

| # | 问题 | 根因 | 解决方案 |
|---|------|------|----------|
| 1 | `-py` FileNotFoundException | PythonDriver CWD 是 `python-archives/` | 用 `-pym` + `-pyfs` |
| 2 | No module 'pyflink' | 容器无 Python 环境 | 构建 venv.zip + `-pyarch` |
| 3 | pyreq.txt 不存在 | EMR 默认配置在容器内无效 | `-Dpython.requirements=` |
| 4 | 权限不足 | zip 分发丢失执行权限 | 用官方脚本构建 venv.zip |
| 5 | S3 路径不支持 | `-py` 只接受本地路径 | 先下载再提交 |
| 6 | ExternalizedCheckpointRetention JVM 找不到 | PyFlink 1.20 API 不一致 | 用 `ExternalizedCheckpointCleanup` |

### 问题 6: ExternalizedCheckpointRetention 在 JVM 中不存在

**现象**：
```
py4j.protocol.Py4JError: org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointRetention does not exist in the JVM
```

**原因**：
PyFlink 1.20 的 Python API 中同时存在 `ExternalizedCheckpointRetention` 和 `ExternalizedCheckpointCleanup` 两个枚举，
但 `set_externalized_checkpoint_retention` + `ExternalizedCheckpointRetention` 在通过 Py4J 调用 JVM 时找不到对应的 Java 类。
这是因为 Flink Java 端的 API 更名与 Python 包装不一致。

**解决**：使用旧版 API（功能等价，实际可工作）：
```python
# ✗ 不工作
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointRetention
chk_config.set_externalized_checkpoint_retention(
    ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION
)

# ✓ 可工作
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
chk_config.set_externalized_checkpoint_cleanup(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
)
```

## Externalized Checkpoint

### 什么是 Externalized Checkpoint？

默认情况下，Flink 的 checkpoint 只存在于作业运行期间，作业 cancel/kill 后 checkpoint 会被自动清理。
**Externalized Checkpoint** 将 checkpoint 持久化到外部存储（本项目中是 S3），使得：

1. **作业恢复**: cancel/kill 后可以从 checkpoint 恢复，不需要重新读取历史数据
2. **作业升级**: 更新代码后可以从上次 checkpoint 继续，实现零数据丢失升级
3. **Exactly-Once 语义**: 配合 FileSink 的 checkpoint 提交机制，保证每条数据恋好一次写入目标

### Checkpoint 保留策略

| 策略 | 行为 | 适用场景 |
|------|------|----------|
| `RETAIN_ON_CANCELLATION` | 作业 cancel/kill 后保留 checkpoint | 生产环境（推荐） |
| `DELETE_ON_CANCELLATION` | 作业 cancel 后删除，失败时保留 | 开发测试 |

### 本项目配置

```python
# s3_streaming_etl.py 中的 checkpoint 配置
CHECKPOINT_DIR = "s3://pcd-ue1-01/flink-checkpoints"
CHECKPOINT_INTERVAL_MS = 60 * 1000  # 每 60 秒做一次 checkpoint

env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
chk_config = env.get_checkpoint_config()
chk_config.set_externalized_checkpoint_cleanup(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
)
chk_config.set_checkpoint_storage_dir(CHECKPOINT_DIR)
```

### Checkpoint S3 目录结构

```
s3://pcd-ue1-01/flink-checkpoints/
└── <job-id>/
    ├── chk-1/           # 第 1 次 checkpoint (旧的会被自动清理)
    │   └── _metadata    # checkpoint 元数据
    ├── chk-2/           # 第 2 次 checkpoint (保留最新的)
    │   └── _metadata
    ├── shared/          # 共享状态文件
    └── taskowned/       # 任务私有状态文件
```

> **注意**: Flink 默认只保留最新的 1 个 checkpoint（可通过 `state.checkpoints.num-retained` 配置）。
> 作业被 kill 时会先做最后一次 checkpoint 再终止，确保最新状态被保存。

## Parquet 文件的偏移量追踪

如果源数据是 Parquet 格式（而非本项目使用的 JSON Lines），Flink FileSource 的偏移量追踪机制如下：

### 追踪粒度

Flink 对文件的追踪是 **文件级别** + **Split 级别**，而不是行级别：

```
FileSource 偏移量模型:

1. 文件枚举器 (SplitEnumerator)
   ├─ 已发现文件列表 (已分配/未分配)
   └─ 每个文件的 Split: {path, offset, length}

2. 文件读取器 (SourceReader)
   └─ 当前 Split 的读取位置: {currentSplitId, recordsAfterOffset}
```

### Parquet 特殊性

- Parquet 文件是 **列式存储**，读取单位是 **Row Group**（而非单行）
- 一个 Parquet 文件通常对应一个 Split（除非文件超过 `source.file.block.size`）
- Split 内的恢复粒度是 **Row Group** 级别

### Checkpoint 恢复时的行为

| 场景 | 行为 |
|------|------|
| 未读取的文件 | 从头开始读 |
| 已完全读取的文件 | 跳过，不重复处理 |
| 部分读取的 Parquet 文件 | 从最近完成的 Row Group 后继续 |
| 源端重复读取 + Sink checkpoint | Exactly-Once：Sink 侧的 checkpoint 保证不会重复写入 |

> **关键结论**: 即使源端重复读取了部分数据，FileSink 的 checkpoint 机制保证了 exactly-once 语义。
> 因为 Sink 的 pending 文件只有在 checkpoint 成功后才会 commit 为 finished，
> 所以恢复时会回滚到上次 checkpoint 的状态，未 commit 的数据会被丢弃并重新写入。
