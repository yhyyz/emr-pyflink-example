#!/usr/bin/env python3
"""
PyFlink 实时 S3 ETL 作业 (多路输出)
================================
- Flink 1.20 on EMR (j-2K0V01M0F5UX2)
- 持续监控 s3://pcd-ue1-01/flink-rt-source/ 下的所有子目录
- 读取 JSON Lines 格式文件
- ETL: 解析JSON、过滤无效记录、字段清洗/富化
- 多路输出:
    - staging: s3://pcd-ue1-01/flink-rt-staging/{yyyy-MM-dd--HH}/  (ETL 后正常数据)
    - error:   s3://pcd-ue1-01/flink-rt-error/{yyyy-MM-dd--HH}/   (解析失败/校验失败/异常数据)

用法 (EMR 上):
    flink run -py s3_streaming_etl.py

本地测试:
    python3 s3_streaming_etl.py --local
"""

import json
import logging
import sys
import argparse
import traceback
from datetime import datetime

from pyflink.common import WatermarkStrategy, Duration, Types, Encoder
from pyflink.datastream import (
    StreamExecutionEnvironment,
    RuntimeExecutionMode,
    OutputTag,
    ProcessFunction,
)
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
from pyflink.datastream.connectors.file_system import (
    FileSource,
    StreamFormat,
    FileSink,
    BucketAssigner,
    RollingPolicy,
    OutputFileConfig,
)

# ---------- 配置 ----------
BUCKET = "pcd-ue1-01"
SOURCE_PATH = f"s3://{BUCKET}/flink-rt-source"
STAGING_PATH = f"s3://{BUCKET}/flink-rt-staging"
ERROR_PATH = f"s3://{BUCKET}/flink-rt-error"
CHECKPOINT_DIR = f"s3://{BUCKET}/flink-checkpoints"

# 文件监控间隔 (毫秒) - 每10秒扫描一次新文件
MONITOR_INTERVAL_MS = 10 * 1000

# Sink 滚动策略
ROLLING_INTERVAL_MS = 10 * 60 * 1000  # 10分钟滚动一次
INACTIVITY_INTERVAL_MS = 5 * 60 * 1000  # 5分钟无数据滚动
MAX_PART_SIZE = 128 * 1024 * 1024  # 128MB

# Checkpoint 配置
CHECKPOINT_INTERVAL_MS = 60 * 1000  # 每分钟 checkpoint

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("S3StreamingETL")


# ======================================================================
# Side Output Tag
# ======================================================================

# error 侧输出标签 — 解析失败、校验失败、异常数据都走这里
ERROR_TAG = OutputTag("error", Types.STRING())


# ======================================================================
# ETL 逻辑
# ======================================================================


def parse_and_validate(line: str):
    """
    解析 JSON 行，返回 (record, error_reason) 元组。
    成功: (dict, None)
    失败: (None, "错误原因")
    """
    if not line or not line.strip():
        return None, "empty_line"
    try:
        record = json.loads(line.strip())
    except json.JSONDecodeError as e:
        return None, f"json_parse_error: {e}"

    # 必需字段检查
    required_fields = ["event_id", "event_type", "event_time", "user_id"]
    missing = [f for f in required_fields if f not in record or not record[f]]
    if missing:
        return None, f"missing_fields: {','.join(missing)}"

    return record, None


def enrich_record(record: dict) -> dict:
    """
    数据富化/清洗:
    1. 标准化 event_type 为小写
    2. 添加处理时间戳
    3. 添加 event_hour 字段 (用于下游分析)
    4. duration_ms 异常值修正 (负值或超大值)
    5. amount 字段保留两位小数
    """
    # 标准化
    record["event_type"] = record.get("event_type", "").lower().strip()

    # 处理时间
    record["processed_at"] = (
        datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    )

    # 提取事件小时
    event_time = record.get("event_time", "")
    if len(event_time) >= 13:
        record["event_hour"] = event_time[:13]  # "2026-02-25T09"
    else:
        record["event_hour"] = "unknown"

    # duration_ms 异常值修正
    duration = record.get("duration_ms")
    if duration is not None:
        if duration < 0:
            record["duration_ms"] = 0
        elif duration > 3600000:  # 超过1小时视为异常
            record["duration_ms"] = 3600000

    # amount 保留两位小数
    if "amount" in record and record["amount"] is not None:
        try:
            record["amount"] = round(float(record["amount"]), 2)
        except (ValueError, TypeError):
            record["amount"] = 0.0

    return record


def build_error_record(raw_line: str, reason: str) -> str:
    """
    构建 error 记录，包含原始数据和错误原因。
    输出为 JSON 字符串。
    """
    error_record = {
        "error_reason": reason,
        "error_time": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "raw_data": raw_line[:2000] if raw_line else "",  # 截断防止超大
    }
    return json.dumps(error_record, ensure_ascii=False)


# ======================================================================
# ProcessFunction — 多路输出核心
# ======================================================================


class ETLProcessFunction(ProcessFunction):
    """
    多路输出 ETL:
    - 主流 (yield value): ETL 成功的正常数据 → staging
    - 侧输出 (yield ERROR_TAG, value): 异常数据 → error

    异常数据包括:
    1. JSON 解析失败
    2. 必需字段缺失
    3. ETL 处理过程中的未预期异常
    """

    def process_element(self, line: str, ctx: ProcessFunction.Context):
        # 空行直接跳过，不进 error
        if not line or not line.strip():
            return

        # 解析 + 校验
        record, error_reason = parse_and_validate(line)
        if record is None:
            yield ERROR_TAG, build_error_record(line, error_reason)
            return

        # ETL 富化
        try:
            record = enrich_record(record)
            result = json.dumps(record, ensure_ascii=False)
        except Exception as e:
            yield ERROR_TAG, build_error_record(
                line, f"enrich_error: {type(e).__name__}: {e}"
            )
            return

        # 正常数据 → 主流 (staging)
        yield result


# ======================================================================
# Sink 构建工具
# ======================================================================


def build_file_sink(path: str, prefix: str) -> FileSink:
    """构建 FileSink，小时分区 + 滚动策略"""
    return (
        FileSink.for_row_format(path, Encoder.simple_string_encoder("UTF-8"))
        .with_bucket_assigner(
            BucketAssigner.date_time_bucket_assigner(
                format_str="yyyy-MM-dd--HH"
            )
        )
        .with_rolling_policy(
            RollingPolicy.default_rolling_policy(
                part_size=MAX_PART_SIZE,
                rollover_interval=ROLLING_INTERVAL_MS,
                inactivity_interval=INACTIVITY_INTERVAL_MS,
            )
        )
        .with_output_file_config(
            OutputFileConfig.builder()
            .with_part_prefix(prefix)
            .with_part_suffix(".json")
            .build()
        )
        .build()
    )


# ======================================================================
# Flink 作业定义
# ======================================================================


def build_and_run(local_mode: bool = False):
    """构建并运行 Flink 流处理作业（多路输出）"""

    # ---------- 执行环境 ----------
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)

    # Checkpoint 配置 — S3 FileSink 依赖 checkpoint 提交文件
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)

    # Externalized Checkpoint — 保留到 S3，作业 cancel/kill 后仍可恢复
    chk_config = env.get_checkpoint_config()
    chk_config.set_externalized_checkpoint_cleanup(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )
    chk_config.set_checkpoint_storage_dir(CHECKPOINT_DIR)
    logger.info("Checkpoint 存储: %s", CHECKPOINT_DIR)

    if local_mode:
        env.set_parallelism(1)
        logger.info("本地模式运行，并行度=1")
    else:
        logger.info("集群模式运行")

    # ---------- Source: 持续监控 S3 ----------
    logger.info("Source 路径: %s", SOURCE_PATH)
    logger.info("监控间隔: %d ms", MONITOR_INTERVAL_MS)

    file_source = (
        FileSource.for_record_stream_format(
            StreamFormat.text_line_format(), SOURCE_PATH
        )
        .monitor_continuously(Duration.of_millis(MONITOR_INTERVAL_MS))
        .build()
    )

    ds = env.from_source(
        source=file_source,
        watermark_strategy=WatermarkStrategy.for_monotonous_timestamps(),
        source_name="s3_file_source",
    )

    # ---------- ETL + 多路分流 (ProcessFunction) ----------
    processed = ds.process(ETLProcessFunction(), output_type=Types.STRING())

    # 主流: ETL 成功的正常数据
    staging_stream = processed

    # 侧输出: 解析失败/校验失败/异常数据
    error_stream = processed.get_side_output(ERROR_TAG)

    # ---------- Staging Sink ----------
    logger.info("Staging Sink 路径: %s", STAGING_PATH)
    staging_sink = build_file_sink(STAGING_PATH, "events")
    staging_stream.sink_to(staging_sink)

    # ---------- Error Sink ----------
    logger.info("Error Sink 路径: %s", ERROR_PATH)
    error_sink = build_file_sink(ERROR_PATH, "errors")
    error_stream.sink_to(error_sink)

    # ---------- 启动 ----------
    logger.info("====== 提交 Flink 作业: S3 Streaming ETL (多路输出) ======")
    env.execute("S3_Streaming_ETL")


# ======================================================================
# 入口
# ======================================================================


def main():
    parser = argparse.ArgumentParser(description="PyFlink S3 Streaming ETL (多路输出)")
    parser.add_argument("--local", action="store_true", help="本地模式运行 (并行度=1)")
    args, _ = parser.parse_known_args()

    build_and_run(local_mode=args.local)


if __name__ == "__main__":
    main()
