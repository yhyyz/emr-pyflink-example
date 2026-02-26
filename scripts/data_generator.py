#!/usr/bin/env python3
"""
数据生成器 - 每分钟生成一个 JSON 文件上传到 S3
目标路径: s3://pcd-ue1-01/flink-rt-source/YYYYMMDD-HH/<filename>.json

每个文件包含模拟的用户行为事件数据（10-50条记录）。
用法:
    python3 data_generator.py                    # 持续运行，每分钟生成一个文件
    python3 data_generator.py --once             # 仅生成一次
    python3 data_generator.py --backfill 60      # 回填过去60分钟的数据
"""

import json
import uuid
import time
import random
import argparse
import subprocess
import sys
from datetime import datetime, timezone, timedelta


# ---------- 配置 ----------
BUCKET = "pcd-ue1-01"
PREFIX = "flink-rt-source"
REGION = "us-east-1"
RECORDS_PER_FILE = (10, 50)  # 每个文件随机生成 10~50 条记录

# 模拟数据维度
EVENT_TYPES = [
    "page_view",
    "click",
    "purchase",
    "add_to_cart",
    "search",
    "login",
    "logout",
]
PAGES = ["/home", "/products", "/cart", "/checkout", "/profile", "/search", "/deals"]
DEVICES = ["mobile", "desktop", "tablet"]
BROWSERS = ["chrome", "firefox", "safari", "edge"]
COUNTRIES = ["US", "CN", "JP", "DE", "GB", "FR", "IN", "BR", "CA", "AU"]


def generate_record(ts: datetime) -> dict:
    """生成一条模拟用户行为事件"""
    event_type = random.choice(EVENT_TYPES)
    record = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_time": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "user_id": f"user_{random.randint(1, 10000):05d}",
        "session_id": str(uuid.uuid4())[:8],
        "page": random.choice(PAGES),
        "device": random.choice(DEVICES),
        "browser": random.choice(BROWSERS),
        "country": random.choice(COUNTRIES),
        "duration_ms": random.randint(100, 30000),
    }
    # purchase 事件加价格字段
    if event_type == "purchase":
        record["amount"] = round(random.uniform(5.0, 500.0), 2)
        record["currency"] = "USD"
    # search 事件加关键词
    if event_type == "search":
        record["query"] = random.choice(
            ["laptop", "phone", "shoes", "book", "headphones", "camera"]
        )
    return record


def generate_file_content(ts: datetime) -> str:
    """生成一个文件的内容（JSON Lines 格式，每行一个JSON对象）"""
    num_records = random.randint(*RECORDS_PER_FILE)
    lines = []
    for i in range(num_records):
        # 事件时间在当前分钟内随机分布
        offset_seconds = random.uniform(0, 59.999)
        event_ts = ts + timedelta(seconds=offset_seconds)
        lines.append(json.dumps(generate_record(event_ts), ensure_ascii=False))
    return "\n".join(lines) + "\n"


def upload_to_s3(content: str, s3_path: str):
    """通过 AWS CLI 上传内容到 S3"""
    cmd = [
        "aws",
        "s3",
        "cp",
        "-",
        s3_path,
        "--region",
        REGION,
        "--content-type",
        "application/json",
    ]
    proc = subprocess.run(cmd, input=content.encode("utf-8"), capture_output=True)
    if proc.returncode != 0:
        print(f"[ERROR] 上传失败: {proc.stderr.decode()}", file=sys.stderr)
        return False
    return True


def generate_and_upload(ts: datetime = None):
    """生成一个文件并上传"""
    if ts is None:
        ts = datetime.now(timezone.utc)

    # 分区路径: YYYYMMDD-HH
    partition = ts.strftime("%Y%m%d-%H")
    filename = f"events_{ts.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}.json"
    s3_path = f"s3://{BUCKET}/{PREFIX}/{partition}/{filename}"

    content = generate_file_content(ts)
    num_lines = content.count("\n")

    print(
        f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
        f"生成 {num_lines} 条记录 -> {s3_path}"
    )

    if upload_to_s3(content, s3_path):
        print(f"  ✓ 上传成功")
    else:
        print(f"  ✗ 上传失败")


def run_continuous():
    """持续运行模式 - 每分钟生成一个文件"""
    print(f"=== 数据生成器启动 ===")
    print(f"目标: s3://{BUCKET}/{PREFIX}/YYYYMMDD-HH/")
    print(f"频率: 每分钟一个文件")
    print(f"按 Ctrl+C 停止\n")

    while True:
        try:
            generate_and_upload()
            time.sleep(60)
        except KeyboardInterrupt:
            print("\n停止生成器。")
            break


def run_backfill(minutes: int):
    """回填模式 - 生成过去N分钟的数据"""
    print(f"=== 回填模式: 过去 {minutes} 分钟 ===")
    now = datetime.now(timezone.utc)
    for i in range(minutes, 0, -1):
        ts = now - timedelta(minutes=i)
        generate_and_upload(ts)
    print(f"\n回填完成，共生成 {minutes} 个文件。")


def main():
    parser = argparse.ArgumentParser(description="S3 数据生成器")
    parser.add_argument("--once", action="store_true", help="仅生成一次")
    parser.add_argument(
        "--backfill", type=int, metavar="MINUTES", help="回填过去N分钟的数据"
    )
    args = parser.parse_args()

    if args.backfill:
        run_backfill(args.backfill)
    elif args.once:
        generate_and_upload()
    else:
        run_continuous()


if __name__ == "__main__":
    main()
