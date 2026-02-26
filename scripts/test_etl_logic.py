#!/usr/bin/env python3
"""ETL 逻辑单元测试 - 不依赖 pyflink"""

import json
from datetime import datetime


# ---------- 从 ETL 主程序复制核心函数 ----------


def parse_and_validate(line):
    if not line or not line.strip():
        return None
    try:
        record = json.loads(line.strip())
    except json.JSONDecodeError:
        return None
    required_fields = ["event_id", "event_type", "event_time", "user_id"]
    for field in required_fields:
        if field not in record or not record[field]:
            return None
    return record


def enrich_record(record):
    record["event_type"] = record.get("event_type", "").lower().strip()
    record["processed_at"] = (
        datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    )
    event_time = record.get("event_time", "")
    if len(event_time) >= 13:
        record["event_hour"] = event_time[:13]
    else:
        record["event_hour"] = "unknown"
    duration = record.get("duration_ms")
    if duration is not None:
        if duration < 0:
            record["duration_ms"] = 0
        elif duration > 3600000:
            record["duration_ms"] = 3600000
    if "amount" in record and record["amount"] is not None:
        try:
            record["amount"] = round(float(record["amount"]), 2)
        except (ValueError, TypeError):
            record["amount"] = 0.0
    return record


def etl_process(line):
    record = parse_and_validate(line)
    if record is None:
        return None
    record = enrich_record(record)
    return json.dumps(record, ensure_ascii=False)


# ---------- 测试 ----------

test_cases = [
    # Case 1: 正常 purchase，amount 应四舍五入，event_type 应小写
    (
        json.dumps(
            {
                "event_id": "abc",
                "event_type": "PURCHASE",
                "event_time": "2026-02-25T09:15:30.123Z",
                "user_id": "u1",
                "amount": 149.999,
                "duration_ms": 500,
            }
        ),
        True,
        {"event_type": "purchase", "amount": 150.0, "event_hour": "2026-02-25T09"},
    ),
    # Case 2: search，duration 负值应修正为 0
    (
        json.dumps(
            {
                "event_id": "def",
                "event_type": "Search",
                "event_time": "2026-02-25T10:00:00.000Z",
                "user_id": "u2",
                "duration_ms": -100,
            }
        ),
        True,
        {"event_type": "search", "duration_ms": 0},
    ),
    # Case 3: 无效 JSON → 过滤
    ("not json at all", False, None),
    # Case 4: 空行 → 过滤
    ("", False, None),
    # Case 5: 缺少必需字段 → 过滤
    (json.dumps({"event_id": "ghi", "event_type": "click"}), False, None),
    # Case 6: duration 超大值应截断到 3600000
    (
        json.dumps(
            {
                "event_id": "jkl",
                "event_type": "click",
                "event_time": "2026-02-25T11:00:00Z",
                "user_id": "u3",
                "duration_ms": 99999999,
            }
        ),
        True,
        {"duration_ms": 3600000},
    ),
    # Case 7: 正常记录，验证 processed_at 和 event_hour 存在
    (
        json.dumps(
            {
                "event_id": "mno",
                "event_type": "page_view",
                "event_time": "2026-02-25T12:30:00Z",
                "user_id": "u4",
                "duration_ms": 1000,
            }
        ),
        True,
        {"event_type": "page_view"},
    ),
]

print("=== ETL 逻辑单元测试 ===\n")
passed = 0
failed = 0

for i, (input_line, should_pass, expected) in enumerate(test_cases, 1):
    result = etl_process(input_line)

    if not should_pass:
        if result is None:
            print(f"  Case {i}: ✓ 正确过滤 (返回 None)")
            passed += 1
        else:
            print(f"  Case {i}: ✗ 应该被过滤但没有! result={result[:80]}")
            failed += 1
        continue

    if result is None:
        print(f"  Case {i}: ✗ 不应该被过滤!")
        failed += 1
        continue

    parsed = json.loads(result)

    # 验证必须有 processed_at 和 event_hour
    if "processed_at" not in parsed:
        print(f"  Case {i}: ✗ 缺少 processed_at")
        failed += 1
        continue
    if "event_hour" not in parsed:
        print(f"  Case {i}: ✗ 缺少 event_hour")
        failed += 1
        continue

    # 验证期望值
    case_ok = True
    details = []
    for key, val in expected.items():
        actual = parsed.get(key)
        if actual != val:
            print(f"  Case {i}: ✗ {key} 期望 {val}, 实际 {actual}")
            case_ok = False
            failed += 1
            break
        details.append(f"{key}={val}")

    if case_ok:
        print(f"  Case {i}: ✓ 通过 [{', '.join(details)}]")
        passed += 1

print(f"\n结果: {passed} 通过, {failed} 失败")
if failed == 0:
    print("✓ 全部 ETL 测试通过!")
else:
    print("✗ 有测试失败!")
    exit(1)
