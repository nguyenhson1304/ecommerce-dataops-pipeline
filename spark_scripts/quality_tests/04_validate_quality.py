# -*- coding: utf-8 -*-
"""
Data Quality Gate & Business Anomaly Audit for Olist E-Commerce Lakehouse.

Thiết kế:
- Bước 0 (Schema & Domain Contract - Great Expectations): kiểm tra 30 quy tắc trên 9 bảng Silver.
- Bước A (Hard Gate - Great Expectations): kiểm tra bảng `silver.orders` không rỗng (`table_not_empty`)
  và 2 bất biến thời gian tuyệt đối. Vi phạm >= 1 dòng ở Bước 0 hoặc Bước A -> FAIL và dừng
  pipeline (exit code 1).
- Bước B (Business Anomaly Audit - Non-blocking): thống kê 6 mã lỗi nghiệp vụ và kiểm tra
  tính nhất quán của cặp cờ (`_dq_is_verified`, `_dq_issues`) do tầng Silver gắn, KHÔNG dừng
  pipeline.
- Bước C (Observability): luôn đẩy metrics tổng hợp lên Prometheus Pushgateway kể cả khi
  FAIL hoặc gặp exception (đảm bảo không để lại trạng thái `gate_passed = 1` cũ).
"""

import os
import sys
import time
import argparse
import traceback
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, lit, size, when
from great_expectations.dataset import SparkDFDataset
from expectations_config import (
    BUSINESS_ANOMALY_CATALOG,
    BUSINESS_ANOMALY_CODES,
    HARD_GATE_INVARIANTS,
    HARD_GATE_RULES,
    SILVER_EXPECTATIONS,
)

# Allow importing metrics_pusher from parent directory (/opt/spark/spark_scripts)
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from metrics_pusher import push_dq_metrics

REQUIRED_COLUMNS = (
    "_dq_is_verified",
    "_dq_issues",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_customer_date",
)


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("OlistDataQualityValidation")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run_silver_expectations(spark: SparkSession, layer: str) -> tuple:
    """
    Bước 0 — Kiểm tra 30 quy tắc Great Expectations trên toàn bộ 9 bảng Silver.
    Trả về (all_passed: bool, summary_results: list).
    """
    print("\n---> [STEP 0] GREAT EXPECTATIONS — 9 Silver Tables (30 rules)")
    summary_results = []
    all_passed = True

    for table_name, rules in SILVER_EXPECTATIONS.items():
        table_path = f"s3a://lakehouse/{layer}/{table_name}"
        print(f"\n---> [VALIDATING] Table: {layer}.{table_name} ({table_path})")

        df_tbl = spark.read.format("delta").load(table_path)
        total_records = df_tbl.count()
        print(f"     Total records scanned: {total_records:,}")

        gx_df = SparkDFDataset(df_tbl)
        failed_rules = []

        for rule in rules:
            func_name = rule["type"]
            kwargs = rule["kwargs"]
            result = getattr(gx_df, func_name)(**kwargs)

            is_success = bool(result.success)
            status = "PASSED" if is_success else "FAILED"
            col_name = kwargs.get("column") or (
                ", ".join(kwargs.get("column_list", [])) if "column_list" in kwargs else "table-level"
            )
            print(f"     * {func_name:<42} | col: {col_name:<28} -> [{status}]")

            if not is_success:
                unexpected_count = result.result.get("unexpected_count", "N/A")
                failed_rules.append({
                    "rule_id": func_name,
                    "flag_col": col_name,
                    "unexpected_count": unexpected_count,
                })

        table_passed = len(failed_rules) == 0
        if not table_passed:
            all_passed = False

        summary_results.append({
            "layer": layer,
            "table": table_name,
            "total_records": total_records,
            "total_rules": len(rules),
            "success": table_passed,
            "failed_rules": failed_rules,
        })

    return all_passed, summary_results


def run_hard_gate(df, table_name: str) -> tuple:
    """
    Bước A — Hard Gate bằng Great Expectations SparkDFDataset trên silver.orders.
    Trả về (gate_passed: bool, hard_gate_violations: dict, failed_rules: list).
    """
    df_check = (
        df.withColumn(
            "_violates_approved_before_purchase",
            when(
                col("order_approved_at").isNotNull()
                & col("order_purchase_timestamp").isNotNull()
                & (col("order_approved_at") < col("order_purchase_timestamp")),
                lit(True),
            ).otherwise(lit(False)),
        )
        .withColumn(
            "_violates_delivered_before_purchase",
            when(
                col("order_delivered_customer_date").isNotNull()
                & col("order_purchase_timestamp").isNotNull()
                & (col("order_delivered_customer_date") < col("order_purchase_timestamp")),
                lit(True),
            ).otherwise(lit(False)),
        )
    )

    gx_df = SparkDFDataset(df_check)
    hard_gate_violations = {rule: 0 for rule in HARD_GATE_RULES}
    failed_rules = []

    print(f"\n---> [STEP A] HARD GATE — Absolute Temporal Invariants ({table_name})")
    for inv in HARD_GATE_INVARIANTS:
        rule_id = inv["rule_id"]
        flag_col = inv["flag_col"]
        result = gx_df.expect_column_values_to_be_in_set(column=flag_col, value_set=[False])

        raw_unexpected = result.result.get("unexpected_count")
        if raw_unexpected is not None:
            unexpected_count = int(raw_unexpected)
            is_success = bool(result.success) and unexpected_count == 0
        else:
            is_success = bool(result.success)
            unexpected_count = 0 if is_success else -1

        hard_gate_violations[rule_id] = unexpected_count
        status = "PASSED" if is_success else "FAILED"
        print(
            f"     * {rule_id:<32} | col: {flag_col:<36} "
            f"| violations: {unexpected_count:<6} -> [{status}]"
        )

        if not is_success:
            failed_rules.append({
                "rule_id": rule_id,
                "flag_col": flag_col,
                "unexpected_count": unexpected_count,
            })

    gate_passed = len(failed_rules) == 0
    return gate_passed, hard_gate_violations, failed_rules


def run_business_anomaly_audit(df, total_orders: int) -> dict:
    """
    Bước B — Business Anomaly Audit (KHÔNG dừng pipeline).
    Đo lường tỷ lệ đơn sạch, kiểm tra tính toàn vẹn cặp cờ DQ và đếm 6 mã lỗi nghiệp vụ.
    """
    print("\n---> [STEP B] BUSINESS ANOMALY AUDIT (Non-blocking monitoring)")

    dq_issues_dtype = dict(df.dtypes).get("_dq_issues", "")
    if not dq_issues_dtype.startswith("array<"):
        raise RuntimeError(
            f"Column '_dq_issues' must have array<...> type, got '{dq_issues_dtype}'. "
            "Please re-run '02_transform_silver.py --table orders'."
        )

    verified_orders = df.filter(
        (col("_dq_is_verified") == True)
        & col("_dq_issues").isNotNull()
        & (size(col("_dq_issues")) == 0)
    ).count()
    unverified_orders = df.filter(
        (col("_dq_is_verified") == False)
        & col("_dq_issues").isNotNull()
    ).count()
    null_flag_rows = df.filter(
        col("_dq_is_verified").isNull() | col("_dq_issues").isNull()
    ).count()
    inconsistent_flag_rows = df.filter(
        col("_dq_is_verified").isNotNull()
        & col("_dq_issues").isNotNull()
        & (
            ((col("_dq_is_verified") == True) & (size(col("_dq_issues")) > 0))
            | ((col("_dq_is_verified") == False) & (size(col("_dq_issues")) == 0))
        )
    ).count()
    verified_rate = round((verified_orders / total_orders) * 100.0, 4) if total_orders > 0 else 0.0

    if null_flag_rows > 0:
        print(
            f"     [WARNING] Found {null_flag_rows:,} row(s) with NULL '_dq_is_verified' or '_dq_issues'. "
            "Check if backfill is needed after schema evolution."
        )
    if inconsistent_flag_rows > 0:
        print(
            f"     [WARNING] Found {inconsistent_flag_rows:,} row(s) where '_dq_is_verified' contradicts "
            "'_dq_issues' contents."
        )

    anomaly_counts = {code: 0 for code in BUSINESS_ANOMALY_CODES}
    issue_rows = (
        df.select(explode(col("_dq_issues")).alias("issue_code"))
        .groupBy("issue_code")
        .count()
        .collect()
    )
    for row in issue_rows:
        code = row["issue_code"]
        if code is not None:
            anomaly_counts[code] = int(row["count"])

    return {
        "verified_orders": verified_orders,
        "unverified_orders": unverified_orders,
        "verified_rate": verified_rate,
        "null_flag_rows": null_flag_rows,
        "inconsistent_flag_rows": inconsistent_flag_rows,
        "anomaly_counts": anomaly_counts,
    }


def print_business_trust_report(dq_summary: dict):
    """
    Prints the 4 Grafana 'Data Quality & Business Trust' panels cleanly to stdout.
    """
    gate_status = "PASSED" if dq_summary["gate_passed"] else "FAILED"
    print("\n======================================================================")
    print("                   DATA QUALITY & BUSINESS TRUST                      ")
    print("======================================================================")
    print(f"Silver Hard Gate Status   : {gate_status}")
    print(f"Verified Orders Rate (%)  : {dq_summary['verified_rate']:.1f}%")
    print(f"Unverified Orders Count   : {dq_summary['unverified_orders']}")
    print("----------------------------------------------------------------------")
    print("Business Anomalies by Issue Code:")
    for code in sorted(dq_summary["anomaly_counts"].keys()):
        print(f"  - {code:<26}: {dq_summary['anomaly_counts'][code]}")
    print("======================================================================")


def main():
    start_time = time.time()

    parser = argparse.ArgumentParser(
        description="Run Silver Data Quality Gate (9 tables GE + Invariants) & Business Anomaly Audit"
    )
    parser.add_argument("--layer", type=str, default="silver", choices=["silver"])
    args = parser.parse_args()

    layer = args.layer
    table_name = f"{layer}.orders"
    table_path = f"s3a://lakehouse/{layer}/orders"

    # Khởi tạo mặc định gate_passed=False để tránh stale green metric nếu job crash
    gate_passed = False
    exc_to_raise = None
    dq_summary = {
        "gate_passed": False,
        "total_orders": 0,
        "verified_orders": 0,
        "unverified_orders": 0,
        "verified_rate": 0.0,
        "null_flag_rows": 0,
        "inconsistent_flag_rows": 0,
        "hard_gate_violations": {rule: 0 for rule in HARD_GATE_RULES},
        "anomaly_counts": {code: 0 for code in BUSINESS_ANOMALY_CODES},
    }

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    df = None
    ge_summary_results = []
    try:
        # Bước 0: Great Expectations trên cả 9 bảng Silver (30 quy tắc)
        ge_passed, ge_summary_results = run_silver_expectations(spark, layer)

        print(f"\n---> [READING] Table: {table_name} ({table_path})")
        df = spark.read.format("delta").load(table_path)

        missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
        if missing_cols:
            raise RuntimeError(
                f"Missing required column(s) {missing_cols} in '{table_path}'. "
                "Please re-run '02_transform_silver.py --table orders' first."
            )

        dq_issues_dtype = dict(df.dtypes).get("_dq_issues", "")
        if not dq_issues_dtype.startswith("array<"):
            raise RuntimeError(
                f"Column '_dq_issues' in '{table_path}' must have array<...> type, "
                f"got '{dq_issues_dtype}'. Please re-run '02_transform_silver.py --table orders' first."
            )

        df = df.cache()
        total_orders = df.count()
        dq_summary["total_orders"] = total_orders

        if total_orders == 0:
            inv_passed = False
            hard_gate_violations = {rule: 0 for rule in HARD_GATE_RULES}
            hard_gate_violations["table_not_empty"] = 1
            inv_failed_rules = [{
                "rule_id": "table_not_empty",
                "flag_col": table_name,
                "unexpected_count": 0,
            }]
            gate_passed = False
            dq_summary["gate_passed"] = False
            dq_summary["hard_gate_violations"] = hard_gate_violations
        else:
            inv_passed, hard_gate_violations, inv_failed_rules = run_hard_gate(df, table_name)
            audit_summary = run_business_anomaly_audit(df, total_orders)

            gate_passed = ge_passed and inv_passed
            dq_summary = {
                "gate_passed": gate_passed,
                "total_orders": total_orders,
                "verified_orders": audit_summary["verified_orders"],
                "unverified_orders": audit_summary["unverified_orders"],
                "verified_rate": audit_summary["verified_rate"],
                "null_flag_rows": audit_summary["null_flag_rows"],
                "inconsistent_flag_rows": audit_summary["inconsistent_flag_rows"],
                "hard_gate_violations": hard_gate_violations,
                "anomaly_counts": audit_summary["anomaly_counts"],
            }

        print("\n======================================================================")
        print("                 DATA QUALITY TESTING SUMMARY REPORT                  ")
        print("======================================================================")
        for res in ge_summary_results:
            mark = "PASS" if res["success"] else "FAIL"
            full_name = f"{res['layer']}.{res['table']}"
            print(
                f"Table: {full_name:<35} | Rows: {res['total_records']:<10,} | "
                f"Rules: {res['total_rules']:<2} | Status: [{mark}]"
            )
            if not res["success"]:
                for f in res["failed_rules"]:
                    print(
                        f"   [!] Violated: {f['rule_id']} on '{f['flag_col']}' "
                        f"(Invalid rows: {f['unexpected_count']})"
                    )
        if not inv_passed:
            # Format khớp regex parse cảnh báo tại dags/telegram_alert.py (dòng 118-125)
            print(
                f"Table: {table_name:<35} | Rows: {total_orders:<10,} | "
                f"Rules: {len(HARD_GATE_RULES):<2} | Status: [FAIL]"
            )
            for f in inv_failed_rules:
                print(
                    f"   [!] Violated: {f['rule_id']} on '{f['flag_col']}' "
                    f"(Invalid rows: {f['unexpected_count']})"
                )
        print("======================================================================")
        print_business_trust_report(dq_summary)
    except Exception as exc:
        gate_passed = False
        dq_summary["gate_passed"] = False
        exc_to_raise = exc
        print(f"\n[ERROR] Data Quality validation crashed for '{table_name}': {exc}")
        traceback.print_exc()
    finally:
        if df is not None:
            df.unpersist()
        spark.stop()

    elapsed = time.time() - start_time
    push_dq_metrics(layer=layer, dq_summary=dq_summary, duration_seconds=elapsed)

    if exc_to_raise is not None:
        raise exc_to_raise

    if not gate_passed:
        print("\n[ALERT] Data Quality Hard Gate FAILED! Halting pipeline...")
        sys.exit(1)
    else:
        print(f"\n[SUCCESS] All Data Quality Hard Gates PASSED for layer='{layer}'!")
        sys.exit(0)


if __name__ == "__main__":
    main()