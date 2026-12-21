import os
import sys
import time
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, explode, split, trim
from great_expectations.dataset import SparkDFDataset
from expectations_config import SILVER_EXPECTATIONS, GOLD_EXPECTATIONS

# Allow importing metrics_pusher from parent directory (/opt/spark/spark_scripts)
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from metrics_pusher import (
    push_dq_metrics,
    push_reconciliation_metrics,
    ALL_ISSUE_CODES,
)


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("OlistDataQualityValidation")
        .getOrCreate()
    )


def validate_table(spark: SparkSession, layer: str, table_name: str, rules: list) -> dict:
    table_path = f"s3a://lakehouse/{layer}/{table_name}"
    print(f"\n---> [VALIDATING] Table: {layer}.{table_name} ({table_path})")

    df = spark.read.format("delta").load(table_path)
    total_records = df.count()
    print(f"     Total records scanned: {total_records:,}")

    gx_df = SparkDFDataset(df)
    failed_expectations = []

    for rule in rules:
        func_name = rule["type"]
        kwargs = rule["kwargs"]

        test_method = getattr(gx_df, func_name)
        result = test_method(**kwargs)

        is_success = result.success
        status = "PASSED" if is_success else "FAILED"
        col_name = kwargs.get("column") or (
            ", ".join(kwargs.get("column_list", [])) if "column_list" in kwargs else "table-level"
        )
        print(f"     * {func_name:<42} | col: {col_name:<26} -> [{status}]")

        if not is_success:
            unexpected_count = result.result.get("unexpected_count", "N/A")
            failed_expectations.append({
                "rule": func_name,
                "column": col_name,
                "unexpected_count": unexpected_count
            })

    return {
        "layer": layer,
        "table": table_name,
        "total_records": total_records,
        "total_rules": len(rules),
        "success": len(failed_expectations) == 0,
        "failed_rules": failed_expectations
    }


def compute_silver_dq_summary(spark: SparkSession, silver_ge_passed: bool) -> dict:
    """
    Builds the dq_summary dict required by metrics_pusher.push_dq_metrics()
    from silver.orders (including hard-gate invariants and optional _dq_is_verified / _dq_issues flags).
    """
    orders_df = spark.read.format("delta").load("s3a://lakehouse/silver/orders")
    total_orders = orders_df.count()
    cols = set(orders_df.columns)

    # 3 hard-gate invariants required by Quoc's spec
    approved_before_purchase = orders_df.filter(
        col("order_approved_at").isNotNull()
        & col("order_purchase_timestamp").isNotNull()
        & (col("order_approved_at") < col("order_purchase_timestamp"))
    ).count()

    delivered_before_purchase = orders_df.filter(
        col("order_delivered_customer_date").isNotNull()
        & col("order_purchase_timestamp").isNotNull()
        & (col("order_delivered_customer_date") < col("order_purchase_timestamp"))
    ).count()

    hard_gate_violations = {
        "table_not_empty": 0 if total_orders > 0 else 1,
        "approved_not_before_purchase": approved_before_purchase,
        "delivered_not_before_purchase": delivered_before_purchase,
    }

    has_dq_flags = "_dq_is_verified" in cols and "_dq_issues" in cols
    anomaly_counts = {code: 0 for code in ALL_ISSUE_CODES}

    if has_dq_flags:
        verified_orders = orders_df.filter(col("_dq_is_verified") == True).count()
        unverified_orders = orders_df.filter(col("_dq_is_verified") == False).count()
        null_flag_rows = orders_df.filter(col("_dq_is_verified").isNull()).count()
        inconsistent_flag_rows = orders_df.filter(
            ((col("_dq_is_verified") == True) & col("_dq_issues").isNotNull() & (col("_dq_issues") != ""))
            | ((col("_dq_is_verified") == False) & (col("_dq_issues").isNull() | (col("_dq_issues") == "")))
        ).count()

        # Count occurrences of each issue code (handles comma-separated string or array)
        issue_field_type = dict(orders_df.dtypes).get("_dq_issues", "string")
        if issue_field_type.startswith("array"):
            exploded = orders_df.select(explode(col("_dq_issues")).alias("issue_code"))
        else:
            exploded = (
                orders_df.filter(col("_dq_issues").isNotNull() & (col("_dq_issues") != ""))
                .select(explode(split(col("_dq_issues"), ",")).alias("issue_code"))
            )

        for row in exploded.select(trim(col("issue_code")).alias("issue_code")).groupBy("issue_code").count().collect():
            code = row["issue_code"]
            if code in anomaly_counts:
                anomaly_counts[code] = int(row["count"])
    else:
        print(
            "[DQ NOTE] Columns '_dq_is_verified' / '_dq_issues' not yet present in silver.orders; "
            "defaulting verified_orders=total_orders and anomaly_counts=0."
        )
        verified_orders = total_orders
        unverified_orders = 0
        null_flag_rows = 0
        inconsistent_flag_rows = 0

    verified_rate = (verified_orders / total_orders * 100.0) if total_orders > 0 else 0.0
    gate_passed = (
        silver_ge_passed
        and all(v == 0 for v in hard_gate_violations.values())
    )

    return {
        "gate_passed": gate_passed,
        "total_orders": total_orders,
        "verified_orders": verified_orders,
        "unverified_orders": unverified_orders,
        "verified_rate": verified_rate,
        "null_flag_rows": null_flag_rows,
        "inconsistent_flag_rows": inconsistent_flag_rows,
        "hard_gate_violations": hard_gate_violations,
        "anomaly_counts": anomaly_counts,
    }


def run_reconciliation(spark: SparkSession) -> tuple:
    """
    Cross-layer reconciliation between Silver and Gold:
    1. Row counts: orders vs fact_orders, order_items vs fact_order_items
    2. Financial totals: SUM(price) and SUM(freight_value) in order_items vs fact_order_items
    """
    print("\n======================================================================")
    print("             CROSS-LAYER RECONCILIATION (SILVER vs GOLD)              ")
    print("======================================================================")

    s_orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders")
    g_orders = spark.read.format("delta").load("s3a://lakehouse/gold/fact_orders")

    s_items = spark.read.format("delta").load("s3a://lakehouse/silver/order_items")
    g_items = spark.read.format("delta").load("s3a://lakehouse/gold/fact_order_items")

    s_orders_cnt = s_orders.count()
    g_orders_cnt = g_orders.count()

    s_items_cnt = s_items.count()
    g_items_cnt = g_items.count()

    s_sums = s_items.agg(
        spark_sum("price").alias("p"),
        spark_sum("freight_value").alias("f")
    ).collect()[0]

    g_sums = g_items.agg(
        spark_sum("price").alias("p"),
        spark_sum("freight_value").alias("f")
    ).collect()[0]

    s_price, s_freight = round(float(s_sums["p"] or 0), 2), round(float(s_sums["f"] or 0), 2)
    g_price, g_freight = round(float(g_sums["p"] or 0), 2), round(float(g_sums["f"] or 0), 2)

    checks = [
        {
            "check": "orders_row_count",
            "silver_val": s_orders_cnt,
            "gold_val": g_orders_cnt,
            "diff": abs(s_orders_cnt - g_orders_cnt),
            "passed": 1 if s_orders_cnt == g_orders_cnt else 0,
        },
        {
            "check": "order_items_row_count",
            "silver_val": s_items_cnt,
            "gold_val": g_items_cnt,
            "diff": abs(s_items_cnt - g_items_cnt),
            "passed": 1 if s_items_cnt == g_items_cnt else 0,
        },
        {
            "check": "items_total_price",
            "silver_val": s_price,
            "gold_val": g_price,
            "diff": round(abs(s_price - g_price), 2),
            "passed": 1 if abs(s_price - g_price) < 0.01 else 0,
        },
        {
            "check": "items_total_freight",
            "silver_val": s_freight,
            "gold_val": g_freight,
            "diff": round(abs(s_freight - g_freight), 2),
            "passed": 1 if abs(s_freight - g_freight) < 0.01 else 0,
        },
    ]

    all_passed = True
    for c in checks:
        status = "PASS" if c["passed"] == 1 else "FAIL"
        print(
            f"Check: {c['check']:<24} | Silver: {c['silver_val']:>12,.2f} | "
            f"Gold: {c['gold_val']:>12,.2f} | Diff: {c['diff']:>8,.2f} | [{status}]"
        )
        if c["passed"] == 0:
            all_passed = False

    print("======================================================================")
    return checks, all_passed


def main():
    parser = argparse.ArgumentParser(description="Run Data Quality Testing with Great Expectations")
    parser.add_argument("--layer", type=str, default="silver", choices=["silver", "gold", "all"])
    parser.add_argument("--table", type=str, default="all")
    args = parser.parse_args()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    layers_to_run = ["silver", "gold"] if args.layer == "all" else [args.layer]
    summary_results = []
    layer_durations = {}
    overall_passed = True

    for layer in layers_to_run:
        layer_start = time.time()
        suite = SILVER_EXPECTATIONS if layer == "silver" else GOLD_EXPECTATIONS
        tables = suite.keys() if args.table == "all" else [t for t in [args.table] if t in suite]

        for tbl in tables:
            res = validate_table(spark, layer, tbl, suite[tbl])
            summary_results.append(res)
            if not res["success"]:
                overall_passed = False

        layer_durations[layer] = time.time() - layer_start

    print("\n======================================================================")
    print("                 DATA QUALITY TESTING SUMMARY REPORT                  ")
    print("======================================================================")
    for res in summary_results:
        mark = "PASS" if res["success"] else "FAIL"
        full_name = f"{res['layer']}.{res['table']}"
        print(
            f"Table: {full_name:<26} | Rows: {res['total_records']:<10,} | "
            f"Rules: {res['total_rules']:<2} | Status: [{mark}]"
        )
        if not res["success"]:
            for f in res["failed_rules"]:
                print(f"   [!] Violated: {f['rule']} on '{f['column']}' (Invalid rows: {f['unexpected_count']})")
    print("======================================================================")

    # Build Silver DQ business-trust summary while Spark is still active
    dq_summaries = {}
    if "silver" in layers_to_run:
        silver_ge_passed = all(r["success"] for r in summary_results if r["layer"] == "silver")
        dq_summaries["silver"] = compute_silver_dq_summary(spark, silver_ge_passed)
        if not dq_summaries["silver"]["gate_passed"]:
            overall_passed = False

    # Run Cross-Layer Reconciliation when validating Gold or All tables
    recon_results = []
    if args.layer in ("gold", "all") and args.table == "all":
        recon_results, recon_passed = run_reconciliation(spark)
        if not recon_passed:
            overall_passed = False

    spark.stop()

    # Push Silver DQ metrics using the new schema (skip pushing Gold DQ per Quoc's spec)
    if "silver" in dq_summaries:
        push_dq_metrics(
            layer="silver",
            dq_summary=dq_summaries["silver"],
            duration_seconds=layer_durations["silver"],
        )

    # Push Reconciliation metrics if executed
    if recon_results:
        push_reconciliation_metrics(recon_results)

    if not overall_passed:
        print("\n[ALERT] Data Quality / Reconciliation check FAILED! Halting pipeline...")
        sys.exit(1)
    else:
        print("\n[SUCCESS] All Data Quality Gates & Reconciliation checks PASSED 100%!")
        sys.exit(0)


if __name__ == "__main__":
    main()