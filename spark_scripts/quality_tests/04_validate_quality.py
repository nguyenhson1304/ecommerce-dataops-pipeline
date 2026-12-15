import os
import sys
import time
import argparse
from pyspark.sql import SparkSession
from great_expectations.dataset import SparkDFDataset
from expectations_config import SILVER_EXPECTATIONS, GOLD_EXPECTATIONS

# Allow importing metrics_pusher from parent directory (/opt/spark/spark_scripts)
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from metrics_pusher import push_dq_metrics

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
        col_name = kwargs.get("column") or (", ".join(kwargs.get("column_list", [])) if "column_list" in kwargs else "table-level")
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

def main():
    start_time = time.time()
    
    parser = argparse.ArgumentParser(description="Run Data Quality Testing with Great Expectations")
    parser.add_argument("--layer", type=str, default="silver", choices=["silver", "gold", "all"])
    parser.add_argument("--table", type=str, default="all")
    args = parser.parse_args()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    layers_to_run = ["silver", "gold"] if args.layer == "all" else [args.layer]
    summary_results = []
    overall_passed = True

    for layer in layers_to_run:
        suite = SILVER_EXPECTATIONS if layer == "silver" else GOLD_EXPECTATIONS
        tables = suite.keys() if args.table == "all" else [t for t in [args.table] if t in suite]
        
        for tbl in tables:
            res = validate_table(spark, layer, tbl, suite[tbl])
            summary_results.append(res)
            if not res["success"]:
                overall_passed = False

    print("\n======================================================================")
    print("                 DATA QUALITY TESTING SUMMARY REPORT                  ")
    print("======================================================================")
    for res in summary_results:
        mark = "PASS" if res["success"] else "FAIL"
        full_name = f"{res['layer']}.{res['table']}"
        print(f"Table: {full_name:<26} | Rows: {res['total_records']:<10,} | Rules: {res['total_rules']:<2} | Status: [{mark}]")
        if not res["success"]:
            for f in res["failed_rules"]:
                print(f"   [!] Violated: {f['rule']} on '{f['column']}' (Invalid rows: {f['unexpected_count']})")
    print("======================================================================")

    spark.stop()
    elapsed = time.time() - start_time

    # Push metrics to Pushgateway grouped by layer
    for layer in layers_to_run:
        layer_results = [r for r in summary_results if r["layer"] == layer]
        push_dq_metrics(layer=layer, summary_results=layer_results, duration_seconds=elapsed)

    if not overall_passed:
        print("\n[ALERT] Data Quality check FAILED! Halting pipeline...")
        sys.exit(1)
    else:
        print("\n[SUCCESS] All Data Quality Gates PASSED 100%!")
        sys.exit(0)

if __name__ == "__main__":
    main()