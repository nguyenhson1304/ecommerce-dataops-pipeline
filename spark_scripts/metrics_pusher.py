import os
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway, pushadd_to_gateway

PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "pushgateway:9091")

ALL_ISSUE_CODES = [
    "CARRIER_BEFORE_APPROVED",
    "PAYMENT_MISMATCH",
    "CARRIER_BEFORE_PURCHASE",
    "CUSTOMER_BEFORE_CARRIER",
    "DELIVERED_NO_DATE",
    "CANCELED_HAS_DELIVERED",
]

HARD_GATE_RULES = [
    "table_not_empty",
    "approved_not_before_purchase",
    "delivered_not_before_purchase",
]


def collect_delta_storage_stats(spark, base_path: str, tables: list) -> dict:
    """
    Reads Delta Lake _delta_log metadata for each table via DESCRIBE DETAIL
    and DESCRIBE HISTORY LIMIT 1.
    Returns: {table_name: {"num_files": int, "size_bytes": int, "version": int}}
    """
    stats = {}
    for tbl in tables:
        table_path = f"{base_path}/{tbl}"
        try:
            detail_row = spark.sql(f"DESCRIBE DETAIL delta.`{table_path}`").collect()[0]
            hist_row = spark.sql(f"DESCRIBE HISTORY delta.`{table_path}` LIMIT 1").collect()[0]
            stats[tbl] = {
                "num_files": int(detail_row["numFiles"] or 0),
                "size_bytes": int(detail_row["sizeInBytes"] or 0),
                "version": int(hist_row["version"] or 0),
            }
        except Exception as exc:
            print(f"[DELTA META WARNING] Could not read metadata for {table_path}: {exc}")
    return stats


def _set_delta_gauges(registry, layer: str, delta_stats: dict):
    if not delta_stats:
        return
    g_files = Gauge("dataops_delta_num_files", "Number of active Parquet files in Delta table", ["layer", "table"], registry=registry)
    g_size = Gauge("dataops_delta_size_bytes", "Total size in bytes of active Parquet files", ["layer", "table"], registry=registry)
    g_ver = Gauge("dataops_delta_version", "Latest Delta transaction log version", ["layer", "table"], registry=registry)

    for tbl, st in delta_stats.items():
        g_files.labels(layer=layer, table=tbl).set(st.get("num_files", 0))
        g_size.labels(layer=layer, table=tbl).set(st.get("size_bytes", 0))
        g_ver.labels(layer=layer, table=tbl).set(st.get("version", 0))


def push_dq_metrics(layer: str, dq_summary: dict, duration_seconds: float):
    """Pushes Silver business Data Quality trust & anomaly metrics to Pushgateway."""
    registry = CollectorRegistry()

    g_gate = Gauge("dataops_dq_gate_passed", "Binary hard gate status (1 = PASS, 0 = FAIL)", ["layer"], registry=registry)
    g_total = Gauge("dataops_dq_total_orders", "Total orders audited", ["layer"], registry=registry)
    g_verified = Gauge("dataops_dq_verified_orders", "Total verified orders (_dq_is_verified = true)", ["layer"], registry=registry)
    g_unverified = Gauge("dataops_dq_unverified_orders", "Total unverified orders (_dq_is_verified = false)", ["layer"], registry=registry)
    g_rate = Gauge("dataops_dq_verified_rate", "Percentage of verified orders", ["layer"], registry=registry)
    g_null_flag = Gauge("dataops_dq_null_flag_rows", "Rows with NULL _dq_is_verified", ["layer"], registry=registry)
    g_inconsistent = Gauge("dataops_dq_inconsistent_flag_rows", "Rows where flag disagrees with _dq_issues", ["layer"], registry=registry)
    g_hard = Gauge("dataops_dq_hard_gate_violations", "Violations per hard-gate invariant", ["layer", "rule"], registry=registry)
    g_anomaly = Gauge("dataops_dq_anomaly_count", "Order count per business anomaly code", ["layer", "issue_code"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration in seconds", ["stage", "layer"], registry=registry)

    g_gate.labels(layer=layer).set(1 if dq_summary.get("gate_passed", False) else 0)
    g_total.labels(layer=layer).set(dq_summary.get("total_orders", 0))
    g_verified.labels(layer=layer).set(dq_summary.get("verified_orders", 0))
    g_unverified.labels(layer=layer).set(dq_summary.get("unverified_orders", 0))
    g_rate.labels(layer=layer).set(round(dq_summary.get("verified_rate", 0.0), 4))
    g_null_flag.labels(layer=layer).set(dq_summary.get("null_flag_rows", 0))
    g_inconsistent.labels(layer=layer).set(dq_summary.get("inconsistent_flag_rows", 0))

    hard_violations = dq_summary.get("hard_gate_violations", {})
    for rule in HARD_GATE_RULES:
        g_hard.labels(layer=layer, rule=rule).set(hard_violations.get(rule, 0))

    anomalies = dq_summary.get("anomaly_counts", {})
    for code in ALL_ISSUE_CODES:
        g_anomaly.labels(layer=layer, issue_code=code).set(anomalies.get(code, 0))

    g_duration.labels(stage="validate_quality", layer=layer).set(round(duration_seconds, 3))

    try:
        push_to_gateway(
            PUSHGATEWAY_URL,
            job="olist_data_quality",
            grouping_key={"layer": layer},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed DQ metrics for layer='{layer}' to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push DQ metrics to Pushgateway: {exc}")


def push_bronze_metrics(
    results: list,
    duration_seconds: float = 0.0,
    delta_stats: dict = None,
    watermark_epoch: float = None,
):
    """Pushes Bronze ingestion counts, duration, Delta metadata, and watermark timestamp."""
    registry = CollectorRegistry()

    g_bronze_rows = Gauge("dataops_bronze_rows_ingested", "New rows ingested into Bronze per table", ["layer", "table"], registry=registry)
    g_bronze_total = Gauge("dataops_bronze_total_rows", "Total accumulated rows in Bronze Delta table", ["layer", "table"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration in seconds", ["stage", "layer"], registry=registry)

    for res in results:
        tbl = res["table"]
        g_bronze_rows.labels(layer="bronze", table=tbl).set(res.get("source_rows", 0))
        g_bronze_total.labels(layer="bronze", table=tbl).set(res.get("bronze_total", 0))

    g_duration.labels(stage="ingest_bronze", layer="bronze").set(round(duration_seconds, 3))

    if watermark_epoch is not None:
        g_wm = Gauge("dataops_bronze_watermark_timestamp", "Latest order_purchase_timestamp epoch in Bronze orders", ["layer"], registry=registry)
        g_wm.labels(layer="bronze").set(watermark_epoch)

    _set_delta_gauges(registry, "bronze", delta_stats)

    try:
        pushadd_to_gateway(
            PUSHGATEWAY_URL,
            job="olist_bronze_ingestion",
            grouping_key={"layer": "bronze"},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed Bronze ingestion metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push Bronze metrics to Pushgateway: {exc}")


def push_layer_metrics(
    layer: str,
    stage_name: str,
    table_counts: dict,
    duration_seconds: float,
    delta_stats: dict = None,
):
    """Pushes Silver or Gold transformation row counts, duration, and Delta storage metadata."""
    registry = CollectorRegistry()

    g_layer_rows = Gauge(
        f"dataops_{layer}_total_rows",
        f"Total rows in {layer} Delta table after transformation",
        ["layer", "table"],
        registry=registry,
    )
    g_duration = Gauge(
        "dataops_job_duration_seconds",
        "Execution duration in seconds",
        ["stage", "layer"],
        registry=registry,
    )

    for tbl, count in table_counts.items():
        g_layer_rows.labels(layer=layer, table=tbl).set(count)

    g_duration.labels(stage=stage_name, layer=layer).set(round(duration_seconds, 3))
    _set_delta_gauges(registry, layer, delta_stats)

    try:
        pushadd_to_gateway(
            PUSHGATEWAY_URL,
            job=f"olist_{layer}_transformation",
            grouping_key={"layer": layer},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed {layer} metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push {layer} metrics to Pushgateway: {exc}")


def push_reconciliation_metrics(recon_results: list):
    """Pushes Silver-vs-Gold cross-layer reconciliation metrics to Pushgateway."""
    registry = CollectorRegistry()

    g_silver = Gauge("dataops_recon_silver_value", "Silver layer metric value", ["check"], registry=registry)
    g_gold = Gauge("dataops_recon_gold_value", "Gold layer metric value", ["check"], registry=registry)
    g_diff = Gauge("dataops_recon_diff", "Absolute difference between Silver and Gold", ["check"], registry=registry)
    g_passed = Gauge("dataops_recon_passed", "Reconciliation status (1 = PASS, 0 = FAIL)", ["check"], registry=registry)

    for r in recon_results:
        chk = r["check"]
        g_silver.labels(check=chk).set(r["silver_val"])
        g_gold.labels(check=chk).set(r["gold_val"])
        g_diff.labels(check=chk).set(r["diff"])
        g_passed.labels(check=chk).set(r["passed"])

    try:
        push_to_gateway(
            PUSHGATEWAY_URL,
            job="olist_reconciliation",
            grouping_key={"layer": "reconciliation"},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed Reconciliation metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push Reconciliation metrics: {exc}")