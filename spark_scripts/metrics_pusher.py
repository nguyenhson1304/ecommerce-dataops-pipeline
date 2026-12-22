import os
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway, pushadd_to_gateway

PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "pushgateway:9091")

BUSINESS_ANOMALY_CODES = [
    "DELIVERED_NO_DATE",
    "CARRIER_BEFORE_APPROVED",
    "CARRIER_BEFORE_PURCHASE",
    "CUSTOMER_BEFORE_CARRIER",
    "CANCELED_HAS_DELIVERED",
    "PAYMENT_MISMATCH",
]

HARD_GATE_RULES = [
    "table_not_empty",
    "approved_not_before_purchase",
    "delivered_not_before_purchase",
]


def collect_delta_storage_stats(spark, base_path: str, tables: list) -> dict:
    """
    Collects Delta Lake storage metadata (numFiles, sizeInBytes, version) for each table.
    Errors per table are logged and skipped so metadata issues never crash the pipeline.
    """
    stats = {}
    try:
        from delta.tables import DeltaTable
    except Exception as exc:
        print(f"[METRICS WARNING] delta.tables not available; skipping Delta storage stats: {exc}")
        return stats

    clean_base = base_path.rstrip("/")
    for tbl in tables:
        path = f"{clean_base}/{tbl}"
        try:
            if not DeltaTable.isDeltaTable(spark, path):
                continue

            detail_row = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").select("numFiles", "sizeInBytes").collect()[0]
            hist_row = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").select("version").collect()[0]

            num_files = detail_row["numFiles"]
            size_bytes = detail_row["sizeInBytes"]
            version = hist_row["version"]

            stats[tbl] = {
                "num_files": int(num_files) if num_files is not None else 0,
                "size_bytes": int(size_bytes) if size_bytes is not None else 0,
                "version": int(version) if version is not None else 0,
            }
        except Exception as exc:
            print(f"[METRICS WARNING] Could not collect Delta storage stats for '{path}': {exc}")

    return stats


def _register_delta_storage_metrics(registry: CollectorRegistry, layer: str, delta_stats: dict):
    """Registers and populates Delta Lake storage gauges on the provided registry."""
    g_num_files = Gauge(
        "dataops_delta_num_files",
        "Number of active Parquet files in Delta table",
        ["layer", "table"],
        registry=registry,
    )
    g_size_bytes = Gauge(
        "dataops_delta_size_bytes",
        "Total size in bytes of active Parquet files in Delta table",
        ["layer", "table"],
        registry=registry,
    )
    g_version = Gauge(
        "dataops_delta_version",
        "Latest commit version of Delta table",
        ["layer", "table"],
        registry=registry,
    )

    for tbl, info in delta_stats.items():
        g_num_files.labels(layer=layer, table=tbl).set(info.get("num_files", 0))
        g_size_bytes.labels(layer=layer, table=tbl).set(info.get("size_bytes", 0))
        g_version.labels(layer=layer, table=tbl).set(info.get("version", 0))


def push_dq_metrics(layer: str, dq_summary: dict, duration_seconds: float):
    """
    Pushes Silver Data Quality & Business Anomaly monitoring metrics to Prometheus Pushgateway.

    Expected dq_summary format:
    {
        "gate_passed": bool,
        "total_orders": int,
        "verified_orders": int,
        "unverified_orders": int,
        "verified_rate": float,  # 0..100
        "null_flag_rows": int,
        "inconsistent_flag_rows": int,
        "hard_gate_violations": {
            "table_not_empty": int,
            "approved_not_before_purchase": int,
            "delivered_not_before_purchase": int,
        },
        "anomaly_counts": {"DELIVERED_NO_DATE": int, ...},
    }
    """
    registry = CollectorRegistry()

    g_gate_passed = Gauge("dataops_dq_gate_passed", "Binary quality gate status (1 = PASS, 0 = FAIL)", ["layer"], registry=registry)
    g_total_orders = Gauge("dataops_dq_total_orders", "Total orders evaluated during DQ validation", ["layer"], registry=registry)
    g_verified_orders = Gauge("dataops_dq_verified_orders", "Orders without detected business anomalies", ["layer"], registry=registry)
    g_unverified_orders = Gauge("dataops_dq_unverified_orders", "Orders flagged with business anomalies", ["layer"], registry=registry)
    g_verified_rate = Gauge("dataops_dq_verified_rate", "Percentage of verified orders (0..100)", ["layer"], registry=registry)
    g_null_flag_rows = Gauge("dataops_dq_null_flag_rows", "Orders with NULL _dq_is_verified or _dq_issues flags", ["layer"], registry=registry)
    g_inconsistent_flag_rows = Gauge("dataops_dq_inconsistent_flag_rows", "Orders where _dq_is_verified contradicts _dq_issues contents", ["layer"], registry=registry)
    g_hard_gate = Gauge("dataops_dq_hard_gate_violations", "Hard gate violation counts per rule", ["layer", "rule"], registry=registry)
    g_anomaly = Gauge("dataops_dq_anomaly_count", "Business anomaly counts per issue code", ["layer", "issue_code"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration of batch job in seconds", ["stage", "layer"], registry=registry)

    gate_passed = 1 if dq_summary.get("gate_passed", False) else 0
    g_gate_passed.labels(layer=layer).set(gate_passed)
    g_total_orders.labels(layer=layer).set(int(dq_summary.get("total_orders", 0) or 0))
    g_verified_orders.labels(layer=layer).set(int(dq_summary.get("verified_orders", 0) or 0))
    g_unverified_orders.labels(layer=layer).set(int(dq_summary.get("unverified_orders", 0) or 0))
    g_verified_rate.labels(layer=layer).set(float(dq_summary.get("verified_rate", 0.0) or 0.0))
    g_null_flag_rows.labels(layer=layer).set(int(dq_summary.get("null_flag_rows", 0) or 0))
    g_inconsistent_flag_rows.labels(layer=layer).set(int(dq_summary.get("inconsistent_flag_rows", 0) or 0))

    hard_gate_violations = dq_summary.get("hard_gate_violations") or {}
    all_rules = list(dict.fromkeys(HARD_GATE_RULES + list(hard_gate_violations.keys())))
    for rule in all_rules:
        g_hard_gate.labels(layer=layer, rule=rule).set(int(hard_gate_violations.get(rule, 0) or 0))

    anomaly_counts = dq_summary.get("anomaly_counts") or {}
    all_codes = list(dict.fromkeys(BUSINESS_ANOMALY_CODES + list(anomaly_counts.keys())))
    for code in all_codes:
        g_anomaly.labels(layer=layer, issue_code=code).set(int(anomaly_counts.get(code, 0) or 0))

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
    watermark_epoch: float = None,
    delta_stats: dict = None,
):
    """Pushes Bronze layer ingestion row counts, duration, watermark, and Delta stats to Prometheus Pushgateway."""
    registry = CollectorRegistry()

    g_bronze_rows = Gauge("dataops_bronze_rows_ingested", "New rows ingested into Bronze layer per table", ["layer", "table"], registry=registry)
    g_bronze_total = Gauge("dataops_bronze_total_rows", "Total accumulated rows in Bronze Delta table", ["layer", "table"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration of batch job in seconds", ["stage", "layer"], registry=registry)

    for res in results:
        tbl = res["table"]
        g_bronze_rows.labels(layer="bronze", table=tbl).set(res.get("source_rows", 0))
        g_bronze_total.labels(layer="bronze", table=tbl).set(res.get("bronze_total", 0))

    if watermark_epoch is not None:
        g_watermark = Gauge(
            "dataops_bronze_watermark_timestamp",
            "Latest order_purchase_timestamp watermark in Bronze layer (UTC epoch seconds)",
            ["layer"],
            registry=registry,
        )
        g_watermark.labels(layer="bronze").set(float(watermark_epoch))

    if delta_stats:
        _register_delta_storage_metrics(registry, "bronze", delta_stats)

    g_duration.labels(stage="ingest_bronze", layer="bronze").set(round(duration_seconds, 3))

    try:
        # Dùng pushadd_to_gateway để khi chạy lẻ --table không ghi đè xóa các bảng khác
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
    job_name: str,
    table_counts: dict,
    duration_seconds: float,
    delta_stats: dict = None,
):
    """
    Pushes Silver or Gold transformation row counts, job duration, and optional Delta stats to Pushgateway.
    table_counts format: {"orders": 99441, "customers": 99441, ...}
    """
    registry = CollectorRegistry()

    g_layer_rows = Gauge(
        f"dataops_{layer}_total_rows",
        f"Total rows in {layer} Delta table after transformation",
        ["layer", "table"],
        registry=registry,
    )
    g_duration = Gauge(
        "dataops_job_duration_seconds",
        "Execution duration of batch job in seconds",
        ["stage", "layer"],
        registry=registry,
    )

    for tbl, count in table_counts.items():
        g_layer_rows.labels(layer=layer, table=tbl).set(count)

    if delta_stats:
        _register_delta_storage_metrics(registry, layer, delta_stats)

    g_duration.labels(stage=job_name, layer=layer).set(round(duration_seconds, 3))

    try:
        # Dùng pushadd_to_gateway để khi chạy lẻ --table không ghi đè xóa các bảng khác
        pushadd_to_gateway(
            PUSHGATEWAY_URL,
            job=f"olist_{layer}_transformation",
            grouping_key={"layer": layer},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed {layer} metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push {layer} metrics to Pushgateway: {exc}")