import os
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "pushgateway:9091")


def push_dq_metrics(layer: str, summary_results: list, duration_seconds: float):
    """Pushes Great Expectations Data Quality metrics to Prometheus Pushgateway."""
    registry = CollectorRegistry()

    g_rows_scanned = Gauge("dataops_dq_rows_scanned", "Total rows scanned during GE validation", ["layer", "table"], registry=registry)
    g_rules_total = Gauge("dataops_dq_rules_total", "Total expectations evaluated per table", ["layer", "table"], registry=registry)
    g_rules_failed = Gauge("dataops_dq_rules_failed", "Number of failed expectations per table", ["layer", "table"], registry=registry)
    g_invalid_rows = Gauge("dataops_dq_invalid_rows", "Total unexpected/invalid rows detected per table", ["layer", "table"], registry=registry)
    g_gate_passed = Gauge("dataops_dq_gate_passed", "Binary quality gate status (1 = PASS, 0 = FAIL)", ["layer"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration of batch job in seconds", ["job", "layer"], registry=registry)

    overall_passed = 1
    for res in summary_results:
        tbl = res["table"]
        failed_count = len(res["failed_rules"])
        if failed_count > 0:
            overall_passed = 0

        invalid_row_sum = sum(
            f["unexpected_count"]
            for f in res["failed_rules"]
            if isinstance(f["unexpected_count"], (int, float))
        )

        g_rows_scanned.labels(layer=layer, table=tbl).set(res["total_records"])
        g_rules_total.labels(layer=layer, table=tbl).set(res["total_rules"])
        g_rules_failed.labels(layer=layer, table=tbl).set(failed_count)
        g_invalid_rows.labels(layer=layer, table=tbl).set(invalid_row_sum)

    g_gate_passed.labels(layer=layer).set(overall_passed)
    g_duration.labels(job="validate_quality", layer=layer).set(round(duration_seconds, 3))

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


def push_bronze_metrics(results: list, duration_seconds: float = 0.0):
    """Pushes Bronze layer ingestion row counts and duration to Prometheus Pushgateway."""
    registry = CollectorRegistry()

    g_bronze_rows = Gauge("dataops_bronze_rows_ingested", "New rows ingested into Bronze layer per table", ["layer", "table"], registry=registry)
    g_bronze_total = Gauge("dataops_bronze_total_rows", "Total accumulated rows in Bronze Delta table", ["layer", "table"], registry=registry)
    g_duration = Gauge("dataops_job_duration_seconds", "Execution duration of batch job in seconds", ["job", "layer"], registry=registry)

    for res in results:
        tbl = res["table"]
        g_bronze_rows.labels(layer="bronze", table=tbl).set(res.get("source_rows", 0))
        g_bronze_total.labels(layer="bronze", table=tbl).set(res.get("bronze_total", 0))

    g_duration.labels(job="ingest_bronze", layer="bronze").set(round(duration_seconds, 3))

    try:
        push_to_gateway(
            PUSHGATEWAY_URL,
            job="olist_bronze_ingestion",
            grouping_key={"layer": "bronze"},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed Bronze ingestion metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push Bronze metrics to Pushgateway: {exc}")


def push_layer_metrics(layer: str, job_name: str, table_counts: dict, duration_seconds: float):
    """
    Pushes Silver or Gold transformation row counts and job duration to Pushgateway.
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
        ["job", "layer"],
        registry=registry,
    )

    for tbl, count in table_counts.items():
        g_layer_rows.labels(layer=layer, table=tbl).set(count)

    g_duration.labels(job=job_name, layer=layer).set(round(duration_seconds, 3))

    try:
        push_to_gateway(
            PUSHGATEWAY_URL,
            job=f"olist_{layer}_transformation",
            grouping_key={"layer": layer},
            registry=registry,
        )
        print(f"[METRICS] Successfully pushed {layer} metrics to {PUSHGATEWAY_URL}")
    except Exception as exc:
        print(f"[METRICS WARNING] Could not push {layer} metrics to Pushgateway: {exc}")