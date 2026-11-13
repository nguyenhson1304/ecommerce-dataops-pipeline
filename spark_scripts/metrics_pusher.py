import os
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "pushgateway:9091")


def push_dq_metrics(layer: str, summary_results: list, duration_seconds: float):
    """
    Pushes Great Expectations Data Quality metrics to Prometheus Pushgateway.
    """
    registry = CollectorRegistry()

    g_rows_scanned = Gauge(
        "dataops_dq_rows_scanned",
        "Total rows scanned during Great Expectations validation",
        ["layer", "table"],
        registry=registry,
    )
    g_rules_total = Gauge(
        "dataops_dq_rules_total",
        "Total expectations evaluated per table",
        ["layer", "table"],
        registry=registry,
    )
    g_rules_failed = Gauge(
        "dataops_dq_rules_failed",
        "Number of failed expectations per table",
        ["layer", "table"],
        registry=registry,
    )
    g_invalid_rows = Gauge(
        "dataops_dq_invalid_rows",
        "Total unexpected/invalid rows detected per table",
        ["layer", "table"],
        registry=registry,
    )
    g_gate_passed = Gauge(
        "dataops_dq_gate_passed",
        "Binary quality gate status (1 = PASS, 0 = FAIL)",
        ["layer"],
        registry=registry,
    )
    g_duration = Gauge(
        "dataops_job_duration_seconds",
        "Execution duration of batch job in seconds",
        ["job", "layer"],
        registry=registry,
    )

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
        print(f"[METRICS WARNING] Could not push metrics to Pushgateway: {exc}")