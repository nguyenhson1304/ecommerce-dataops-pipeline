# -*- coding: utf-8 -*-
"""
Đăng ký 6 bảng Delta tầng Gold và tạo/cập nhật 2 View BI trên Trino (File Metastore, Native S3).
Chạy 100% bằng Python stdlib (không cần cài package ngoài), an toàn chạy lặp lại (idempotent).
"""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

# Configure UTF-8 encoding for Windows CMD / PowerShell environments
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

DEFAULT_CANDIDATE_URLS = [
    "http://trino:8080",
    "http://localhost:8082",
]

GOLD_TABLES = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "dim_date",
    "fact_orders",
    "fact_order_items",
]

GOLD_VIEWS = [
    "vw_fact_orders_bi",
    "vw_dq_order_issues",
]

# Cột khớp 100% với transform_fact_orders trong spark_scripts/03_transform_gold.py
# Thay cột ARRAY _dq_issues bằng dq_issues_text (VARCHAR) và dq_issue_count (INTEGER/BIGINT)
CREATE_VW_FACT_ORDERS_BI_SQL = """
CREATE OR REPLACE VIEW delta.gold.vw_fact_orders_bi AS
SELECT
    order_id,
    customer_id,
    order_purchase_date_key,
    order_status,
    is_revenue_order,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    delivery_actual_duration_days,
    delivery_delay_days,
    is_delayed,
    total_payment_value,
    payment_installments_max,
    review_score,
    _dq_is_verified,
    NULLIF(array_join(_dq_issues, ', '), '') AS dq_issues_text,
    COALESCE(cardinality(_dq_issues), 0) AS dq_issue_count,
    _gold_updated_at
FROM delta.gold.fact_orders
""".strip()

CREATE_VW_DQ_ORDER_ISSUES_SQL = """
CREATE OR REPLACE VIEW delta.gold.vw_dq_order_issues AS
SELECT
    o.order_id,
    t.issue_code
FROM delta.gold.fact_orders o
CROSS JOIN UNNEST(o._dq_issues) AS t(issue_code)
""".strip()


def _format_trino_error(error_obj, sql):
    if isinstance(error_obj, dict):
        message = error_obj.get("message", "Unknown Trino error")
        err_name = error_obj.get("errorName") or error_obj.get("errorType") or "TRINO_ERROR"
        err_code = error_obj.get("errorCode")
        code_part = f" (code={err_code})" if err_code is not None else ""
        detail = f"[{err_name}{code_part}] {message}"
    else:
        detail = str(error_obj)
    return f"Lỗi khi thực thi câu lệnh Trino: {detail}\nSQL:\n{sql}"


def wait_for_trino_ready(candidate_urls, timeout_sec=60):
    """Kiểm tra GET {url}/v1/info và trả về URL đầu tiên có HTTP 200 & starting == False."""
    urls = [u.rstrip("/") for u in candidate_urls if u and u.strip()]
    if not urls:
        raise RuntimeError("Danh sách candidate_urls cho Trino đang rỗng.")

    deadline = time.monotonic() + timeout_sec
    last_errors = {}

    while time.monotonic() < deadline:
        for base_url in urls:
            info_url = f"{base_url}/v1/info"
            remaining = max(1.0, deadline - time.monotonic())
            req_timeout = min(5.0, remaining)
            req = urllib.request.Request(info_url, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=req_timeout) as resp:
                    status = resp.getcode()
                    body = resp.read().decode("utf-8", errors="replace")
                    if status == 200:
                        payload = json.loads(body)
                        if payload.get("starting") is False:
                            return base_url
                        last_errors[base_url] = "Trino đang khởi động (starting=true)"
                    else:
                        last_errors[base_url] = f"HTTP {status}"
            except urllib.error.HTTPError as exc:
                last_errors[base_url] = f"HTTP {exc.code}: {exc.reason}"
            except Exception as exc:
                last_errors[base_url] = str(exc)

        if time.monotonic() < deadline:
            time.sleep(1.0)

    error_lines = "\n".join(f"  - {u}: {msg}" for u, msg in last_errors.items())
    raise RuntimeError(
        f"Quá thời gian chờ ({timeout_sec}s) Trino sẵn sàng.\n"
        f"Các URL đã thử:\n{error_lines}"
    )


def _cancel_trino_query(next_uri, timeout=3):
    """Best-effort gửi DELETE next_uri để hủy query mồ côi trên Trino khi hết timeout."""
    if not next_uri:
        return
    try:
        cancel_req = urllib.request.Request(
            next_uri,
            headers={"X-Trino-User": "dataops"},
            method="DELETE",
        )
        with urllib.request.urlopen(cancel_req, timeout=timeout):
            pass
    except Exception:
        pass


def execute_trino_sql(base_url, sql, catalog="delta", schema="gold", timeout=60):
    """Gửi câu SQL qua Trino REST API (/v1/statement), poll nextUri và trả về list rows."""
    clean_base = base_url.rstrip("/")
    statement_url = f"{clean_base}/v1/statement"
    deadline = time.monotonic() + timeout

    headers = {
        "X-Trino-User": "dataops",
        "X-Trino-Catalog": catalog,
        "X-Trino-Schema": schema,
        "Content-Type": "text/plain; charset=utf-8",
    }
    body_bytes = sql.strip().encode("utf-8")

    def _request_json(req):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(f"Hết thời gian chờ ({timeout}s) khi thực thi SQL trên Trino:\n{sql}")
        req_timeout = max(1.0, remaining)
        try:
            with urllib.request.urlopen(req, timeout=req_timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Trino HTTP {exc.code} ({exc.reason}) khi gọi {req.full_url}: {err_body}\nSQL:\n{sql}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                f"Lỗi kết nối Trino khi gọi {req.full_url}: {exc}\nSQL:\n{sql}"
            ) from exc

        try:
            return json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"Phản hồi JSON không hợp lệ từ Trino ({req.full_url}): {raw}\nSQL:\n{sql}"
            ) from exc

    rows = []

    post_req = urllib.request.Request(statement_url, data=body_bytes, headers=headers, method="POST")
    payload = _request_json(post_req)
    if "error" in payload and payload["error"]:
        raise RuntimeError(_format_trino_error(payload["error"], sql))
    if payload.get("data"):
        rows.extend(payload["data"])

    next_uri = payload.get("nextUri")
    while next_uri:
        if time.monotonic() >= deadline:
            _cancel_trino_query(next_uri, timeout=3)
            raise RuntimeError(f"Hết thời gian chờ ({timeout}s) khi poll kết quả Trino (đã gửi DELETE hủy query):\n{sql}")
        time.sleep(0.15)
        get_req = urllib.request.Request(next_uri, headers={"X-Trino-User": "dataops"}, method="GET")
        try:
            payload = _request_json(get_req)
        except Exception:
            if time.monotonic() >= deadline:
                _cancel_trino_query(next_uri, timeout=3)
            raise
        if "error" in payload and payload["error"]:
            raise RuntimeError(_format_trino_error(payload["error"], sql))
        if payload.get("data"):
            rows.extend(payload["data"])
        next_uri = payload.get("nextUri")

    return rows


def sync_trino_gold(base_url, timeout=60, force_reregister=False, fail_on_empty=False):
    print("=" * 60)
    print("  ĐỒNG BỘ DELTA LAKE GOLD CATALOG LÊN TRINO")
    print("=" * 60)
    print(f"[INFO] Trino URL: {base_url}")

    # 1. Đảm bảo schema delta.gold tồn tại
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS delta.gold WITH (location = 's3://lakehouse/gold/')"
    execute_trino_sql(base_url, create_schema_sql, catalog="delta", schema="default", timeout=timeout)
    print("[OK] Đã đảm bảo schema delta.gold (s3://lakehouse/gold/)")

    # 2. Lấy danh sách bảng/view đã có trong delta.gold
    show_rows = execute_trino_sql(
        base_url,
        "SHOW TABLES FROM delta.gold",
        catalog="delta",
        schema="gold",
        timeout=timeout,
    )
    existing_tables = {str(r[0]).lower() for r in show_rows if r}

    # 3. Đăng ký 6 bảng Delta Gold nếu chưa có (hoặc đăng ký lại khi bật --force-reregister)
    print("\n[STEP 1] Đăng ký 6 bảng Delta tầng Gold:")
    for tbl in GOLD_TABLES:
        already_exists = tbl.lower() in existing_tables
        register_sql = (
            "CALL delta.system.register_table("
            f"schema_name => 'gold', "
            f"table_name => '{tbl}', "
            f"table_location => 's3://lakehouse/gold/{tbl}'"
            ")"
        )
        if not already_exists:
            execute_trino_sql(base_url, register_sql, catalog="delta", schema="gold", timeout=timeout)
            print(f"  [REGISTERED] delta.gold.{tbl}")
        elif force_reregister:
            unregister_sql = (
                "CALL delta.system.unregister_table("
                f"schema_name => 'gold', "
                f"table_name => '{tbl}'"
                ")"
            )
            execute_trino_sql(base_url, unregister_sql, catalog="delta", schema="gold", timeout=timeout)
            execute_trino_sql(base_url, register_sql, catalog="delta", schema="gold", timeout=timeout)
            print(f"  [REREGISTERED] delta.gold.{tbl}")
        else:
            print(f"  [SKIP] delta.gold.{tbl} đã đăng ký sẵn")

    # 4. Tạo/cập nhật 2 View cho Power BI
    print("\n[STEP 2] Tạo / cập nhật 2 View Power BI:")
    execute_trino_sql(base_url, CREATE_VW_FACT_ORDERS_BI_SQL, catalog="delta", schema="gold", timeout=timeout)
    print("  [VIEW] delta.gold.vw_fact_orders_bi đã được tạo/cập nhật")

    execute_trino_sql(base_url, CREATE_VW_DQ_ORDER_ISSUES_SQL, catalog="delta", schema="gold", timeout=timeout)
    print("  [VIEW] delta.gold.vw_dq_order_issues đã được tạo/cập nhật")

    # 5. Kiểm tra số dòng cả 6 bảng + 2 view
    print("\n[STEP 3] Kiểm tra số lượng bản ghi trên Trino:")
    summary = []
    for tbl in GOLD_TABLES:
        cnt_rows = execute_trino_sql(
            base_url,
            f"SELECT COUNT(*) FROM delta.gold.{tbl}",
            catalog="delta",
            schema="gold",
            timeout=timeout,
        )
        cnt = cnt_rows[0][0] if cnt_rows and cnt_rows[0] else 0
        summary.append(("TABLE", f"delta.gold.{tbl}", int(cnt)))

    for vw in GOLD_VIEWS:
        cnt_rows = execute_trino_sql(
            base_url,
            f"SELECT COUNT(*) FROM delta.gold.{vw}",
            catalog="delta",
            schema="gold",
            timeout=timeout,
        )
        cnt = cnt_rows[0][0] if cnt_rows and cnt_rows[0] else 0
        summary.append(("VIEW", f"delta.gold.{vw}", int(cnt)))

    print("-" * 60)
    print(f"  {'LOẠI':<8} {'TÊN ĐỐI TƯỢNG':<34} {'SỐ DÒNG':>12}")
    print("-" * 60)
    empty_gold_tables = []
    for obj_type, obj_name, obj_count in summary:
        print(f"  {obj_type:<8} {obj_name:<34} {obj_count:>12,}")
        if obj_type == "TABLE" and obj_count == 0:
            empty_gold_tables.append(obj_name)
    print("-" * 60)

    if empty_gold_tables:
        empty_list = ", ".join(empty_gold_tables)
        print(f"[WARNING] Phát hiện bảng Gold rỗng (0 dòng): {empty_list}")
        if fail_on_empty:
            raise RuntimeError(f"Các bảng Gold rỗng (0 dòng) khi bật --fail-on-empty: {empty_list}")

    print("[SUCCESS] Đồng bộ Trino Gold Catalog hoàn tất.")


def main():
    parser = argparse.ArgumentParser(
        description="Register Olist Gold Delta tables and BI views in Trino (idempotent)."
    )
    parser.add_argument(
        "--url",
        type=str,
        default=os.environ.get("TRINO_URL") or None,
        help="Trino coordinator URL (default: TRINO_URL env, else try http://trino:8080 then http://localhost:8082)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="Timeout in seconds for waiting on Trino readiness and executing queries (default: 60)",
    )
    parser.add_argument(
        "--force-reregister",
        action="store_true",
        help="Unregister and re-register existing Gold tables (use when _delta_log was recreated from scratch).",
    )
    parser.add_argument(
        "--fail-on-empty",
        action="store_true",
        help="Exit with error if any registered Gold table has 0 rows.",
    )
    args = parser.parse_args()

    candidate_urls = [args.url] if args.url else list(DEFAULT_CANDIDATE_URLS)

    try:
        active_url = wait_for_trino_ready(candidate_urls, timeout_sec=args.timeout)
        sync_trino_gold(
            active_url,
            timeout=args.timeout,
            force_reregister=args.force_reregister,
            fail_on_empty=args.fail_on_empty,
        )
    except Exception as exc:
        print(f"\n[FAILED] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
