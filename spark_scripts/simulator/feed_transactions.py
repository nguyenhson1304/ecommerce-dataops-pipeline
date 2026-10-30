"""
E-Commerce Chronological Transaction Feeder
Simulates real-world customer order arrivals strictly in historical chronological order.
Operates independently from the DataOps Lakehouse pipeline.

Features:
1. Chronological Stepping:
   - Daily (default): Feeds orders for the next calendar day in dataset.
   - Weekly / Custom Days: --days 7 (or --step week)
   - Monthly: --step month
   - Exact count: --count N
2. Real-Time Timeline Streaming: --stream (replays timeline day-by-day)
3. Quality Gate Testing: --inject-fault (injects anomalies to test DQ Gate)
4. State & Timeline Inspection: --status
5. Environment Reset: --reset
"""

import os
import sys
import time
import argparse
import subprocess
from datetime import datetime, timedelta

# Configure UTF-8 encoding for Windows CMD / PowerShell environments
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

DEFAULT_CONTAINER = "source_db"
DEFAULT_DB_USER = "admin"
DEFAULT_DB_NAME = "olist_db"


def execute_psql(sql: str, container: str = DEFAULT_CONTAINER) -> str:
    """Executes SQL string inside the source_db container via psql."""
    cmd = [
        "docker", "exec", "-i", container,
        "psql", "-U", DEFAULT_DB_USER, "-d", DEFAULT_DB_NAME,
        "-t", "-A", "-F", ",",
        "-v", "ON_ERROR_STOP=1"
    ]
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace"
    )
    stdout, stderr = proc.communicate(input=sql)
    if proc.returncode != 0:
        raise RuntimeError(f"PSQL execution failed (code {proc.returncode}):\n{stderr.strip()}")
    return stdout.strip()


def get_pipeline_status(container: str = DEFAULT_CONTAINER) -> dict:
    """Retrieves current row counts and timeline positions from active OLTP tables and raw pool."""
    sql = """
    SELECT 
        (SELECT count(*) FROM orders),
        (SELECT count(*) FROM order_items),
        (SELECT count(*) FROM order_payments),
        (SELECT count(*) FROM customers),
        (SELECT count(*) FROM orders_raw WHERE order_id NOT IN (SELECT order_id FROM orders)),
        (SELECT COALESCE(min(order_purchase_timestamp)::text, 'N/A') FROM orders),
        (SELECT COALESCE(max(order_purchase_timestamp)::text, 'N/A') FROM orders),
        (
            SELECT COALESCE(date_trunc('day', order_purchase_timestamp)::text, 'HẾT KHO')
            FROM orders_raw
            WHERE order_id NOT IN (SELECT order_id FROM orders)
            ORDER BY order_purchase_timestamp ASC
            LIMIT 1
        ),
        (
            WITH next_day AS (
                SELECT date_trunc('day', order_purchase_timestamp) AS nd
                FROM orders_raw
                WHERE order_id NOT IN (SELECT order_id FROM orders)
                ORDER BY order_purchase_timestamp ASC
                LIMIT 1
            )
            SELECT count(*)
            FROM orders_raw, next_day
            WHERE order_id NOT IN (SELECT order_id FROM orders)
              AND order_purchase_timestamp >= next_day.nd
              AND order_purchase_timestamp < next_day.nd + INTERVAL '1 day'
        );
    """
    output = execute_psql(sql, container)
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 9 and parts[0].isdigit():
            return {
                "active_orders": int(parts[0]),
                "active_items": int(parts[1]),
                "active_payments": int(parts[2]),
                "active_customers": int(parts[3]),
                "unconsumed_orders": int(parts[4]),
                "timeline_min": parts[5],
                "timeline_max": parts[6],
                "next_available_date": parts[7],
                "next_day_order_count": int(parts[8]) if parts[8].isdigit() else 0,
            }
    return {}


def feed_chronological(
    step: str = "day",
    days: int = None,
    count: int = None,
    inject_fault: bool = False,
    container: str = DEFAULT_CONTAINER
) -> dict:
    """
    Feeds orders strictly in chronological order based on order_purchase_timestamp.
    No randomness: faithfully follows the historical progression.
    """
    fault_sql = ""
    if inject_fault:
        fault_type = "NEGATIVE_PAYMENT"
        fault_sql = """
        -- Inject negative payment value to test Quality Gate (DQ-03)
        UPDATE order_payments 
        SET payment_value = -150.00 
        WHERE order_id IN (SELECT order_id FROM tmp_new_orders LIMIT 1);
        """

    # Build WHERE clause for slice selection
    if count is not None and count > 0:
        filter_clause = f"""
        SELECT * 
        FROM orders_raw 
        WHERE order_id NOT IN (SELECT order_id FROM orders) 
        ORDER BY order_purchase_timestamp ASC 
        LIMIT {count}
        """
        step_label = f"{count} đơn hàng tiếp theo"
    else:
        # Determine number of days to advance
        if days is not None and days > 0:
            num_days = days
        elif step == "week":
            num_days = 7
        elif step == "month":
            num_days = 30
        else:
            num_days = 1

        step_label = f"{num_days} ngày tiếp theo"

        filter_clause = f"""
        WITH next_start AS (
            SELECT date_trunc('day', order_purchase_timestamp) AS next_day
            FROM orders_raw
            WHERE order_id NOT IN (SELECT order_id FROM orders)
            ORDER BY order_purchase_timestamp ASC
            LIMIT 1
        )
        SELECT r.* 
        FROM orders_raw r, next_start
        WHERE r.order_id NOT IN (SELECT order_id FROM orders)
          AND r.order_purchase_timestamp >= next_start.next_day
          AND r.order_purchase_timestamp < (next_start.next_day + INTERVAL '{num_days} days')
        ORDER BY r.order_purchase_timestamp ASC
        """

    sql = f"""
    BEGIN;

    -- 1. Extract chronological slice of unconsumed orders
    CREATE TEMP TABLE tmp_new_orders ON COMMIT DROP AS 
    {filter_clause};

    -- 2. Insert into active orders table
    INSERT INTO orders 
    SELECT * FROM tmp_new_orders 
    ON CONFLICT DO NOTHING;

    -- 3. Insert matching order items
    INSERT INTO order_items 
    SELECT oi.* 
    FROM order_items_raw oi 
    JOIN tmp_new_orders n ON oi.order_id = n.order_id 
    ON CONFLICT DO NOTHING;

    -- 4. Insert matching payments
    INSERT INTO order_payments 
    SELECT op.* 
    FROM order_payments_raw op 
    JOIN tmp_new_orders n ON op.order_id = n.order_id 
    ON CONFLICT DO NOTHING;

    -- 5. Insert matching reviews
    INSERT INTO order_reviews 
    SELECT orw.* 
    FROM order_reviews_raw orw 
    JOIN tmp_new_orders n ON orw.order_id = n.order_id 
    ON CONFLICT DO NOTHING;

    -- 6. Insert new customers
    INSERT INTO customers 
    SELECT DISTINCT c.* 
    FROM customers_raw c 
    JOIN tmp_new_orders n ON c.customer_id = n.customer_id 
    WHERE c.customer_id NOT IN (SELECT customer_id FROM customers)
    ON CONFLICT DO NOTHING;

    -- 7. Insert new products
    INSERT INTO products 
    SELECT DISTINCT p.* 
    FROM products_raw p 
    JOIN order_items_raw oi ON p.product_id = oi.product_id 
    JOIN tmp_new_orders n ON oi.order_id = n.order_id 
    WHERE p.product_id NOT IN (SELECT product_id FROM products)
    ON CONFLICT DO NOTHING;

    -- 8. Insert new sellers
    INSERT INTO sellers 
    SELECT DISTINCT s.* 
    FROM sellers_raw s 
    JOIN order_items_raw oi ON s.seller_id = oi.seller_id 
    JOIN tmp_new_orders n ON oi.order_id = n.order_id 
    WHERE s.seller_id NOT IN (SELECT seller_id FROM sellers)
    ON CONFLICT DO NOTHING;

    {fault_sql}

    -- 9. Return summary stats
    SELECT 
        (SELECT count(*) FROM tmp_new_orders),
        (SELECT COALESCE(min(order_purchase_timestamp)::text, 'N/A') FROM tmp_new_orders),
        (SELECT COALESCE(max(order_purchase_timestamp)::text, 'N/A') FROM tmp_new_orders);

    COMMIT;
    """
    output = execute_psql(sql, container)
    fed_count = 0
    date_min = "N/A"
    date_max = "N/A"
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 3 and parts[0].isdigit():
            fed_count = int(parts[0])
            date_min = parts[1]
            date_max = parts[2]
            break

    return {
        "fed_orders": fed_count,
        "date_min": date_min,
        "date_max": date_max,
        "step_label": step_label,
        "fault_injected": inject_fault
    }


def reset_active_tables(container: str = DEFAULT_CONTAINER):
    """Resets all active OLTP tables and ingestion batch tracking back to 0."""
    sql = """
    TRUNCATE TABLE orders;
    TRUNCATE TABLE order_items;
    TRUNCATE TABLE order_payments;
    TRUNCATE TABLE order_reviews;
    TRUNCATE TABLE customers;
    TRUNCATE TABLE products;
    TRUNCATE TABLE sellers;
    TRUNCATE TABLE ingestion_batches;
    """
    execute_psql(sql, container)


def check_and_setup_simulator(container: str = DEFAULT_CONTAINER):
    """Checks if orders_raw exists; if not, automatically sets up simulator tables."""
    check_sql = "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'orders_raw';"
    try:
        res = execute_psql(check_sql, container)
        if res.strip() == "0":
            print("[SIMULATOR] Bang 'orders_raw' chua ton tai. Dang tu dong cau hinh co che nap du lieu...")
            setup_file = os.path.join(os.path.dirname(__file__), "..", "..", "config", "postgres_source", "03_setup_stream_feeder.sql")
            if os.path.exists(setup_file):
                with open(setup_file, "r", encoding="utf-8") as sf:
                    setup_sql = sf.read()
                execute_psql(setup_sql, container)
                print("[SIMULATOR] Da thiet lap xong kho luu tru orders_raw va cac bang active OLTP.")
            else:
                print("[SIMULATOR] Khong tim thay config/postgres_source/03_setup_stream_feeder.sql.")
    except Exception:
        pass


def main():
    parser = argparse.ArgumentParser(description="Olist E-Commerce Chronological Transaction Feeder")
    parser.add_argument("--step", type=str, default="day", choices=["day", "week", "month"],
                        help="Chronological time step to advance (default: day)")
    parser.add_argument("--days", type=int, default=None,
                        help="Exact number of calendar days to advance (e.g. 1, 7, 30)")
    parser.add_argument("--count", type=int, default=None,
                        help="Exact number of next chronological orders to feed")
    parser.add_argument("--stream", action="store_true",
                        help="Run continuous chronological streaming (advances day-by-day)")
    parser.add_argument("--interval", "-interval", type=int, default=5,
                        help="Seconds between streaming steps (default: 5s)")
    parser.add_argument("--interval-minutes", "-interval-minutes", "--minutes", "-minutes", "-m", type=float, default=None,
                        help="Tu dong nap dinh ky moi N phut (vd: -minutes 5 de moi 5 phut nap 1 ngay)")
    parser.add_argument("--inject-fault", action="store_true",
                        help="Inject anomalies to test Data Quality Gate")
    parser.add_argument("--status", action="store_true",
                        help="Display current timeline position and row counts")
    parser.add_argument("--reset", action="store_true",
                        help="Reset active tables back to 0")
    parser.add_argument("amount", nargs="?", type=int, default=None,
                        help="Optional number of days or steps (e.g. --step day 2, or just 2)")

    args = parser.parse_args()

    # Automatically map positional amount (e.g. '--step day 2' or 'feed_data.bat 2') to days
    if args.amount is not None and args.days is None and args.count is None:
        if args.step == "week":
            args.days = args.amount * 7
        elif args.step == "month":
            args.days = args.amount * 30
        else:
            args.days = args.amount

    print("===============================================================================")
    print("      BRAZILIAN E-COMMERCE (OLIST) CHRONOLOGICAL DATA FEEDER")
    print("      Nạp Dữ Liệu Theo Trình Tự Thời Gian Thực Tế (Không Ngẫu Nhiên)")
    print("===============================================================================")

    check_and_setup_simulator()

    # Status inspection
    if args.status:
        st = get_pipeline_status()
        print("\n📊 [TRẠNG THÁI HIỆN TẠI TRÊN POSTGRESQL SOURCE_DB]:")
        print(f"  • Số đơn đã kích hoạt      : {st.get('active_orders', 0):>8,} đơn")
        print(f"  • Mốc thời gian bắt đầu    : {st.get('timeline_min', 'Chưa có')}")
        print(f"  • Mốc thời gian hiện tại   : {st.get('timeline_max', 'Chưa có')}")
        print(f"  • Ngày tiếp theo sẵn sàng  : {st.get('next_available_date', 'HẾT KHO')} ({st.get('next_day_order_count', 0)} đơn)")
        print(f"  • Số đơn còn lại trong kho : {st.get('unconsumed_orders', 0):>8,} đơn chưa nạp trong orders_raw")
        print("===============================================================================\n")
        return

    # Reset active tables
    if args.reset:
        print("\n⚠️ Đang reset toàn bộ bảng active và batch tracking về 0...")
        reset_active_tables()
        print("✅ Reset thành công! Toàn bộ 99,441 đơn hàng sẵn sàng để nạp mới từ ngày đầu tiên (2016-09-04).")
        print("===============================================================================\n")
        return

    # Continuous / Scheduled chronological streaming mode
    if args.stream or args.interval_minutes is not None:
        if args.interval_minutes is not None:
            wait_seconds = int(args.interval_minutes * 60)
            if args.interval_minutes.is_integer():
                cycle_label = f"{int(args.interval_minutes)} phút"
            else:
                cycle_label = f"{args.interval_minutes} phút ({wait_seconds} giây)"
        else:
            wait_seconds = args.interval
            cycle_label = f"{args.interval} giây"

        num_days = args.days if args.days is not None else 1
        print(f"\n🌊 [TỰ ĐỘNG NẠP ĐỊNH KỲ] Đang bật dòng dữ liệu tuần tự vào PostgreSQL...")
        print(f"   • Chu kỳ      : Mỗi {cycle_label} tự động nạp {num_days} ngày tiếp theo.")
        print(f"   • Trình tự    : Bám sát dòng thời gian thực tế lịch sử Olist.")
        print(f"   • Thao tác    : Bấm Ctrl + C để dừng dòng chảy bất cứ lúc nào.\n")

        wave_idx = 1
        try:
            while True:
                res = feed_chronological(step=args.step, days=num_days, count=args.count, inject_fault=args.inject_fault)
                if res["fed_orders"] == 0:
                    print("\n🎉 Đã nạp hết toàn bộ 99,441 đơn hàng trong kho lịch sử Olist!")
                    break

                now = datetime.now()
                now_str = now.strftime("%H:%M:%S")
                next_time_str = (now + timedelta(seconds=wait_seconds)).strftime("%H:%M:%S")
                fault_msg = " [🚨 ĐÃ TIÊM LỖI QUALITY GATE]" if res["fault_injected"] else ""
                print(f"[{now_str}] Đợt #{wave_idx:<3} | Ngày {res['date_min'][:10]} -> {res['date_max'][:10]} | +{res['fed_orders']:>3} đơn ({res['date_min']} -> {res['date_max']}) | Đợt kế tiếp: {next_time_str}{fault_msg}")

                wave_idx += 1
                time.sleep(wait_seconds)
        except KeyboardInterrupt:
            print("\n\n⏹️ Đã dừng luồng nạp tự động. Dữ liệu mốc thời gian hiện tại đã lưu an toàn tại source_db.\n")
            return

    # Single Chronological Step Mode
    print(f"\n📦 Đang nạp dữ liệu theo trình tự thời gian...")
    res = feed_chronological(
        step=args.step,
        days=args.days,
        count=args.count,
        inject_fault=args.inject_fault
    )

    if res["fed_orders"] == 0:
        print("\n⚠️ Không có đơn hàng mới nào được nạp (Có thể kho orders_raw đã được nạp hết).")
        print("   Dùng lệnh: .\\run_auto\\feed_data.bat --status để kiểm tra.")
        return

    print("\n✅ NẠP DỮ LIỆU THEO THỜI GIAN THÀNH CÔNG!")
    print(f"  • Quy mô nạp                : {res['step_label']}")
    print(f"  • Số đơn hàng thực tế nạp   : {res['fed_orders']} đơn (Đúng số lượng thực tế trong data)")
    print(f"  • Khoảng thời gian phát sinh: {res['date_min']}  --->  {res['date_max']}")
    if res["fault_injected"]:
        print("  • Trạng thái kiểm định      : 🚨 ĐÃ TIÊM LỖI ĐỂ KIỂM THỬ QUALITY GATE")
    else:
        print("  • Trạng thái kiểm định      : 🟢 Dữ liệu hoàn toàn sạch")

    st = get_pipeline_status()
    print("\n📊 TỔNG QUAN ACTIVE TRÊN SOURCE_DB HIỆN TẠI:")
    print(f"  • Tổng số đơn đã kích hoạt : {st.get('active_orders', 0):,} đơn")
    print(f"  • Mốc thời gian hiện tại   : {st.get('timeline_max', 'N/A')}")
    print(f"  • Ngày tiếp theo trong kho : {st.get('next_available_date', 'HẾT KHO')} ({st.get('next_day_order_count', 0)} đơn)")
    print(f"  • Số đơn còn lại trong kho : {st.get('unconsumed_orders', 0):,} đơn")

    print("\n💡 BƯỚC TIẾP THEO:")
    print("  • Kích hoạt chu trình DataOps xử lý:")
    print("      .\\run_auto\\run_bronze.bat")
    print("===============================================================================\n")


if __name__ == "__main__":
    main()
