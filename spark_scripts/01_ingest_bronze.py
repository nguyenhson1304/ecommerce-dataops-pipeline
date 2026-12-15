import os
import sys
import time
import argparse
from datetime import datetime

# Import at top of 01_ingest_bronze.py
from metrics_pusher import push_bronze_metrics
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, col, max as spark_max
from pyspark.storagelevel import StorageLevel

try:
    from delta.tables import DeltaTable
except ImportError:
    DeltaTable = None

# =========================================================
# SOURCE CONFIG
# =========================================================

JDBC_URL = os.getenv("SOURCE_DB_JDBC_URL", "jdbc:postgresql://source_db:5432/olist_db")
JDBC_USER = os.getenv("SOURCE_DB_USER", "admin")
JDBC_PASSWORD = os.getenv("SOURCE_DB_PASSWORD", "password123")

BRONZE_BASE_PATH = "s3a://lakehouse/bronze"

ALL_TABLES = [
    "customers",
    "geolocation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "product_category_translation"
]

STATIC_TABLES = {"geolocation", "product_category_translation"}

# Định nghĩa Khóa chính (Primary Key / Composite Key) phục vụ khử trùng lặp Idempotent
TABLE_PRIMARY_KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
}

# =========================================================
# SPARK SESSION
# =========================================================

def get_spark_session():
    return (
        SparkSession.builder
        .appName("OlistBronzeIngestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .getOrCreate()
    )


# =========================================================
# DELTA & WATERMARK HELPERS
# =========================================================

def is_delta_table(spark, path):
    """Kiểm tra an toàn xem đường dẫn đã là Delta Table hợp lệ chưa."""
    try:
        if DeltaTable is not None:
            return DeltaTable.isDeltaTable(spark, path)
        return False
    except Exception:
        return False


def get_table_count(spark, path):
    """Đếm số dòng hiện tại của Delta Table nếu đã tồn tại, ngược lại trả về 0."""
    if is_delta_table(spark, path):
        try:
            return spark.read.format("delta").load(path).count()
        except Exception:
            return 0
    return 0


def get_last_watermark(spark):
    """
    Truy vấn mốc order_purchase_timestamp mới nhất đã nạp trong Bronze orders.
    Nếu bảng chưa tồn tại hoặc rỗng, trả về None (kích hoạt nạp khởi tạo toàn bộ).
    """
    orders_path = f"{BRONZE_BASE_PATH}/orders"
    if not is_delta_table(spark, orders_path):
        return None
    try:
        df_orders = spark.read.format("delta").load(orders_path)
        if df_orders.isEmpty():
            return None
        max_val = df_orders.select(spark_max("order_purchase_timestamp")).collect()[0][0]
        if max_val is not None:
            if hasattr(max_val, "strftime"):
                return max_val.strftime("%Y-%m-%d %H:%M:%S")
            return str(max_val)
        return None
    except Exception as e:
        print(f"ℹ️ [WATERMARK] Ghi chú kiểm tra watermark ({e}), mặc định nạp toàn phần.")
        return None


# =========================================================
# POSTGRESQL PUSHDOWN QUERY BUILDER
# =========================================================

def build_postgres_query(table_name, last_watermark=None):
    """
    Xây dựng câu SQL pushdown tối ưu xuống PostgreSQL:
    - Nếu last_watermark là None: Kéo toàn bộ bảng (Initial Load).
    - Nếu last_watermark có giá trị: Chỉ lọc đúng phần dữ liệu mới phát sinh sau watermark.
    """
    if last_watermark is None:
        return f"public.{table_name}"

    # 1. Bảng giao dịch gốc điều phối dòng chảy: orders
    if table_name == "orders":
        return f"(SELECT * FROM public.orders WHERE order_purchase_timestamp > '{last_watermark}') AS src_orders"

    # 2. Các bảng chi tiết giao dịch liên kết trực tiếp qua order_id
    if table_name in ("order_items", "order_payments", "order_reviews"):
        return (
            f"(SELECT * FROM public.{table_name} "
            f"WHERE order_id IN ("
            f"    SELECT order_id FROM public.orders "
            f"    WHERE order_purchase_timestamp > '{last_watermark}'"
            f")) AS src_{table_name}"
        )

    # 3. Bảng Master Data: customers (Mỗi đơn hàng Olist gắn với 1 customer_id)
    if table_name == "customers":
        return (
            f"(SELECT DISTINCT c.* FROM public.customers c "
            f"JOIN public.orders o ON c.customer_id = o.customer_id "
            f"WHERE o.order_purchase_timestamp > '{last_watermark}') AS src_customers"
        )

    # 4. Bảng Master Data: products (Nối qua order_items của các đơn hàng mới)
    if table_name == "products":
        return (
            f"(SELECT DISTINCT p.* FROM public.products p "
            f"JOIN public.order_items oi ON p.product_id = oi.product_id "
            f"JOIN public.orders o ON oi.order_id = o.order_id "
            f"WHERE o.order_purchase_timestamp > '{last_watermark}') AS src_products"
        )

    # 5. Bảng Master Data: sellers (Nối qua order_items của các đơn hàng mới)
    if table_name == "sellers":
        return (
            f"(SELECT DISTINCT s.* FROM public.sellers s "
            f"JOIN public.order_items oi ON s.seller_id = oi.seller_id "
            f"JOIN public.orders o ON oi.order_id = o.order_id "
            f"WHERE o.order_purchase_timestamp > '{last_watermark}') AS src_sellers"
        )

    # 6. Bảng tham chiếu tĩnh: Mặc định đọc nguyên bảng
    return f"public.{table_name}"


def read_postgres_table(spark, table_name, last_watermark=None):
    """Đọc dữ liệu từ PostgreSQL qua JDBC với pushdown query và fetchsize tối ưu."""
    dbtable = build_postgres_query(table_name, last_watermark)
    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", dbtable)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "20000")
        .load()
    )


# =========================================================
# ADD BRONZE METADATA (AUDIT LINEAGE)
# =========================================================

def add_bronze_metadata(df, table_name):
    """
    Gắn siêu dữ liệu kỹ thuật chuẩn công nghiệp cho tầng Bronze:
    - _ingested_at: Thời điểm chính xác bản ghi hạ cánh vào Lakehouse.
    - _source_origin: Đường dẫn nguồn phát sinh dữ liệu.
    (Đã loại bỏ cột _batch_id số nguyên thủ công).
    """
    source_origin = f"postgresql://source_db:5432/olist_db/public/{table_name}"
    return (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_origin", lit(source_origin))
    )


# =========================================================
# WRITE BRONZE DELTA (APPEND-ONLY)
# =========================================================

def write_bronze_table(spark, df, table_name):
    """
    Ghi dữ liệu vào Delta Lake MinIO theo chuẩn Append-Only:
    - Nếu bảng đã tồn tại: Append nối tiếp dữ liệu mới vào cuối bảng.
    - Nếu bảng chưa tồn tại: Khởi tạo bảng ban đầu.
    """
    target_path = f"{BRONZE_BASE_PATH}/{table_name}"

    if is_delta_table(spark, target_path):
        (
            df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(target_path)
        )
    else:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_path)
        )

    return target_path


# =========================================================
# CORE INGESTION CYCLE
# =========================================================

def execute_ingestion_cycle(spark, selected_tables=None):
    """
    Thực thi 1 chu kỳ đồng bộ dữ liệu từ PostgreSQL lên Bronze Delta Lake:
    1. Kiểm tra Watermark từ Bronze orders.
    2. Nếu không có dữ liệu mới -> Dừng an toàn (Skip).
    3. Nếu có dữ liệu mới -> Nạp và bảo toàn số dòng tuyệt đối.
    """
    tables_to_ingest = selected_tables if selected_tables else ALL_TABLES
    last_watermark = get_last_watermark(spark)

    cycle_start = time.time()

    print("\n=======================================================")
    print("      OLIST POSTGRESQL -> BRONZE DELTA INGESTION")
    if last_watermark:
        print(f" Mốc Watermark hiện tại : {last_watermark}")
    else:
        print(" Mốc Watermark hiện tại : Chưa có (Nạp khởi tạo ban đầu)")
    print("=======================================================")

    # 1. CHANGE DATA GATEKEEPER: Kiểm tra xem có đơn hàng mới nào không
    if last_watermark is not None and "orders" in tables_to_ingest:
        test_orders = read_postgres_table(spark, "orders", last_watermark)
        new_orders_count = test_orders.count()
        if new_orders_count == 0:
            print("\n🟢 [CHANGE GATEKEEPER] Dữ liệu Bronze đã hoàn toàn đồng bộ với PostgreSQL.")
            print(f"   Không có đơn hàng mới nào phát sinh sau mốc: {last_watermark}")
            print("   Tự động dừng chu trình để tiết kiệm tài nguyên I/O và dung lượng ổ cứng.")
            synced_results = [
                {"table": t, "source_rows": 0, "bronze_total": get_table_count(spark, f"{BRONZE_BASE_PATH}/{t}")}
                for t in tables_to_ingest
            ]
            push_bronze_metrics(synced_results, duration_seconds=time.time() - cycle_start)
            return {"synced": True, "new_records": 0}

    results = []
    total_new_rows = 0

    for table_name in tables_to_ingest:
        target_path = f"{BRONZE_BASE_PATH}/{table_name}"

        # 2. KHÓA BẢNG TĨNH: Chỉ nạp 1 lần duy nhất lúc khởi tạo hệ thống
        if table_name in STATIC_TABLES:
            if is_delta_table(spark, target_path):
                existing_count = get_table_count(spark, target_path)
                if existing_count > 0:
                    print(f"\n[SKIP] Bảng tĩnh tham chiếu '{table_name}' đã nạp đủ ({existing_count:,} dòng). Bỏ qua.")
                    results.append({
                        "table": table_name,
                        "source_rows": 0,
                        "bronze_total": existing_count,
                        "status": "SKIPPED"
                    })
                    continue

        print(f"\n[START] Đồng bộ bảng: {table_name}")

        # 3. Đọc dữ liệu mới từ PostgreSQL
        source_df = read_postgres_table(spark, table_name, last_watermark)

        # 3.1. KHỬ TRÙNG LẶP TOÀN DIỆN (Idempotent Ingestion Protection)
        # Chỉ nạp các bản ghi có khóa chính chưa từng xuất hiện trong Bronze Delta Lake
        if is_delta_table(spark, target_path) and table_name in TABLE_PRIMARY_KEYS:
            pk_cols = TABLE_PRIMARY_KEYS[table_name]
            existing_keys = spark.read.format("delta").load(target_path).select(pk_cols).distinct()
            source_df = source_df.join(existing_keys, on=pk_cols, how="left_anti")

        # Gắn metadata
        bronze_df = add_bronze_metadata(source_df, table_name)

        # 4. CHỐNG BẪY LAZY EVALUATION: Persist vào bộ nhớ để quét Postgres đúng 1 lần duy nhất
        bronze_df = bronze_df.persist(StorageLevel.MEMORY_AND_DISK)

        try:
            source_count = bronze_df.count()
            print(f"[SOURCE] {table_name}: Phát hiện {source_count:,} dòng mới")

            if source_count == 0:
                print(f"[EMPTY] {table_name}: Không có bản ghi mới trong đợt này. Bỏ qua ghi.")
                bronze_df.unpersist()
                results.append({
                    "table": table_name,
                    "source_rows": 0,
                    "bronze_total": get_table_count(spark, target_path),
                    "status": "UP_TO_DATE"
                })
                continue

            # Lấy số dòng của bảng Bronze trước khi ghi
            before_count = get_table_count(spark, target_path)

            # Ghi nối tiếp (Append-Only) vào Bronze Delta Lake
            write_bronze_table(spark, bronze_df, table_name)

            # Lấy số dòng của bảng Bronze sau khi ghi
            after_count = get_table_count(spark, target_path)

            # 5. ĐỐI SOÁT BẢO TOÀN SỐ DÒNG: Delta ghi nhận đúng bằng số nguồn phát sinh
            delta_added = after_count - before_count
            if delta_added != source_count:
                raise RuntimeError(
                    f"LỖI ĐỐI SOÁT SỐ DÒNG tại bảng '{table_name}': "
                    f"Nguồn phát sinh={source_count}, Delta ghi nhận={delta_added} "
                    f"(Trước={before_count}, Sau={after_count})"
                )

            total_new_rows += source_count
            results.append({
                "table": table_name,
                "source_rows": source_count,
                "bronze_total": after_count,
                "status": "APPENDED"
            })

            print(f"[SUCCESS] {table_name}: Đã ghi nhận +{source_count:,} dòng mới (Tổng Bronze: {after_count:,} dòng)")

        finally:
            bronze_df.unpersist()

    print("\n=======================================================")
    print("             TỔNG KẾT ĐỒNG BỘ TẦNG BRONZE")
    print("=======================================================")
    for res in results:
        status_label = f"[{res['status']}]"
        print(f" {status_label:<12} {res['table']:<30} +{res['source_rows']:>8,} mới -> Tổng: {res['bronze_total']:>8,}")
    print("=======================================================")
    print(f" Hoàn thành: Đồng bộ thành công {len(results)}/{len(tables_to_ingest)} bảng.")
    print(f" Tổng số bản ghi mới nạp vào Lakehouse: {total_new_rows:,} dòng.")
    print("=======================================================\n")

    push_bronze_metrics(results, duration_seconds=time.time() - cycle_start)


# =========================================================
# ENTRY POINT
# =========================================================

def run_bronze_ingestion(selected_tables=None, continuous=False, interval=5):
    """
    Điều phối luồng nạp Bronze:
    - Mặc định: Chạy đồng bộ 1 lần rồi kết thúc.
    - Continuous (--continuous): Chạy lặp liên tục mỗi N giây để bắt nhịp với Feeder streaming.
    """
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        if continuous:
            print(f"🌊 [CONTINUOUS MODE] Kích hoạt chế độ đồng bộ liên tục (Chu kỳ kiểm tra mỗi {interval}s).")
            print("   Bấm Ctrl + C để dừng pipeline an toàn bất cứ lúc nào.\n")
            wave = 1
            while True:
                now_str = datetime.now().strftime("%H:%M:%S")
                print(f"\n--- [Chu kỳ #{wave} lúc {now_str}] ---")
                execute_ingestion_cycle(spark, selected_tables)
                wave += 1
                time.sleep(interval)
        else:
            execute_ingestion_cycle(spark, selected_tables)

    except KeyboardInterrupt:
        print("\n⏹️ [STOP] Đã dừng chu trình nạp liên tục theo yêu cầu người dùng.")
    except Exception as error:
        print(f"\n❌ [FAILED] Đồng bộ tầng Bronze thất bại: {error}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Olist PostgreSQL -> Bronze Delta Lake Ingestion")
    parser.add_argument("--table", type=str, default="all",
                        help="Tên bảng cần nạp hoặc 'all' (mặc định: all)")
    parser.add_argument("--continuous", action="store_true",
                        help="Kích hoạt chế độ đồng bộ liên tục theo thời gian thực")
    parser.add_argument("--interval", type=int, default=5,
                        help="Khoảng thời gian nghỉ (giây) giữa các lần kiểm tra khi chạy continuous (mặc định: 5s)")
    args = parser.parse_args()

    table_choice = args.table.strip().lower()
    if table_choice == "all":
        chosen_tables = ALL_TABLES
    else:
        if table_choice not in ALL_TABLES:
            raise ValueError(f"Bảng không hợp lệ: '{table_choice}'. Phải thuộc: {ALL_TABLES} hoặc 'all'")
        chosen_tables = [table_choice]

    run_bronze_ingestion(
        selected_tables=chosen_tables,
        continuous=args.continuous,
        interval=args.interval
    )
