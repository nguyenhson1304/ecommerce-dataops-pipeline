import os
import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, col
try:
    from delta.tables import DeltaTable
except ImportError:
    DeltaTable = None

# =========================================================
# SOURCE CONFIG
# =========================================================

JDBC_URL = "jdbc:postgresql://source_db:5432/olist_db"
JDBC_USER = "admin"
JDBC_PASSWORD = "password123"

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

# =========================================================
# SPARK SESSION
# Spark/Delta/MinIO configuration is provided by
# infrastructure / spark-submit configuration.
# =========================================================

def get_spark_session():
    return (
        SparkSession.builder
        .appName("OlistBronzeIngestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


# =========================================================
# READ POSTGRESQL
# =========================================================

def read_postgres_table(spark, table_name, batch_id=None):
    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"public.{table_name}")
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )
    # If source table has batch tracking column, filter by batch_id
    if batch_id is not None:
        if "batch_id" in df.columns:
            df = df.filter(col("batch_id") == int(batch_id))
        elif "_batch_id" in df.columns:
            df = df.filter(col("_batch_id") == int(batch_id))

    return df


# =========================================================
# ADD BRONZE METADATA
# =========================================================

def add_bronze_metadata(df, table_name, batch_id=None):
    source_origin = (
        f"postgresql://source_db:5432/"
        f"olist_db/public/{table_name}"
    )

    b_id = int(batch_id) if batch_id is not None else 1

    return (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_origin", lit(source_origin))
        .withColumn("_batch_id", lit(b_id).cast("int"))
    )


# =========================================================
# WRITE BRONZE DELTA
# =========================================================

def is_delta_table(spark, path):
    try:
        return DeltaTable.isDeltaTable(spark, path)
    except Exception:
        return False

def write_bronze_table(spark, df, table_name, batch_id=None):
    target_path = f"{BRONZE_BASE_PATH}/{table_name}"

    if batch_id is not None and is_delta_table(spark, target_path):
        # Target table already exists; ensure idempotent ingestion by cleaning previous records for this batch
        try:
            target_delta = DeltaTable.forPath(spark, target_path)
            target_delta.delete(f"_batch_id = {int(batch_id)}")
            print(f"🧹 Cleaned existing batch {batch_id} records in Bronze {table_name}")
        except Exception as e:
            print(f"ℹ️ Delta delete note for {table_name}: {e}")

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
# MAIN PIPELINE
# =========================================================


def resolve_batch_id(spark, explicit_batch_id=None):
    """
    Tự động xác định Batch ID một cách thông minh:
    1. Nếu người dùng truyền --batch-id N -> sử dụng đúng N.
    2. Nếu người dùng không truyền (không biết batch nào):
       - Tự động kiểm tra PostgreSQL ingestion_batches để lấy batch mới nhất vừa nạp.
       - Hoặc kiểm tra Bronze orders để tự động tăng batch (max(_batch_id) + 1).
       - Mặc định là Batch 1 nếu là lần nạp đầu tiên.
    """
    if explicit_batch_id is not None:
        print(f"🎯 [BATCH ID] Sử dụng Batch ID được chỉ định thủ công: {explicit_batch_id}")
        return int(explicit_batch_id)

    # 1. Thử đọc max batch từ bảng ingestion_batches trong PostgreSQL
    try:
        batches_df = read_postgres_table(spark, "ingestion_batches")
        if "batch_id" in batches_df.columns:
            max_pg = batches_df.selectExpr("max(batch_id)").collect()[0][0]
            if max_pg is not None:
                print(f"ℹ️ [AUTO-BATCH] Tự động phát hiện đợt nạp gần nhất từ PostgreSQL: Batch {max_pg}")
                return int(max_pg)
    except Exception:
        pass

    # 2. Thử đọc max batch từ tầng Bronze orders
    orders_path = f"{BRONZE_BASE_PATH}/orders"
    if is_delta_table(spark, orders_path):
        try:
            max_bronze = spark.read.format("delta").load(orders_path).selectExpr("max(_batch_id)").collect()[0][0]
            if max_bronze is not None:
                next_batch = int(max_bronze) + 1
                print(f"ℹ️ [AUTO-BATCH] Tầng Bronze đã có đến Batch {max_bronze}. Tự động tăng lên: Batch {next_batch}")
                return next_batch
        except Exception:
            pass

    print("ℹ️ [AUTO-BATCH] Khởi tạo đợt nạp đầu tiên: Batch 1")
    return 1

def run_bronze_ingestion(batch_id=None, selected_tables=None):
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    effective_batch_id = resolve_batch_id(spark, batch_id)
    tables_to_ingest = selected_tables if selected_tables else ALL_TABLES

    print("\n==========================================")
    print(" OLIST POSTGRESQL -> BRONZE INGESTION")
    print(f" Target Batch ID: {effective_batch_id}")
    print("==========================================")

    results = []

    STATIC_TABLES = {"geolocation", "product_category_translation"}

    try:
        for table_name in tables_to_ingest:
            # Static reference tables are ingested once only
            if table_name in STATIC_TABLES and (selected_tables is None or len(selected_tables) > 1):
                target_path = f"{BRONZE_BASE_PATH}/{table_name}"
                if is_delta_table(spark, target_path):
                    try:
                        existing_count = spark.read.format("delta").load(target_path).count()
                        if existing_count > 0:
                            print(f"\n[SKIP] Static reference table '{table_name}' already ingested ({existing_count} rows). Skipping.")
                            results.append({
                                "table": table_name,
                                "source_rows": existing_count,
                                "bronze_rows": existing_count,
                                "path": target_path,
                                "status": "SKIPPED"
                            })
                            continue
                    except Exception as e:
                        print(f"ℹ️ Delta inspection note for {table_name}: {e}")

            print(f"\n[START] {table_name}")

            # PostgreSQL -> Spark
            source_df = read_postgres_table(
                spark,
                table_name,
                batch_id=effective_batch_id
            )

            source_count = source_df.count()

            print(
                f"[SOURCE] {table_name}: "
                f"{source_count} rows"
            )

            # Add required Bronze metadata including _batch_id
            bronze_df = add_bronze_metadata(
                source_df,
                table_name,
                batch_id=effective_batch_id
            )

            # Spark -> Delta -> MinIO
            target_path = write_bronze_table(
                spark,
                bronze_df,
                table_name,
                batch_id=effective_batch_id
            )

            # Verify data written to Bronze for this batch
            if effective_batch_id is not None:
                bronze_count = (
                    spark.read
                    .format("delta")
                    .load(target_path)
                    .filter(col("_batch_id") == int(effective_batch_id))
                    .count()
                )
            else:
                bronze_count = (
                    spark.read
                    .format("delta")
                    .load(target_path)
                    .count()
                )

            if source_count != bronze_count:
                raise RuntimeError(
                    f"Row count mismatch for {table_name}: "
                    f"source={source_count}, "
                    f"bronze={bronze_count}"
                )

            results.append(
                {
                    "table": table_name,
                    "source_rows": source_count,
                    "bronze_rows": bronze_count,
                    "path": target_path
                }
            )

            print(
                f"[SUCCESS] {table_name}: "
                f"{bronze_count} rows in Bronze"
            )

        print("\n==========================================")
        print(" BRONZE INGESTION SUMMARY")
        print("==========================================")

        for result in results:
            print(
                f"{result['table']:<30}"
                f"{result['source_rows']:>10} rows"
                f" -> {result['path']}"
            )

        print(
            f"\nCompleted: "
            f"{len(results)}/{len(tables_to_ingest)} tables"
        )

        print("Bronze ingestion completed successfully.")

    except Exception as error:
        print("\n[FAILED] Bronze ingestion failed.")
        print(error)
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Olist PostgreSQL -> Bronze Ingestion")
    parser.add_argument("--batch-id", type=int, default=None, help="Batch ID for incremental ingestion (e.g. 1)")
    parser.add_argument("--table", type=str, default="all", help="Table name to ingest or 'all' (default: all)")
    args = parser.parse_args()

    env_table = os.getenv("BRONZE_TABLE")
    table_choice = args.table.strip().lower()

    if table_choice == "all" and env_table:
        table_choice = env_table.strip().lower()

    if table_choice == "all":
        chosen_tables = ALL_TABLES
    else:
        if table_choice not in ALL_TABLES:
            raise ValueError(f"Unknown table: {table_choice}. Must be one of {ALL_TABLES} or 'all'")
        chosen_tables = [table_choice]

    run_bronze_ingestion(batch_id=args.batch_id, selected_tables=chosen_tables)