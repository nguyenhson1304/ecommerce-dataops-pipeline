import sys
import argparse
import time
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    abs as spark_abs,
    array,
    avg,
    coalesce,
    col,
    current_timestamp,
    expr,
    first,
    lit,
    lower,
    lpad,
    regexp_replace,
    row_number,
    size,
    sum as spark_sum,
    to_timestamp,
    trim,
    when,
)
from delta.tables import DeltaTable
from metrics_pusher import collect_delta_storage_stats, push_layer_metrics

# ==========================================
# SPARK SESSION
# Infrastructure configs (S3, Delta catalog, Master)
# are injected dynamically via spark-submit.
# ==========================================
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("OlistSilverTransformation")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

# ==========================================
# HELPER FUNCTIONS
# ==========================================
def is_delta_table(spark: SparkSession, path: str) -> bool:
    """
    Checks whether path is an initialized Delta table via Hadoop FileSystem.
    Returns False only when path or _delta_log does not exist; S3A/I/O errors propagate.
    """
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    target_path = jvm.org.apache.hadoop.fs.Path(path)
    delta_log_path = jvm.org.apache.hadoop.fs.Path(f"{path.rstrip('/')}/_delta_log")
    fs = target_path.getFileSystem(hconf)
    if not fs.exists(target_path) or not fs.exists(delta_log_path):
        return False
    return DeltaTable.isDeltaTable(spark, path)

def deduplicate_latest(df, primary_keys: list, order_cols: list = None):
    """
    Keeps the latest record per primary key using ordering columns (default: ['_ingested_at']).
    Falls back to dropDuplicates when none of the ordering columns exist in df.
    """
    candidate_cols = ["_ingested_at"] if order_cols is None else order_cols
    active_order_cols = [c for c in candidate_cols if c in df.columns]
    if not active_order_cols:
        return df.dropDuplicates(primary_keys)
    w = Window.partitionBy(*primary_keys).orderBy(
        *[col(c).desc_nulls_last() for c in active_order_cols]
    )
    return (
        df.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

def read_bronze_table(spark: SparkSession, table_name: str):
    """Reads raw Delta Lake table from Bronze layer on MinIO."""
    path = f"s3a://lakehouse/bronze/{table_name}"
    return spark.read.format("delta").load(path)

def prepare_for_silver(df):
    """
    Strips raw Bronze ingestion metadata and appends Silver processing timestamp.
    """
    bronze_meta_cols = ["_ingested_at", "_source_type", "_source_origin", "_source_file", "_batch_id"]
    cols_to_drop = [c for c in bronze_meta_cols if c in df.columns]
    df_clean = df.drop(*cols_to_drop)
    return df_clean.withColumn("_silver_processed_at", current_timestamp())

def upsert_silver_table(spark: SparkSession, df, table_name: str, primary_keys: list):
    """
    Idempotent write into Silver layer via MERGE INTO (Upsert).
    Ensures input source records have non-null, deduplicated primary keys before MERGE.
    """
    target_path = f"s3a://lakehouse/silver/{table_name}"

    # 1. Null Primary Key Guardrail: prevent duplicate NULL-key rows during MERGE INTO
    null_pk_cond = col(primary_keys[0]).isNull()
    for pk in primary_keys[1:]:
        null_pk_cond = null_pk_cond | col(pk).isNull()
    null_pk_count = df.filter(null_pk_cond).count()
    if null_pk_count > 0:
        print(f"[PK GUARD] {table_name}: bỏ qua {null_pk_count} dòng có khóa chính NULL trước khi MERGE")
        df = df.filter(~null_pk_cond)

    # 2. Universal Deduplication Guardrail: guarantee unique PKs in source batch
    df_source = df.dropDuplicates(primary_keys)

    if is_delta_table(spark, target_path):
        target_delta = DeltaTable.forPath(spark, target_path)
        merge_condition = " AND ".join([f"target.{pk} = source.{pk}" for pk in primary_keys])
        
        # Perform MERGE INTO without blind overwrite fallback
        target_delta.alias("target").merge(
            df_source.alias("source"),
            merge_condition
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()
        print(f"---> Upserted (MERGE INTO) into Silver table: {table_name}")
    else:
        df_source.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)
        print(f"---> Initialized & Created Silver table: {table_name}")

# ==========================================
# TRANSFORMATION FUNCTIONS
# ==========================================
def transform_orders(spark):
    print("\n[START] Silver orders")
    df = read_bronze_table(spark, "orders")
    
    timestamp_cols = [
        "order_purchase_timestamp", "order_approved_at", 
        "order_delivered_carrier_date", "order_delivered_customer_date", 
        "order_estimated_delivery_date"
    ]
    df_cleaned = df
    for c in timestamp_cols:
        df_cleaned = df_cleaned.withColumn(c, to_timestamp(col(c)))

    df_cleaned = df_cleaned.withColumn("order_status", lower(trim(col("order_status"))))

    # Deduplicate by primary key keeping latest _ingested_at (before prepare_for_silver)
    df_cleaned = deduplicate_latest(df_cleaned, ["order_id"])

    # Cross-table payment reconciliation from Bronze (exact decimal arithmetic)
    order_items_path = "s3a://lakehouse/bronze/order_items"
    order_payments_path = "s3a://lakehouse/bronze/order_payments"
    if is_delta_table(spark, order_items_path) and is_delta_table(spark, order_payments_path):
        df_items_dedup = deduplicate_latest(
            read_bronze_table(spark, "order_items"),
            ["order_id", "order_item_id"],
        )
        df_items_agg = (
            df_items_dedup
            .withColumn("price", col("price").cast("decimal(18,2)"))
            .withColumn("freight_value", col("freight_value").cast("decimal(18,2)"))
            .groupBy("order_id")
            .agg(
                spark_sum(
                    coalesce(col("price").cast("decimal(18,2)"), lit(0).cast("decimal(18,2)"))
                    + coalesce(col("freight_value").cast("decimal(18,2)"), lit(0).cast("decimal(18,2)"))
                ).alias("_items_total")
            )
        )
        df_pay_dedup = deduplicate_latest(
            read_bronze_table(spark, "order_payments"),
            ["order_id", "payment_sequential"],
        )
        df_pay_agg = (
            df_pay_dedup
            .withColumn("payment_value", col("payment_value").cast("decimal(18,2)"))
            .groupBy("order_id")
            .agg(spark_sum(col("payment_value")).alias("_pay_total"))
        )
        df_cleaned = (
            df_cleaned
            .join(df_items_agg, on="order_id", how="left")
            .join(df_pay_agg, on="order_id", how="left")
        )
    else:
        print("[DQ FLAG] Chưa đủ bronze/order_items hoặc bronze/order_payments -> tạm bỏ qua cờ PAYMENT_MISMATCH")
        df_cleaned = (
            df_cleaned
            .withColumn("_items_total", lit(None).cast("decimal(18,2)"))
            .withColumn("_pay_total", lit(None).cast("decimal(18,2)"))
        )

    # Attach business anomaly flags without dropping rows
    dq_issues_raw = array(
        when(
            (col("order_status") == "delivered") & col("order_delivered_customer_date").isNull(),
            lit("DELIVERED_NO_DATE"),
        ),
        when(
            col("order_delivered_carrier_date").isNotNull()
            & col("order_approved_at").isNotNull()
            & (col("order_delivered_carrier_date") < col("order_approved_at")),
            lit("CARRIER_BEFORE_APPROVED"),
        ),
        when(
            col("order_delivered_carrier_date").isNotNull()
            & col("order_purchase_timestamp").isNotNull()
            & (col("order_delivered_carrier_date") < col("order_purchase_timestamp")),
            lit("CARRIER_BEFORE_PURCHASE"),
        ),
        when(
            col("order_delivered_customer_date").isNotNull()
            & col("order_delivered_carrier_date").isNotNull()
            & (col("order_delivered_customer_date") < col("order_delivered_carrier_date")),
            lit("CUSTOMER_BEFORE_CARRIER"),
        ),
        when(
            (col("order_status") == "canceled") & col("order_delivered_customer_date").isNotNull(),
            lit("CANCELED_HAS_DELIVERED"),
        ),
        # PAYMENT_MISMATCH: dung sai 0.01 BRL (1 centavo do làm tròn split payment/trả góp),
        # tính bằng decimal(18,2) để tránh sai số IEEE-754 float (trên CSV Olist ra chính xác 303 đơn thay vì 381 do float64).
        # Chỉ kiểm tra đơn có mặt ở cả order_items và order_payments (775 đơn chỉ có payment đa số là unavailable/canceled).
        when(
            col("_items_total").isNotNull()
            & col("_pay_total").isNotNull()
            & (spark_abs(col("_pay_total") - col("_items_total")) > lit("0.01").cast("decimal(18,2)")),
            lit("PAYMENT_MISMATCH"),
        ),
    )
    df_cleaned = (
        df_cleaned
        .withColumn("_dq_issues_raw", dq_issues_raw)
        .withColumn("_dq_issues", expr("filter(_dq_issues_raw, x -> x is not null)"))
        .withColumn("_dq_is_verified", size(col("_dq_issues")) == 0)
        .drop("_dq_issues_raw", "_items_total", "_pay_total")
    )
    print("---> Attached DQ flags (_dq_is_verified, _dq_issues) to silver.orders")

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "orders", primary_keys=["order_id"])

def transform_order_items(spark):
    print("\n[START] Silver order_items")
    df = read_bronze_table(spark, "order_items")
    
    df_cleaned = df.withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date"))) \
                   .withColumn("price", col("price").cast("decimal(18,2)")) \
                   .withColumn("freight_value", col("freight_value").cast("decimal(18,2)"))
    
    # Deduplicate by composite primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["order_id", "order_item_id"])
                   
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_items", primary_keys=["order_id", "order_item_id"])

def transform_customers(spark):
    print("\n[START] Silver customers")
    df = read_bronze_table(spark, "customers")
    
    df_cleaned = df.withColumn("customer_zip_code_prefix", lpad(col("customer_zip_code_prefix").cast("string"), 5, "0")) \
                   .withColumn("customer_city", regexp_replace(lower(trim(col("customer_city"))), r"\s+", " ")) \
                   .withColumn("customer_state", lower(trim(col("customer_state"))))
    
    # Deduplicate by primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["customer_id"])
                   
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "customers", primary_keys=["customer_id"])

def transform_geolocation(spark):
    print("\n[START] Silver geolocation")
    df = read_bronze_table(spark, "geolocation")
    
    df_cleaned = df.dropDuplicates(["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"])
    df_cleaned = df_cleaned.withColumn(
        "geolocation_zip_code_prefix", 
        lpad(col("geolocation_zip_code_prefix").cast("string"), 5, "0")
    )
    df_cleaned = (
        df_cleaned
        .withColumn("geolocation_city", regexp_replace(lower(trim(col("geolocation_city"))), r"\s+", " "))
        .withColumn("geolocation_state", trim(lower(col("geolocation_state"))))
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            avg(col("geolocation_lat").cast("double")).alias("geolocation_lat"),
            avg(col("geolocation_lng").cast("double")).alias("geolocation_lng"),
            first(col("geolocation_city"), ignorenulls=True).alias("geolocation_city"),
            first(col("geolocation_state"), ignorenulls=True).alias("geolocation_state"),
        )
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "geolocation", primary_keys=["geolocation_zip_code_prefix"])

def transform_order_payments(spark):
    print("\n[START] Silver order_payments")
    df = read_bronze_table(spark, "order_payments")

    payment_mapping = {
        "credit_card": "credit card",
        "debit_card": "debit card",
        "not_defined": "not defined"
    }
    df_cleaned = df.replace(payment_mapping, subset=["payment_type"])

    df_orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders").select("order_id")
    df_cleaned = df_cleaned.join(df_orders, on="order_id", how="left_semi")

    # Deduplicate by composite primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["order_id", "payment_sequential"])

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_payments", primary_keys=["order_id", "payment_sequential"])

def transform_order_reviews(spark):
    print("\n[START] Silver order_reviews")
    df = read_bronze_table(spark, "order_reviews")

    df_cleaned = (
        df.dropna(subset=["review_id", "order_id"])
        .withColumn("review_creation_date", to_timestamp(col("review_creation_date")))
        .withColumn("review_answer_timestamp", to_timestamp(col("review_answer_timestamp")))
        .withColumn("review_score", col("review_score").cast("int"))
        .fillna({"review_comment_title": "No Title", "review_comment_message": "No Message"})
    )
    df_cleaned = deduplicate_latest(df_cleaned, ["review_id", "order_id"])

    df_orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders").select("order_id")
    df_cleaned = df_cleaned.join(df_orders, on="order_id", how="left_semi")

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_reviews", primary_keys=["review_id", "order_id"])

def transform_category_translation(spark):
    print("\n[START] Silver product_category_translation")
    df = read_bronze_table(spark, "product_category_translation")
    
    columns_to_clean = ["product_category_name", "product_category_name_english"]
    df_cleaned = df
    for c in columns_to_clean:
        df_cleaned = df_cleaned.withColumn(c, regexp_replace(col(c), "_", " "))
        
    # Deduplicate by primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["product_category_name"])
        
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "product_category_translation", primary_keys=["product_category_name"])

def transform_products(spark):
    print("\n[START] Silver products")
    df = read_bronze_table(spark, "products")

    df_cleaned = (
        df.fillna({"product_category_name": "unknown"})
        .withColumn("product_category_name", regexp_replace(col("product_category_name"), "_", " "))
    )

    df_translation = (
        spark.read.format("delta")
        .load("s3a://lakehouse/silver/product_category_translation")
        .select("product_category_name", "product_category_name_english")
    )

    df_cleaned = df_cleaned.join(df_translation, on="product_category_name", how="left")
    df_cleaned = df_cleaned.fillna({"product_category_name_english": "unknown"})

    # Deduplicate by primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["product_id"])

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "products", primary_keys=["product_id"])

def transform_sellers(spark):
    print("\n[START] Silver sellers")
    df = read_bronze_table(spark, "sellers")
    
    df_cleaned = df.withColumn("seller_zip_code_prefix", lpad(col("seller_zip_code_prefix").cast("string"), 5, "0")) \
                   .withColumn("seller_city", regexp_replace(lower(trim(col("seller_city"))), r"\s+", " ")) \
                   .withColumn("seller_state", lower(trim(col("seller_state"))))
                   
    # Deduplicate by primary key keeping latest _ingested_at
    df_cleaned = deduplicate_latest(df_cleaned, ["seller_id"])
                   
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "sellers", primary_keys=["seller_id"])

# ==========================================
# MAIN EXECUTION ENTRYPOINT
# ==========================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Silver Layer Transformations")
    parser.add_argument("--table", type=str, required=True, 
                        help="Name of table to transform (e.g., 'orders', 'products', 'all')")
    args = parser.parse_args()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    table_arg = args.table.lower()

    try:
        start_time = time.time()

        if table_arg == "orders":
            transform_orders(spark)
        elif table_arg == "order_items":
            transform_order_items(spark)
        elif table_arg == "customers":
            transform_customers(spark)
        elif table_arg == "geolocation":
            transform_geolocation(spark)
        elif table_arg == "order_payments":
            transform_order_payments(spark)
        elif table_arg == "order_reviews":
            transform_order_reviews(spark)
        elif table_arg == "products":
            transform_products(spark)
        elif table_arg == "sellers":
            transform_sellers(spark)
        elif table_arg == "translation":
            transform_category_translation(spark)
        elif table_arg == "all":
            # Execution order preserves foreign key dependencies
            transform_orders(spark)
            transform_order_items(spark)
            transform_customers(spark)
            transform_geolocation(spark)
            transform_category_translation(spark)
            transform_products(spark)
            transform_sellers(spark)
            transform_order_payments(spark)
            transform_order_reviews(spark)
        else:
            raise ValueError(f"Unknown table parameter: {args.table}")

        # --- NEW: Collect row counts and push metrics to Pushgateway ---
        elapsed_seconds = time.time() - start_time
        if table_arg == "all":
            silver_tables = [
                "orders", "order_items", "customers", "geolocation",
                "product_category_translation", "products", "sellers",
                "order_payments", "order_reviews"
            ]
        elif table_arg == "translation":
            silver_tables = ["product_category_translation"]
        else:
            silver_tables = [table_arg]

        table_counts = {
            t: spark.read.format("delta").load(f"s3a://lakehouse/silver/{t}").count()
            for t in silver_tables
        }
        delta_stats = collect_delta_storage_stats(spark, "s3a://lakehouse/silver", silver_tables)
        push_layer_metrics("silver", "transform_silver", table_counts, elapsed_seconds, delta_stats=delta_stats)
        # ---------------------------------------------------------------

        print("\n==========================================")
        print("   SILVER TRANSFORMATION COMPLETED")
        print("==========================================")
    except Exception as error:
        print("\n[FAILED] Silver transformation failed.")
        print(error)
        raise
    finally:
        spark.stop()