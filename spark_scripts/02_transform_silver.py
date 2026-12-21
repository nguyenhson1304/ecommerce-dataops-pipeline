import sys
import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    lpad,
    lower,
    trim,
    regexp_replace,
    current_timestamp,
    when,
    lit,
    array,
    expr,
    concat_ws,
    sum as spark_sum,
    abs as spark_abs,
    size,
)
from delta.tables import DeltaTable
from metrics_pusher import push_layer_metrics, collect_delta_storage_stats

SILVER_BASE_PATH = "s3a://lakehouse/silver"


# ==========================================
# SPARK SESSION
# ==========================================
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("OlistSilverTransformation")
        .getOrCreate()
    )


# ==========================================
# HELPER FUNCTIONS
# ==========================================
def read_bronze_table(spark: SparkSession, table_name: str):
    path = f"s3a://lakehouse/bronze/{table_name}"
    return spark.read.format("delta").load(path)


def prepare_for_silver(df):
    bronze_meta_cols = [
        "_ingested_at",
        "_source_type",
        "_source_origin",
        "_source_file",
        "_batch_id",
    ]
    cols_to_drop = [c for c in bronze_meta_cols if c in df.columns]
    df_clean = df.drop(*cols_to_drop)
    return df_clean.withColumn("_silver_processed_at", current_timestamp())


def upsert_silver_table(spark: SparkSession, df, table_name: str, primary_keys: list):
    target_path = f"{SILVER_BASE_PATH}/{table_name}"
    df_source = df.dropDuplicates(primary_keys)

    if DeltaTable.isDeltaTable(spark, target_path):
        # Allow schema evolution (e.g., adding _dq_is_verified and _dq_issues to silver.orders)
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        target_delta = DeltaTable.forPath(spark, target_path)
        merge_condition = " AND ".join(
            [f"target.{pk} = source.{pk}" for pk in primary_keys]
        )

        target_delta.alias("target").merge(
            df_source.alias("source"),
            merge_condition,
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()
        print(f"---> Upserted (MERGE INTO) into Silver table: {table_name}")
    else:
        (
            df_source.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_path)
        )
        print(f"---> Initialized & Created Silver table: {table_name}")


def add_order_dq_flags(spark: SparkSession, df_orders):
    """
    Audits real Olist business anomalies on silver.orders without dropping rows.
    Adds:
      - _dq_is_verified (boolean): True if no business anomaly codes apply
      - _dq_issues (string): Comma-separated anomaly codes (empty string when clean)
    """
    items_agg = (
        read_bronze_table(spark, "order_items")
        .withColumn("price", col("price").cast("double"))
        .withColumn("freight_value", col("freight_value").cast("double"))
        .groupBy("order_id")
        .agg(spark_sum(col("price") + col("freight_value")).alias("_expected_total"))
    )

    payments_agg = (
        read_bronze_table(spark, "order_payments")
        .withColumn("payment_value", col("payment_value").cast("double"))
        .groupBy("order_id")
        .agg(spark_sum("payment_value").alias("_paid_total"))
    )

    df_joined = (
        df_orders
        .join(items_agg, on="order_id", how="left")
        .join(payments_agg, on="order_id", how="left")
    )

    issues_array = array(
        when(
            col("order_delivered_carrier_date").isNotNull()
            & col("order_approved_at").isNotNull()
            & (col("order_delivered_carrier_date") < col("order_approved_at")),
            lit("CARRIER_BEFORE_APPROVED"),
        ),
        when(
            col("_expected_total").isNotNull()
            & col("_paid_total").isNotNull()
            & (spark_abs(col("_paid_total") - col("_expected_total")) > 0.01),
            lit("PAYMENT_MISMATCH"),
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
            (col("order_status") == "delivered")
            & col("order_delivered_customer_date").isNull(),
            lit("DELIVERED_NO_DATE"),
        ),
        when(
            (col("order_status") == "canceled")
            & col("order_delivered_customer_date").isNotNull(),
            lit("CANCELED_HAS_DELIVERED"),
        ),
    )

    df_flagged = (
        df_joined
        .withColumn("_dq_issues_arr", issues_array)
        .withColumn("_dq_issues_arr", expr("filter(_dq_issues_arr, x -> x is not null)"))
        .withColumn("_dq_is_verified", size(col("_dq_issues_arr")) == 0)
        .withColumn("_dq_issues", concat_ws(",", col("_dq_issues_arr")))
        .drop("_dq_issues_arr", "_expected_total", "_paid_total")
    )

    return df_flagged


# ==========================================
# TRANSFORMATION FUNCTIONS
# ==========================================
def transform_orders(spark):
    print("\n[START] Silver orders")
    df = read_bronze_table(spark, "orders")

    timestamp_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    df_cleaned = df
    for c in timestamp_cols:
        df_cleaned = df_cleaned.withColumn(c, to_timestamp(col(c)))

    df_cleaned = df_cleaned.dropDuplicates(["order_id"])
    df_cleaned = add_order_dq_flags(spark, df_cleaned)
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "orders", primary_keys=["order_id"])


def transform_order_items(spark):
    print("\n[START] Silver order_items")
    df = read_bronze_table(spark, "order_items")

    df_cleaned = (
        df.withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))
        .withColumn("price", col("price").cast("double"))
        .withColumn("freight_value", col("freight_value").cast("double"))
        .dropDuplicates(["order_id", "order_item_id"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(
        spark, df_silver, "order_items", primary_keys=["order_id", "order_item_id"]
    )


def transform_customers(spark):
    print("\n[START] Silver customers")
    df = read_bronze_table(spark, "customers")

    df_cleaned = (
        df.withColumn(
            "customer_zip_code_prefix",
            lpad(col("customer_zip_code_prefix").cast("string"), 5, "0"),
        )
        .withColumn("customer_city", lower(trim(col("customer_city"))))
        .withColumn("customer_state", lower(trim(col("customer_state"))))
        .dropDuplicates(["customer_id"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "customers", primary_keys=["customer_id"])


def transform_geolocation(spark):
    print("\n[START] Silver geolocation")
    df = read_bronze_table(spark, "geolocation")

    df_cleaned = (
        df.dropDuplicates(
            ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"]
        )
        .withColumn(
            "geolocation_zip_code_prefix",
            lpad(col("geolocation_zip_code_prefix").cast("string"), 5, "0"),
        )
        .withColumn("geolocation_city", trim(lower(col("geolocation_city"))))
        .withColumn("geolocation_state", trim(lower(col("geolocation_state"))))
        .dropDuplicates(["geolocation_zip_code_prefix"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(
        spark,
        df_silver,
        "geolocation",
        primary_keys=["geolocation_zip_code_prefix"],
    )


def transform_order_payments(spark):
    print("\n[START] Silver order_payments")
    df = read_bronze_table(spark, "order_payments")

    payment_mapping = {
        "credit_card": "credit card",
        "debit_card": "debit card",
        "not_defined": "not defined",
    }
    df_cleaned = df.replace(payment_mapping, subset=["payment_type"])

    df_orders = (
        spark.read.format("delta")
        .load(f"{SILVER_BASE_PATH}/orders")
        .select("order_id")
    )
    df_cleaned = (
        df_cleaned.join(df_orders, on="order_id", how="left_semi")
        .dropDuplicates(["order_id", "payment_sequential"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(
        spark,
        df_silver,
        "order_payments",
        primary_keys=["order_id", "payment_sequential"],
    )


def transform_order_reviews(spark):
    print("\n[START] Silver order_reviews")
    df = read_bronze_table(spark, "order_reviews")

    df_cleaned = (
        df.dropna(subset=["review_id", "order_id"])
        .dropDuplicates(["review_id", "order_id"])
        .withColumn("review_creation_date", to_timestamp(col("review_creation_date")))
        .withColumn(
            "review_answer_timestamp", to_timestamp(col("review_answer_timestamp"))
        )
        .withColumn("review_score", col("review_score").cast("int"))
        .filter(col("review_score").isNull() | col("review_score").between(1, 5))
        .fillna(
            {"review_comment_title": "No Title", "review_comment_message": "No Message"}
        )
    )

    df_orders = (
        spark.read.format("delta")
        .load(f"{SILVER_BASE_PATH}/orders")
        .select("order_id")
    )
    df_cleaned = df_cleaned.join(df_orders, on="order_id", how="left_semi")

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(
        spark, df_silver, "order_reviews", primary_keys=["review_id", "order_id"]
    )


def transform_category_translation(spark):
    print("\n[START] Silver product_category_translation")
    df = read_bronze_table(spark, "product_category_translation")

    columns_to_clean = ["product_category_name", "product_category_name_english"]
    df_cleaned = df
    for c in columns_to_clean:
        df_cleaned = df_cleaned.withColumn(c, regexp_replace(col(c), "_", " "))

    df_cleaned = df_cleaned.dropDuplicates(["product_category_name"])
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(
        spark,
        df_silver,
        "product_category_translation",
        primary_keys=["product_category_name"],
    )


def transform_products(spark):
    print("\n[START] Silver products")
    df = read_bronze_table(spark, "products")

    df_cleaned = (
        df.fillna({"product_category_name": "unknown"})
        .withColumn(
            "product_category_name",
            regexp_replace(col("product_category_name"), "_", " "),
        )
    )

    df_translation = (
        spark.read.format("delta")
        .load(f"{SILVER_BASE_PATH}/product_category_translation")
        .select("product_category_name", "product_category_name_english")
    )

    df_cleaned = (
        df_cleaned.join(df_translation, on="product_category_name", how="left")
        .fillna({"product_category_name_english": "unknown"})
        .dropDuplicates(["product_id"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "products", primary_keys=["product_id"])


def transform_sellers(spark):
    print("\n[START] Silver sellers")
    df = read_bronze_table(spark, "sellers")

    df_cleaned = (
        df.withColumn(
            "seller_zip_code_prefix",
            lpad(col("seller_zip_code_prefix").cast("string"), 5, "0"),
        )
        .withColumn("seller_city", lower(trim(col("seller_city"))))
        .withColumn("seller_state", lower(trim(col("seller_state"))))
        .dropDuplicates(["seller_id"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "sellers", primary_keys=["seller_id"])


# ==========================================
# MAIN EXECUTION ENTRYPOINT
# ==========================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Silver Layer Transformations")
    parser.add_argument(
        "--table",
        type=str,
        required=True,
        help="Name of table to transform (e.g., 'orders', 'products', 'all')",
    )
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

        elapsed_seconds = time.time() - start_time
        if table_arg == "all":
            silver_tables = [
                "orders",
                "order_items",
                "customers",
                "geolocation",
                "product_category_translation",
                "products",
                "sellers",
                "order_payments",
                "order_reviews",
            ]
        elif table_arg == "translation":
            silver_tables = ["product_category_translation"]
        else:
            silver_tables = [table_arg]

        table_counts = {
            t: spark.read.format("delta").load(f"{SILVER_BASE_PATH}/{t}").count()
            for t in silver_tables
        }
        delta_stats = collect_delta_storage_stats(
            spark, SILVER_BASE_PATH, silver_tables
        )
        push_layer_metrics(
            "silver",
            "transform_silver",
            table_counts,
            elapsed_seconds,
            delta_stats=delta_stats,
        )

        print("\n==========================================")
        print("   SILVER TRANSFORMATION COMPLETED")
        print("==========================================")
    except Exception as error:
        print("\n[FAILED] Silver transformation failed.")
        print(error)
        raise
    finally:
        spark.stop()