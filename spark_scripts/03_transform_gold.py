import argparse
import time
from pyspark.sql import SparkSession, Window
from metrics_pusher import collect_delta_storage_stats, push_layer_metrics
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    current_timestamp,
    date_format,
    datediff,
    dayofmonth,
    dayofweek,
    lit,
    max as spark_max,
    month,
    quarter,
    row_number,
    sum as spark_sum,
    to_date,
    when,
    year
)

SILVER_BASE_PATH = "s3a://lakehouse/silver"
GOLD_BASE_PATH = "s3a://lakehouse/gold"


# ==========================================
# SPARK SESSION
# ==========================================
def create_spark_session():
    return (
        SparkSession.builder
        .appName("OlistGoldTransformation")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ==========================================
# COMMON HELPERS
# ==========================================
def read_silver_table(spark, table_name):
    path = f"{SILVER_BASE_PATH}/{table_name}"
    return spark.read.format("delta").load(path)


def write_gold_table(df, table_name):
    target_path = f"{GOLD_BASE_PATH}/{table_name}"
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )
    print(f"[SUCCESS] {table_name} -> {target_path}")


def validate_primary_key(df, table_name, primary_keys):
    if df.isEmpty():
        raise RuntimeError(f"{table_name}: output DataFrame is empty (0 rows)")

    null_condition = None
    for key in primary_keys:
        condition = col(key).isNull()
        null_condition = condition if null_condition is None else null_condition | condition

    null_count = df.filter(null_condition).count()
    duplicate_count = (
        df.groupBy(*primary_keys)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if null_count > 0:
        raise RuntimeError(f"{table_name}: {null_count} rows have NULL primary key")

    if duplicate_count > 0:
        raise RuntimeError(f"{table_name}: {duplicate_count} duplicated primary keys")

    print(f"[CHECK] {table_name}: PK valid, duplicate groups = 0")


# ==========================================
# DIM_CUSTOMERS
# ==========================================
def transform_dim_customers(spark):
    print("\n[START] Gold dim_customers")

    customers = read_silver_table(spark, "customers")

    # Đảm bảo 1 tọa độ tâm / zip code để tránh fan-out
    geolocation = (
        read_silver_table(spark, "geolocation")
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            avg(col("geolocation_lat").cast("double")).alias("customer_lat"),
            avg(col("geolocation_lng").cast("double")).alias("customer_lng")
        )
    )

    df_gold = (
        customers.alias("c")
        .join(
            geolocation.alias("g"),
            col("c.customer_zip_code_prefix") == col("g.geolocation_zip_code_prefix"),
            "left"
        )
        .select(
            col("c.customer_id"),
            col("c.customer_unique_id"),
            col("c.customer_zip_code_prefix"),
            col("c.customer_city"),
            col("c.customer_state"),
            col("g.customer_lat"),
            col("g.customer_lng")
        )
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "dim_customers", ["customer_id"])
        write_gold_table(df_gold, "dim_customers")
    finally:
        df_gold.unpersist()


# ==========================================
# DIM_PRODUCTS
# ==========================================
def transform_dim_products(spark):
    print("\n[START] Gold dim_products")

    products = read_silver_table(spark, "products")

    df_gold = (
        products.select(
            col("product_id"),
            coalesce(col("product_category_name"), lit("unknown")).alias("product_category_name"),
            coalesce(col("product_category_name_english"), lit("unknown")).alias("product_category_name_english"),
            col("product_name_lenght").cast("int").alias("product_name_length"),
            col("product_description_lenght").cast("int").alias("product_description_length"),
            col("product_photos_qty").cast("int"),
            col("product_weight_g").cast("double"),
            col("product_length_cm").cast("double"),
            col("product_height_cm").cast("double"),
            col("product_width_cm").cast("double")
        )
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "dim_products", ["product_id"])
        write_gold_table(df_gold, "dim_products")
    finally:
        df_gold.unpersist()


# ==========================================
# DIM_SELLERS
# ==========================================
def transform_dim_sellers(spark):
    print("\n[START] Gold dim_sellers")

    sellers = read_silver_table(spark, "sellers")

    # Đảm bảo 1 tọa độ tâm / zip code để tránh fan-out
    geolocation = (
        read_silver_table(spark, "geolocation")
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            avg(col("geolocation_lat").cast("double")).alias("seller_lat"),
            avg(col("geolocation_lng").cast("double")).alias("seller_lng")
        )
    )

    df_gold = (
        sellers.alias("s")
        .join(
            geolocation.alias("g"),
            col("s.seller_zip_code_prefix") == col("g.geolocation_zip_code_prefix"),
            "left"
        )
        .select(
            col("s.seller_id"),
            col("s.seller_zip_code_prefix"),
            col("s.seller_city"),
            col("s.seller_state"),
            col("g.seller_lat"),
            col("g.seller_lng")
        )
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "dim_sellers", ["seller_id"])
        write_gold_table(df_gold, "dim_sellers")
    finally:
        df_gold.unpersist()


# ==========================================
# DIM_DATE
# ==========================================
def transform_dim_date(spark):
    print("\n[START] Gold dim_date")

    # 1. Dải ngày từ 2016 đến 2018 khớp giai đoạn giao dịch của bộ dữ liệu Olist (1.096 ngày + 1 dòng Unknown = 1.097 dòng)
    df = spark.sql("""
        SELECT explode(
            sequence(
                to_date('2016-01-01'),
                to_date('2018-12-31'),
                interval 1 day
            )
        ) AS full_date
    """)

    df_dates = (
        df
        .withColumn("date_key", date_format(col("full_date"), "yyyyMMdd").cast("int"))
        .withColumn("year", year(col("full_date")))
        .withColumn("quarter", quarter(col("full_date")))
        .withColumn("month", month(col("full_date")))
        .withColumn("month_name", date_format(col("full_date"), "MMMM"))
        .withColumn("day", dayofmonth(col("full_date")))
        .withColumn("day_of_week", dayofweek(col("full_date")))
        .withColumn("day_name", date_format(col("full_date"), "EEEE"))
        .withColumn("is_weekend", dayofweek(col("full_date")).isin(1, 7))
        .select(
            "date_key",
            "full_date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_of_week",
            "day_name",
            "is_weekend"
        )
    )

    # 2. Dòng mặc định date_key = -1 đại diện cho Unknown/Missing date (Chuẩn Kimball)
    unknown_row = spark.sql("""
        SELECT
            -1 AS date_key,
            to_date('1900-01-01') AS full_date,
            -1 AS year,
            -1 AS quarter,
            -1 AS month,
            'Unknown' AS month_name,
            -1 AS day,
            -1 AS day_of_week,
            'Unknown' AS day_name,
            false AS is_weekend
    """)

    df_gold = (
        df_dates.unionByName(unknown_row)
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "dim_date", ["date_key"])
        write_gold_table(df_gold, "dim_date")
    finally:
        df_gold.unpersist()


# ==========================================
# FACT_ORDERS
# ==========================================
def transform_fact_orders(spark):
    print("\n[START] Gold fact_orders")

    orders = read_silver_table(spark, "orders")
    required_dq_cols = {"_dq_is_verified", "_dq_issues"}
    missing_dq_cols = sorted(required_dq_cols - set(orders.columns))
    if missing_dq_cols:
        raise RuntimeError(
            f"silver/orders is missing required DQ column(s): {missing_dq_cols}. "
            "Please re-run 02_transform_silver.py --table orders."
        )

    payments = read_silver_table(spark, "order_payments")
    reviews = read_silver_table(spark, "order_reviews")

    # 1. Gom nhóm thanh toán: đảm bảo đúng 1 dòng / order_id (decimal(18,2) nhất quán với Silver)
    payments_agg = (
        payments.groupBy("order_id")
        .agg(
            spark_sum(col("payment_value").cast("decimal(18,2)")).alias("total_payment_value"),
            spark_max(col("payment_installments").cast("int")).alias("payment_installments_max")
        )
    )

    # 2. Lọc 1 đánh giá mới nhất cho mỗi đơn hàng
    review_window = (
        Window.partitionBy("order_id")
        .orderBy(
            col("review_answer_timestamp").desc_nulls_last(),
            col("review_creation_date").desc_nulls_last(),
            col("review_id").desc()
        )
    )

    reviews_one_per_order = (
        reviews
        .withColumn("_review_rank", row_number().over(review_window))
        .filter(col("_review_rank") == 1)
        .select("order_id", col("review_score").cast("int"))
    )

    # 3. Join và tính toán các chỉ số giao hàng (Bảo vệ Foreign Key không bị Null)
    df_gold = (
        orders
        .join(payments_agg, on="order_id", how="left")
        .join(reviews_one_per_order, on="order_id", how="left")
        .withColumn(
            "order_purchase_date_key",
            coalesce(
                date_format(to_date(col("order_purchase_timestamp")), "yyyyMMdd").cast("int"),
                lit(-1)
            )
        )
        .withColumn(
            "delivery_actual_duration_days",
            when(
                col("order_delivered_customer_date").isNotNull() & col("order_purchase_timestamp").isNotNull(),
                (col("order_delivered_customer_date").cast("long") - col("order_purchase_timestamp").cast("long")) / 86400.0
            ).otherwise(lit(None).cast("double"))
        )
        .withColumn(
            "delivery_delay_days",
            when(
                col("order_delivered_customer_date").isNotNull() & col("order_estimated_delivery_date").isNotNull(),
                datediff(to_date(col("order_delivered_customer_date")), to_date(col("order_estimated_delivery_date")))
            ).otherwise(lit(None).cast("int"))
        )
        .withColumn(
            "is_delayed",
            when(col("delivery_delay_days").isNull(), lit(None).cast("boolean"))
            .otherwise(col("delivery_delay_days") > 0)
        )
        .withColumn(
            "is_revenue_order",
            ~col("order_status").isin("canceled", "unavailable")
        )
        .select(
            "order_id",
            "customer_id",
            "order_purchase_date_key",
            "order_status",
            "is_revenue_order",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_actual_duration_days",
            "delivery_delay_days",
            "is_delayed",
            "total_payment_value",
            "payment_installments_max",
            "review_score",
            "_dq_is_verified",
            "_dq_issues"
        )
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "fact_orders", ["order_id"])
        write_gold_table(df_gold, "fact_orders")
    finally:
        df_gold.unpersist()


# ==========================================
# FACT_ORDER_ITEMS
# ==========================================
def transform_fact_order_items(spark):
    print("\n[START] Gold fact_order_items")

    items = read_silver_table(spark, "order_items")

    orders = (
        read_silver_table(spark, "orders")
        .select("order_id", "order_purchase_timestamp", "order_status")
        .withColumn(
            "order_purchase_date_key",
            coalesce(
                date_format(to_date(col("order_purchase_timestamp")), "yyyyMMdd").cast("int"),
                lit(-1)
            )
        )
        .withColumn(
            "is_revenue_order",
            ~col("order_status").isin("canceled", "unavailable")
        )
        .select("order_id", "order_purchase_date_key", "order_status", "is_revenue_order")
    )

    df_gold = (
        items
        .join(orders, on="order_id", how="inner")
        .withColumn("price", col("price").cast("decimal(18,2)"))
        .withColumn("freight_value", col("freight_value").cast("decimal(18,2)"))
        .withColumn(
            "total_item_value",
            (
                coalesce(col("price"), lit(0).cast("decimal(18,2)"))
                + coalesce(col("freight_value"), lit(0).cast("decimal(18,2)"))
            ).cast("decimal(18,2)")
        )
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "order_purchase_date_key",
            "order_status",
            "is_revenue_order",
            "shipping_limit_date",
            "price",
            "freight_value",
            "total_item_value"
        )
        .withColumn("_gold_updated_at", current_timestamp())
    )

    df_gold.persist()
    try:
        validate_primary_key(df_gold, "fact_order_items", ["order_id", "order_item_id"])
        write_gold_table(df_gold, "fact_order_items")
    finally:
        df_gold.unpersist()


# ==========================================
# MAIN
# ==========================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Olist Gold Star Schema transformations (Full Refresh)")
    parser.add_argument(
        "--table",
        type=str,
        default="all",
        help="dim_customers, dim_products, dim_sellers, dim_date, fact_orders, fact_order_items or all"
    )

    args = parser.parse_args()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    table_arg = args.table.strip().lower()

    try:
        start_time = time.time()

        if table_arg == "dim_customers":
            transform_dim_customers(spark)
        elif table_arg == "dim_products":
            transform_dim_products(spark)
        elif table_arg == "dim_sellers":
            transform_dim_sellers(spark)
        elif table_arg == "dim_date":
            transform_dim_date(spark)
        elif table_arg == "fact_orders":
            transform_fact_orders(spark)
        elif table_arg == "fact_order_items":
            transform_fact_order_items(spark)
        elif table_arg == "all":
            # Dimensions
            transform_dim_customers(spark)
            transform_dim_products(spark)
            transform_dim_sellers(spark)
            transform_dim_date(spark)

            # Facts
            transform_fact_orders(spark)
            transform_fact_order_items(spark)
        else:
            raise ValueError(f"Unknown table: {args.table}")

        # --- NEW: Collect row counts and push metrics to Pushgateway ---
        elapsed_seconds = time.time() - start_time
        gold_tables = [
            "dim_customers", "dim_products", "dim_sellers",
            "dim_date", "fact_orders", "fact_order_items"
        ] if table_arg == "all" else [table_arg]

        table_counts = {
            t: spark.read.format("delta").load(f"{GOLD_BASE_PATH}/{t}").count()
            for t in gold_tables
        }
        delta_stats = collect_delta_storage_stats(spark, GOLD_BASE_PATH, gold_tables)
        push_layer_metrics("gold", "transform_gold", table_counts, elapsed_seconds, delta_stats=delta_stats)
        # ---------------------------------------------------------------

        print("\n==========================================")
        print("      GOLD TRANSFORMATION COMPLETED")
        print("==========================================")

    except Exception as error:
        print("\n[FAILED] Gold transformation failed.")
        print(error)
        raise

    finally:
        spark.stop()
