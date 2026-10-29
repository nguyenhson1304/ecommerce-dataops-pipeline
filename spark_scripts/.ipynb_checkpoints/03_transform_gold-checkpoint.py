import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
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
        .getOrCreate()
    )


# ==========================================
# COMMON HELPERS
# ==========================================
def read_silver_table(spark, table_name):
    path = f"{SILVER_BASE_PATH}/{table_name}"

    return (
        spark.read
        .format("delta")
        .load(path)
    )


def write_gold_table(df, table_name):
    target_path = f"{GOLD_BASE_PATH}/{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    print(
        f"[SUCCESS] {table_name} "
        f"-> {target_path}"
    )


def validate_primary_key(
    df,
    table_name,
    primary_keys
):
    null_condition = None

    for key in primary_keys:
        condition = col(key).isNull()

        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    null_count = (
        df.filter(null_condition)
        .count()
    )

    duplicate_count = (
        df.groupBy(*primary_keys)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if null_count > 0:
        raise RuntimeError(
            f"{table_name}: "
            f"{null_count} rows have NULL primary key"
        )

    if duplicate_count > 0:
        raise RuntimeError(
            f"{table_name}: "
            f"{duplicate_count} duplicated primary keys"
        )

    print(
        f"[CHECK] {table_name}: "
        f"PK valid, duplicate groups = 0"
    )


# ==========================================
# DIM_CUSTOMERS
# ==========================================
def transform_dim_customers(spark):
    print("\n[START] Gold dim_customers")

    customers = read_silver_table(
        spark,
        "customers"
    )

    geolocation = (
        read_silver_table(
            spark,
            "geolocation"
        )
        .select(
            col(
                "geolocation_zip_code_prefix"
            ).alias(
                "geo_zip_code_prefix"
            ),

            col(
                "geolocation_lat"
            ).cast(
                "double"
            ).alias(
                "customer_lat"
            ),

            col(
                "geolocation_lng"
            ).cast(
                "double"
            ).alias(
                "customer_lng"
            )
        )
    )

    df_gold = (
        customers.alias("c")
        .join(
            geolocation.alias("g"),
            col(
                "c.customer_zip_code_prefix"
            )
            ==
            col(
                "g.geo_zip_code_prefix"
            ),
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
        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "dim_customers",
        ["customer_id"]
    )

    write_gold_table(
        df_gold,
        "dim_customers"
    )


# ==========================================
# DIM_PRODUCTS
# ==========================================
def transform_dim_products(spark):
    print("\n[START] Gold dim_products")

    products = read_silver_table(
        spark,
        "products"
    )

    df_gold = (
        products
        .select(
            col("product_id"),

            col(
                "product_category_name"
            ),

            col(
                "product_category_name_english"
            ),

            col(
                "product_name_lenght"
            )
            .cast("int")
            .alias(
                "product_name_length"
            ),

            col(
                "product_description_lenght"
            )
            .cast("int")
            .alias(
                "product_description_length"
            ),

            col(
                "product_photos_qty"
            ).cast("int"),

            col(
                "product_weight_g"
            ).cast("double"),

            col(
                "product_length_cm"
            ).cast("double"),

            col(
                "product_height_cm"
            ).cast("double"),

            col(
                "product_width_cm"
            ).cast("double")
        )
        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "dim_products",
        ["product_id"]
    )

    write_gold_table(
        df_gold,
        "dim_products"
    )


# ==========================================
# DIM_SELLERS
# ==========================================
def transform_dim_sellers(spark):
    print("\n[START] Gold dim_sellers")

    sellers = read_silver_table(
        spark,
        "sellers"
    )

    geolocation = (
        read_silver_table(
            spark,
            "geolocation"
        )
        .select(
            col(
                "geolocation_zip_code_prefix"
            ).alias(
                "geo_zip_code_prefix"
            ),

            col(
                "geolocation_lat"
            ).cast(
                "double"
            ).alias(
                "seller_lat"
            ),

            col(
                "geolocation_lng"
            ).cast(
                "double"
            ).alias(
                "seller_lng"
            )
        )
    )

    df_gold = (
        sellers.alias("s")
        .join(
            geolocation.alias("g"),
            col(
                "s.seller_zip_code_prefix"
            )
            ==
            col(
                "g.geo_zip_code_prefix"
            ),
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
        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "dim_sellers",
        ["seller_id"]
    )

    write_gold_table(
        df_gold,
        "dim_sellers"
    )


# ==========================================
# DIM_DATE
# ==========================================
def transform_dim_date(spark):
    print("\n[START] Gold dim_date")

    df = spark.sql("""
        SELECT explode(
            sequence(
                to_date('2016-01-01'),
                to_date('2018-12-31'),
                interval 1 day
            )
        ) AS full_date
    """)

    df_gold = (
        df
        .withColumn(
            "date_key",
            date_format(
                col("full_date"),
                "yyyyMMdd"
            ).cast("int")
        )
        .withColumn(
            "year",
            year(
                col("full_date")
            )
        )
        .withColumn(
            "quarter",
            quarter(
                col("full_date")
            )
        )
        .withColumn(
            "month",
            month(
                col("full_date")
            )
        )
        .withColumn(
            "month_name",
            date_format(
                col("full_date"),
                "MMMM"
            )
        )
        .withColumn(
            "day",
            dayofmonth(
                col("full_date")
            )
        )
        .withColumn(
            "day_of_week",
            dayofweek(
                col("full_date")
            )
        )
        .withColumn(
            "day_name",
            date_format(
                col("full_date"),
                "EEEE"
            )
        )
        .withColumn(
            "is_weekend",
            dayofweek(
                col("full_date")
            ).isin(1, 7)
        )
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
        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "dim_date",
        ["date_key"]
    )

    write_gold_table(
        df_gold,
        "dim_date"
    )


# ==========================================
# FACT_ORDERS
# ==========================================
def transform_fact_orders(spark):
    print("\n[START] Gold fact_orders")

    orders = read_silver_table(
        spark,
        "orders"
    )

    payments = read_silver_table(
        spark,
        "order_payments"
    )

    reviews = read_silver_table(
        spark,
        "order_reviews"
    )

    # --------------------------------------
    # Aggregate payments
    # Grain: 1 row / order_id
    # --------------------------------------
    payments_agg = (
        payments
        .groupBy(
            "order_id"
        )
        .agg(
            spark_sum(
                col(
                    "payment_value"
                ).cast("double")
            ).alias(
                "total_payment_value"
            ),

            spark_max(
                col(
                    "payment_installments"
                ).cast("int")
            ).alias(
                "payment_installments_max"
            )
        )
    )

    # --------------------------------------
    # One review per order
    # Keep latest review
    # --------------------------------------
    review_window = (
        Window
        .partitionBy(
            "order_id"
        )
        .orderBy(
            col(
                "review_answer_timestamp"
            ).desc_nulls_last(),

            col(
                "review_creation_date"
            ).desc_nulls_last(),

            col(
                "review_id"
            ).desc()
        )
    )

    reviews_one_per_order = (
        reviews
        .withColumn(
            "_review_rank",
            row_number().over(
                review_window
            )
        )
        .filter(
            col("_review_rank") == 1
        )
        .select(
            "order_id",

            col(
                "review_score"
            ).cast("int")
        )
    )

    df_gold = (
        orders
        .join(
            payments_agg,
            on="order_id",
            how="left"
        )
        .join(
            reviews_one_per_order,
            on="order_id",
            how="left"
        )

        # ----------------------------------
        # Date FK
        # ----------------------------------
        .withColumn(
            "order_purchase_date_key",
            date_format(
                to_date(
                    col(
                        "order_purchase_timestamp"
                    )
                ),
                "yyyyMMdd"
            ).cast("int")
        )

        # ----------------------------------
        # Actual delivery duration
        # Fractional days
        # ----------------------------------
        .withColumn(
            "delivery_actual_duration_days",
            (
                col(
                    "order_delivered_customer_date"
                ).cast("long")
                -
                col(
                    "order_purchase_timestamp"
                ).cast("long")
            )
            /
            lit(86400.0)
        )

        # ----------------------------------
        # Delay compared to estimated date
        # Early < 0
        # Same day = 0
        # Late > 0
        # ----------------------------------
        .withColumn(
            "delivery_delay_days",
            datediff(
                to_date(
                    col(
                        "order_delivered_customer_date"
                    )
                ),
                to_date(
                    col(
                        "order_estimated_delivery_date"
                    )
                )
            ).cast("double")
        )

        .withColumn(
            "is_delayed",
            when(
                col(
                    "delivery_delay_days"
                ).isNull(),
                lit(None).cast(
                    "boolean"
                )
            )
            .otherwise(
                col(
                    "delivery_delay_days"
                ) > 0
            )
        )

        .select(
            "order_id",
            "customer_id",
            "order_purchase_date_key",
            "order_status",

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
            "review_score"
        )

        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "fact_orders",
        ["order_id"]
    )

    write_gold_table(
        df_gold,
        "fact_orders"
    )


# ==========================================
# FACT_ORDER_ITEMS
# ==========================================
def transform_fact_order_items(spark):
    print(
        "\n[START] Gold fact_order_items"
    )

    items = read_silver_table(
        spark,
        "order_items"
    )

    orders = (
        read_silver_table(
            spark,
            "orders"
        )
        .select(
            "order_id",
            "order_purchase_timestamp"
        )
        .withColumn(
            "order_purchase_date_key",
            date_format(
                to_date(
                    col(
                        "order_purchase_timestamp"
                    )
                ),
                "yyyyMMdd"
            ).cast("int")
        )
        .select(
            "order_id",
            "order_purchase_date_key"
        )
    )

    df_gold = (
        items
        .join(
            orders,
            on="order_id",
            how="inner"
        )
        .withColumn(
            "price",
            col(
                "price"
            ).cast("double")
        )
        .withColumn(
            "freight_value",
            col(
                "freight_value"
            ).cast("double")
        )
        .withColumn(
            "total_item_value",
            col("price")
            +
            col("freight_value")
        )
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "order_purchase_date_key",
            "shipping_limit_date",
            "price",
            "freight_value",
            "total_item_value"
        )
        .withColumn(
            "_gold_updated_at",
            current_timestamp()
        )
    )

    validate_primary_key(
        df_gold,
        "fact_order_items",
        [
            "order_id",
            "order_item_id"
        ]
    )

    write_gold_table(
        df_gold,
        "fact_order_items"
    )


# ==========================================
# MAIN
# ==========================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Run Olist Gold "
            "Star Schema transformations"
        )
    )

    parser.add_argument(
        "--table",
        type=str,
        required=True,
        help=(
            "dim_customers, "
            "dim_products, "
            "dim_sellers, "
            "dim_date, "
            "fact_orders, "
            "fact_order_items "
            "or all"
        )
    )

    args = parser.parse_args()

    spark = (
        create_spark_session()
    )

    spark.sparkContext.setLogLevel(
        "WARN"
    )

    table_arg = (
        args.table
        .strip()
        .lower()
    )

    try:
        if table_arg == "dim_customers":
            transform_dim_customers(
                spark
            )

        elif table_arg == "dim_products":
            transform_dim_products(
                spark
            )

        elif table_arg == "dim_sellers":
            transform_dim_sellers(
                spark
            )

        elif table_arg == "dim_date":
            transform_dim_date(
                spark
            )

        elif table_arg == "fact_orders":
            transform_fact_orders(
                spark
            )

        elif table_arg == "fact_order_items":
            transform_fact_order_items(
                spark
            )

        elif table_arg == "all":
            # Dimensions
            transform_dim_customers(
                spark
            )

            transform_dim_products(
                spark
            )

            transform_dim_sellers(
                spark
            )

            transform_dim_date(
                spark
            )

            # Facts
            transform_fact_orders(
                spark
            )

            transform_fact_order_items(
                spark
            )

        else:
            raise ValueError(
                f"Unknown table: "
                f"{args.table}"
            )

        print()
        print(
            "=========================================="
        )
        print(
            "      GOLD TRANSFORMATION COMPLETED"
        )
        print(
            "=========================================="
        )

    except Exception as error:
        print()
        print(
            "[FAILED] Gold transformation failed."
        )
        print(error)
        raise

    finally:
        spark.stop()