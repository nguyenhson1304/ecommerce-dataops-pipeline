import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, lpad, lower, trim, regexp_replace, current_timestamp
from delta.tables import DeltaTable

def create_spark_session() -> SparkSession:
    """Initializes PySpark Session configured for Delta Lake, S3, and Postgres."""
    return SparkSession.builder \
        .appName("SilverLayerTransformation") \
        .master("local[*]") \
        .config("spark.jars.packages", 
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "org.postgresql:postgresql:42.6.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

# ==========================================
# HELPER FUNCTIONS (Option A: Metadata Management & Upsert)
# ==========================================
def read_bronze_table(spark: SparkSession, table_name: str):
    """Reads raw Delta Lake table from Bronze layer on MinIO."""
    path = f"s3a://lakehouse/bronze/{table_name}"
    return spark.read.format("delta").load(path)

def prepare_for_silver(df):
    """
    Option A: Explicitly strips raw Bronze ingestion metadata 
    and appends Silver-layer processing metadata.
    """
    bronze_meta_cols = ["_ingested_at", "_source_type", "_source_origin", "_source_file"]
    df_clean = df.drop(*bronze_meta_cols)
    return df_clean.withColumn("_silver_processed_at", current_timestamp())

def upsert_silver_table(spark: SparkSession, df, table_name: str, primary_keys: list):
    """
    Idempotent write into Silver layer via MERGE INTO (Upsert).
    If target table doesn't exist -> Overwrite / Create.
    If target table exists -> MERGE on Primary Keys.
    """
    target_path = f"s3a://lakehouse/silver/{table_name}"
    
    if DeltaTable.isDeltaTable(spark, target_path):
        target_delta = DeltaTable.forPath(spark, target_path)
        
        merge_condition = " AND ".join([f"target.{pk} = source.{pk}" for pk in primary_keys])
        
        target_delta.alias("target").merge(
            df.alias("source"),
            merge_condition
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()
        
        print(f"✅ Upserted (MERGE INTO) into Silver table: {table_name}")
    else:
        df.write.format("delta").mode("overwrite").save(target_path)
        print(f"✅ Initialized & Created Silver table: {table_name}")

# ==========================================
# TRANSFORMATION FUNCTIONS FOR EACH TABLE
# ==========================================
def transform_orders(spark):
    print("Transforming Orders...")
    df = read_bronze_table(spark, "orders")
    
    timestamp_cols = [
        "order_purchase_timestamp", "order_approved_at", 
        "order_delivered_carrier_date", "order_delivered_customer_date", 
        "order_estimated_delivery_date"
    ]
    df_cleaned = df
    for c in timestamp_cols:
        df_cleaned = df_cleaned.withColumn(c, to_timestamp(col(c)))
        
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "orders", primary_keys=["order_id"])

def transform_order_items(spark):
    print("Transforming Order Items...")
    df = read_bronze_table(spark, "order_items")
    
    df_cleaned = df.withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date"))) \
                   .withColumn("price", col("price").cast("double")) \
                   .withColumn("freight_value", col("freight_value").cast("double"))
                   
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_items", primary_keys=["order_id", "order_item_id"])

def transform_customers(spark):
    print("Transforming Customers...")
    df = read_bronze_table(spark, "customers")
    
    df_cleaned = df.withColumn("customer_zip_code_prefix", lpad(col("customer_zip_code_prefix").cast("string"), 5, "0")) \
                   .withColumn("customer_city", lower(trim(col("customer_city")))) \
                   .withColumn("customer_state", lower(trim(col("customer_state"))))
                   
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "customers", primary_keys=["customer_id"])

def transform_geolocation(spark):
    print("Transforming Geolocation...")
    df = read_bronze_table(spark, "geolocation")
    
    df_cleaned = df.dropDuplicates(["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"])
    df_cleaned = df_cleaned.withColumn(
        "geolocation_zip_code_prefix", 
        lpad(col("geolocation_zip_code_prefix").cast("string"), 5, "0")
    )
    df_cleaned = (
        df_cleaned
        .withColumn("geolocation_city", trim(lower(col("geolocation_city"))))
        .withColumn("geolocation_state", trim(lower(col("geolocation_state"))))
        .dropDuplicates(["geolocation_zip_code_prefix"])
    )

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "geolocation", primary_keys=["geolocation_zip_code_prefix"])

def transform_order_payments(spark):
    print("Transforming Order Payments...")
    df = read_bronze_table(spark, "order_payments")

    payment_mapping = {
        "credit_card": "credit card",
        "debit_card": "debit card",
        "not_defined": "not defined"
    }
    df_cleaned = df.replace(payment_mapping, subset=["payment_type"])

    # Remove orphan records not present in Orders
    df_orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders").select("order_id")
    df_cleaned = df_cleaned.join(df_orders, on="order_id", how="left_semi")

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_payments", primary_keys=["order_id", "payment_sequential"])

def transform_order_reviews(spark):
    print("Transforming Order Reviews...")
    df = read_bronze_table(spark, "order_reviews")

    df_cleaned = (
        df.dropna(subset=["review_id", "order_id"])
        .dropDuplicates(["review_id"])
        .withColumn("review_creation_date", to_timestamp(col("review_creation_date")))
        .withColumn("review_answer_timestamp", to_timestamp(col("review_answer_timestamp")))
        .withColumn("review_score", col("review_score").cast("int"))
        .filter(col("review_score").isNull() | col("review_score").between(1, 5))
        .fillna({"review_comment_title": "No Title", "review_comment_message": "No Message"})
    )

    df_orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders").select("order_id")
    df_cleaned = df_cleaned.join(df_orders, on="order_id", how="left_semi")

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "order_reviews", primary_keys=["review_id"])

def transform_category_translation(spark):
    print("Transforming Category Translations...")
    df = read_bronze_table(spark, "product_category_translation")
    
    columns_to_clean = ["product_category_name", "product_category_name_english"]
    df_cleaned = df
    for c in columns_to_clean:
        df_cleaned = df_cleaned.withColumn(c, regexp_replace(col(c), "_", " "))
        
    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "product_category_translation", primary_keys=["product_category_name"])

def transform_products(spark):
    print("Transforming Products...")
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

    df_silver = prepare_for_silver(df_cleaned)
    upsert_silver_table(spark, df_silver, "products", primary_keys=["product_id"])

def transform_sellers(spark):
    print("Transforming Sellers...")
    df = read_bronze_table(spark, "sellers")
    
    df_cleaned = df.withColumn("seller_zip_code_prefix", lpad(col("seller_zip_code_prefix").cast("string"), 5, "0")) \
                   .withColumn("seller_city", lower(trim(col("seller_city")))) \
                   .withColumn("seller_state", lower(trim(col("seller_state"))))
                   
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
        # Order matters due to foreign key dependencies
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
        print(f"❌ Unknown table parameter: {args.table}")

    print("\n🎉 Silver Layer Transformation Completed Successfully!")
    spark.stop()