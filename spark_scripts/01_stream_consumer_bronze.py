import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, lit
from pyspark.sql.types import StructType, StringType

def create_streaming_spark_session() -> SparkSession:
    """Initializes Spark Session configured for Delta Lake, MinIO, and Kafka."""
    return SparkSession.builder \
        .appName("BronzeStreamingOrders") \
        .master("local[*]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

def run_orders_streaming_consumer():
    spark = create_streaming_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("⚡ Starting PySpark Structured Streaming Consumer for 'orders_stream'...")

    # Schema definition for incoming order JSON payloads
    order_schema = StructType() \
        .add("order_id", StringType()) \
        .add("customer_id", StringType()) \
        .add("order_status", StringType()) \
        .add("order_purchase_timestamp", StringType()) \
        .add("order_approved_at", StringType()) \
        .add("order_delivered_carrier_date", StringType()) \
        .add("order_delivered_customer_date", StringType()) \
        .add("order_estimated_delivery_date", StringType())

    # Read stream from Kafka
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "orders_stream") \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON payload and attach metadata
    parsed_df = kafka_stream \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), order_schema).alias("data")) \
        .select("data.*") \
        .withColumn("_ingested_at", current_timestamp()) \
        .withColumn("_source_type", lit("kafka_stream")) \
        .withColumn("_source_origin", lit("kafka://orders_stream"))

    target_path = "s3a://lakehouse/bronze/orders_stream"
    checkpoint_path = "s3a://lakehouse/checkpoints/bronze_orders_stream"

    # Write stream sink into Bronze Delta Lake
    query = parsed_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_path) \
        .start(target_path)

    print(f"✅ Live streaming to {target_path}...")
    query.awaitTermination()

if __name__ == "__main__":
    run_orders_streaming_consumer()