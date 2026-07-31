import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, sha2, col

def create_spark_session() -> SparkSession:
    """Initializes and returns a PySpark session configured for Delta Lake, S3, and Postgres."""
    return SparkSession.builder \
        .appName("BronzePolyglotIngestion") \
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

def run_bronze_ingestion():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("Starting Bronze Polyglot Ingestion Pipeline...")

    # Configurations
    JDBC_URL = "jdbc:postgresql://source_db:5432/olist_db"
    JDBC_PROPS = {
        "user": "admin",
        "password": "password123",
        "driver": "org.postgresql.Driver"
    }

    bronze_sources = {
        # CSV Sources
        "customers": {"type": "csv", "path": "/home/jovyan/data/olist_customers_dataset.csv"},
        "geolocation": {"type": "csv", "path": "/home/jovyan/data/olist_geolocation_dataset.csv"},
        "products": {"type": "csv", "path": "/home/jovyan/data/olist_products_dataset.csv"},
        "sellers": {"type": "csv", "path": "/home/jovyan/data/olist_sellers_dataset.csv"},
        "product_category_translation": {"type": "csv", "path": "/home/jovyan/data/product_category_name_translation.csv"},
        
        # JSON Source
        "order_reviews": {"type": "json", "path": "/home/jovyan/data/reviews.json"},
        
        # JDBC Sources
        "orders": {"type": "jdbc", "table": "orders"},
        "order_items": {"type": "jdbc", "table": "order_items"},
        "order_payments": {"type": "jdbc", "table": "order_payments"}
    }

    pii_columns_map = {
        "customers": ["customer_zip_code_prefix"]
    }

    for table_name, config in bronze_sources.items():
        print(f"\n--- Processing: {table_name} ({config['type'].upper()}) ---")
        
        if config["type"] == "csv":
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(config["path"])
            source_origin = config["path"]
            
        elif config["type"] == "json":
            df = spark.read.json(config["path"])
            source_origin = config["path"]
            
        elif config["type"] == "jdbc":
            df = spark.read.format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", config["table"]) \
                .option("user", JDBC_PROPS["user"]) \
                .option("password", JDBC_PROPS["password"]) \
                .option("driver", JDBC_PROPS["driver"]) \
                .load()
            source_origin = f"postgres://{config['table']}"

        # Add Ingestion Metadata
        df = df.withColumn("_ingested_at", current_timestamp()) \
               .withColumn("_source_type", lit(config["type"])) \
               .withColumn("_source_origin", lit(source_origin))

        # Save to MinIO as Delta Lake Table
        target_path = f"s3a://lakehouse/bronze/{table_name}"
        df.write.format("delta").mode("overwrite").save(target_path)
        
        print(f"Successfully written {table_name} to {target_path} (Row count: {df.count()})\n")

    print("\nBronze Ingestion Completed Successfully!")
    spark.stop()

if __name__ == "__main__":
    run_bronze_ingestion()