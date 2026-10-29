import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

# =========================================================
# SOURCE CONFIG
# =========================================================

JDBC_URL = "jdbc:postgresql://source_db:5432/olist_db"
JDBC_USER = "admin"
JDBC_PASSWORD = "password123"

BRONZE_BASE_PATH = "s3a://lakehouse/bronze"

TABLES = [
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

TEST_TABLE = os.getenv("BRONZE_TABLE")

if TEST_TABLE:
    if TEST_TABLE not in TABLES:
        raise ValueError(f"Unknown table: {TEST_TABLE}")
    TABLES = [TEST_TABLE]

# =========================================================
# SPARK SESSION
# Spark/Delta/MinIO configuration is provided by
# infrastructure / spark-submit configuration.
# =========================================================

def get_spark_session():
    return (
        SparkSession.builder
        .appName("OlistBronzeIngestion")
        .getOrCreate()
    )


# =========================================================
# READ POSTGRESQL
# =========================================================

def read_postgres_table(spark, table_name):
    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"public.{table_name}")
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


# =========================================================
# ADD BRONZE METADATA
# =========================================================

def add_bronze_metadata(df, table_name):
    source_origin = (
        f"postgresql://source_db:5432/"
        f"olist_db/public/{table_name}"
    )

    return (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_origin", lit(source_origin))
    )


# =========================================================
# WRITE BRONZE DELTA
# =========================================================

def write_bronze_table(df, table_name):
    target_path = f"{BRONZE_BASE_PATH}/{table_name}"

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

def run_bronze_ingestion():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("\n==========================================")
    print(" OLIST POSTGRESQL -> BRONZE INGESTION")
    print("==========================================")

    results = []

    try:
        for table_name in TABLES:
            print(f"\n[START] {table_name}")

            # PostgreSQL -> Spark
            source_df = read_postgres_table(
                spark,
                table_name
            )

            source_count = source_df.count()

            print(
                f"[SOURCE] {table_name}: "
                f"{source_count} rows"
            )

            # Add required Bronze metadata
            bronze_df = add_bronze_metadata(
                source_df,
                table_name
            )

            # Spark -> Delta -> MinIO
            target_path = write_bronze_table(
                bronze_df,
                table_name
            )

            # Verify data written to Bronze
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
                f"{source_count} rows"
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
            f"{len(results)}/{len(TABLES)} tables"
        )

        print("Bronze ingestion completed successfully.")

    except Exception as error:
        print("\n[FAILED] Bronze ingestion failed.")
        print(error)
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    run_bronze_ingestion()