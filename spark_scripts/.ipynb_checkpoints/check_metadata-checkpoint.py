from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CheckMetadata").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = (
    spark.read
    .format("delta")
    .load("s3a://lakehouse/bronze/customers")
)

df.select(
    "customer_id",
    "_ingested_at",
    "_source_origin"
).show(10, truncate=False)

spark.stop()