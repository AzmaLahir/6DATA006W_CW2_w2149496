from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit, when

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-Silver") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created")

# Read the raw CSV from Bronze (this path already works)
raw_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_path)

# EVEN-track Silver contract mapping + basic cleaning
df_silver = df.select(
    col("Product_ID").alias("product_id"),
    col("Warehouse_ID").alias("category"),
    col("Current_Stock_Level").alias("primary_metric"),
    col("Order_Fulfillment_Time_sec").alias("secondary_metric"),
    col("Target").alias("target_label"),
    col("Timestamp").alias("event_timestamp"),
    # summary_context: simple concatenation for evidence
    (col("Warehouse_ID") + lit("-") + col("Section_ID") + lit("-") + col("Shelf_ID")).alias("summary_context"),
    col("Current_Stock_Level").alias("scd_value"),
    current_timestamp().alias("silver_processed_timestamp")
).filter(
    # basic cleaning: remove nulls on key fields and invalid stock
    col("product_id").isNotNull() &
    col("primary_metric").isNotNull() &
    (col("primary_metric") >= 0)
)

# Write Silver Delta locally
local_silver_path = "file:///C:/tmp/warehouse_iot_silver"
df_silver.write.format("delta").mode("overwrite").partitionBy("category").save(local_silver_path)

print("Silver Delta written locally")
print("Columns written:", df_silver.columns)

spark.stop()
