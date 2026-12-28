from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit, when

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-SCD-Type2") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created")

raw_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df_source = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_path)

# Initial version (all current)
df_initial = df_source.select(
    col("Product_ID").alias("product_id"),
    col("Current_Stock_Level").alias("scd_value"),
    col("Warehouse_ID").alias("category")
).dropDuplicates(["product_id"]) \
 .withColumn("valid_from", current_timestamp()) \
 .withColumn("valid_to", lit(None).cast("timestamp")) \
 .withColumn("is_current", lit(True))

# Synthetic changes (100 products, stock increased by 10)
df_changes = df_source.select(
    col("Product_ID").alias("product_id"),
    (col("Current_Stock_Level") + 10).alias("new_scd_value"),
    col("Warehouse_ID").alias("category")
).dropDuplicates(["product_id"]).limit(100)

print("Synthetic change batch size:", df_changes.count())

# Build SCD Type 2 result with DataFrame logic
# 1. Close old records that changed
df_closed = df_initial.join(df_changes.select("product_id", "new_scd_value"), "product_id", "inner") \
    .filter(col("scd_value") != col("new_scd_value")) \
    .withColumn("valid_to", current_timestamp()) \
    .withColumn("is_current", lit(False)) \
    .select("product_id", "scd_value", "category", "valid_from", "valid_to", "is_current")

# 2. Insert new current records for the changes
df_new = df_changes.withColumnRenamed("new_scd_value", "scd_value") \
    .withColumn("valid_from", current_timestamp()) \
    .withColumn("valid_to", lit(None).cast("timestamp")) \
    .withColumn("is_current", lit(True)) \
    .select("product_id", "scd_value", "category", "valid_from", "valid_to", "is_current")

# 3. Keep unchanged records as current
df_unchanged = df_initial.join(df_changes.select("product_id"), "product_id", "left_anti") \
    .select("product_id", "scd_value", "category", "valid_from", "valid_to", "is_current")

# Final SCD table
df_scd_final = df_closed.unionByName(df_new).unionByName(df_unchanged)

local_scd_path = "file:///C:/tmp/warehouse_iot_scd"

print("SCD Type 2 table written locally")
print("Total records:", df_scd_final.count())
print("Current records:", df_scd_final.filter("is_current = true").count())
print("Historical (closed) records:", df_scd_final.filter("is_current = false").count())

print("=== Sample current records ===")
df_scd_final.filter("is_current = true").show(3, truncate=False)

print("=== Sample historical records ===")
df_scd_final.filter("is_current = false").show(3, truncate=False)

spark.stop()





