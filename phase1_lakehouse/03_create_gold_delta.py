from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, col, current_timestamp, sum as spark_sum

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-Gold") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created")

raw_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_path)

# Gold: group by category AND product_id
df_gold = df.groupBy(
    col("Warehouse_ID").alias("category"),
    col("Product_ID").alias("product_id")
).agg(
    count("*").alias("record_count"),
    avg("Current_Stock_Level").alias("avg_primary_metric"),          # units
    avg("Order_Fulfillment_Time_sec").alias("avg_secondary_metric"), # seconds
    (spark_sum(col("Target").cast("double")) / count("*")).alias("positive_target_rate")
).withColumn("gold_created_timestamp", current_timestamp())

print("Gold DataFrame created")
print("Columns:", df_gold.columns)
print("Sample rows:")
df_gold.show(5, truncate=False)

print("=== Extended explain plan ===")
df_gold.explain(extended=True)

spark.stop()
