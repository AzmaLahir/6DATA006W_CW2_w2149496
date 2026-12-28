from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count
import time

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-RDD-vs-DF") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created")

raw_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_path)

# Filter low-stock records (EVEN track: utilisation < 0.25 when capacity > 0)
df_low = df.filter(
    (col("Stock_Capacity") > 0) &
    ((col("Current_Stock_Level") / col("Stock_Capacity")) < 0.25)
)

print("Low-stock records count:", df_low.count())

# ---------- DataFrame version ----------
start_df = time.time()
df_result = df_low.groupBy("Warehouse_ID", "Section_ID").agg(count("*").alias("cnt")).collect()
time_df = time.time() - start_df
print(f"\nDataFrame time: {time_df:.3f} seconds")
print("DataFrame sample:", df_result[:3])

print("\n=== DataFrame explain (extended) ===")
df_low.groupBy("Warehouse_ID", "Section_ID").agg(count("*")).explain(extended=True)

# ---------- RDD version ----------
start_rdd = time.time()
rdd = df_low.rdd.map(lambda row: ((row["Warehouse_ID"], row["Section_ID"]), 1))
rdd_result = rdd.reduceByKey(lambda a, b: a + b).collect()
time_rdd = time.time() - start_rdd
print(f"\nRDD time: {time_rdd:.3f} seconds")
print("RDD sample:", rdd_result[:3])

print("\n=== RDD lineage (toDebugString) ===")
print(rdd.reduceByKey(lambda a, b: a + b).toDebugString().decode())

print("\nComparison complete")
spark.stop()
