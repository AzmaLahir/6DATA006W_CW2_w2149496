from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-Bronze-Delta") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created")

# Read the raw CSV from Azure (this already works)
raw_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df_raw = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_path)

# Add required Bronze metadata
df_bronze = df_raw \
    .withColumn("ingest_timestamp", current_timestamp()) \
    .withColumn("source_file", lit("warehouse_iot_dataset.csv")) \
    .withColumn("source_provenance", lit("Kaggle dataset: colabsss/warehouse-iot-multi-source-operations-data | Licence: CC0 | Accessed: 2026-12-03 | Student: W2149496"))

# Write Delta table locally first
local_bronze_path = "file:///C:/tmp/warehouse_iot_bronze"
df_bronze.write.format("delta").mode("overwrite").save(local_bronze_path)

print("Bronze Delta written locally")
print("Row count:", spark.read.format("delta").load(local_bronze_path).count())
print("Columns:", spark.read.format("delta").load(local_bronze_path).columns)

spark.stop()
