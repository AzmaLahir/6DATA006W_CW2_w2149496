from pyspark.sql import SparkSession

ACCOUNT_KEY = ""
STORAGE_ACCOUNT = "stbdcw2w2149496"

spark = SparkSession.builder \
    .appName("Phase1-Bronze-Test") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6,io.delta:delta-spark_2.12:3.2.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.azure.account.key." + STORAGE_ACCOUNT + ".dfs.core.windows.net", ACCOUNT_KEY) \
    .getOrCreate()

print("Spark session created successfully")

bronze_path = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/warehouse_iot_dataset.csv"
df = spark.read.option("header", "true").option("inferSchema", "true").csv(bronze_path)

print("Row count:", df.count())
print("Columns:", df.columns)
df.show(5, truncate=False)

spark.stop()
