import pandas as pd

# Loading the Silver data 
df = pd.read_parquet(r"C:\tmp\warehouse_iot_silver")
print(f"Total records analysed: {len(df)}")

# --- product_id cardinality & distribution ---
product_counts = df["product_id"].value_counts()
print("\n=== product_id ===")
print(f"Unique product_id values: {df['product_id'].nunique()}")
print(f"Min records per product_id: {product_counts.min()}")
print(f"Max records per product_id: {product_counts.max()}")
print(f"Average records per product_id: {product_counts.mean():.2f}")
print(f"Median records per product_id: {product_counts.median()}")

# --- category (Warehouse_ID) cardinality & distribution ---
category_counts = df["category"].value_counts()
print("\n=== category (Warehouse_ID) ===")
print(f"Unique category values: {df['category'].nunique()}")
print(f"Min records per category: {category_counts.min()}")
print(f"Max records per category: {category_counts.max()}")
print(f"Average records per category: {category_counts.mean():.2f}")
print(f"Median records per category: {category_counts.median()}")

# Simple skew indicator: ratio of max to average
print("\n=== Skew indicators ===")
print(f"product_id max/avg ratio: {product_counts.max() / product_counts.mean():.2f}")
print(f"category max/avg ratio: {category_counts.max() / category_counts.mean():.2f}")

# Optional: show the top 5 most frequent keys for each
print("\nTop 5 product_id by frequency:")
print(product_counts.head())
print("\nTop 5 categories by frequency:")
print(category_counts.head())