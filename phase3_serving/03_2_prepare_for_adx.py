import pandas as pd

# Loading the cleaned Silver data 
df = pd.read_parquet(r"C:\tmp\warehouse_iot_silver")

if "Timestamp" in df.columns:
    df["event_timestamp"] = pd.to_datetime(df["Timestamp"])
elif "event_timestamp" in df.columns:
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
elif "timestamp" in df.columns:
    df["event_timestamp"] = pd.to_datetime(df["timestamp"])
else:
    print("Available columns:", df.columns.tolist())
    raise KeyError("Timestamp column not found.")

# Generate factual summary_context (EVEN track)
def make_summary(row):
    return (
        f"Warehouse {row['category']} section {row.get('Section_ID', 'N/A')} "
        f"product {row['product_id']} has current stock {row['primary_metric']} units "
        f"with capacity {row.get('Stock_Capacity', 'N/A')}, "
        f"temperature {row.get('Temperature_C', 'N/A')} C, "
        f"order fulfilment time {row['secondary_metric']} seconds "
        f"and transport delay {row.get('Transport_Delay_sec', 'N/A')} seconds."
    )

df["summary_context"] = df.apply(make_summary, axis=1)

out = df[[
    "event_timestamp",
    "category",          # Warehouse_ID
    "product_id",
    "primary_metric",    # Current_Stock_Level
    "secondary_metric",  # Order_Fulfillment_Time_sec
    "target_label",
    "summary_context"
]].copy()

# out["Section_ID"] = df["Section_ID"]
# out["Temperature_C"] = df["Temperature_C"]

out.to_csv(r"C:\tmp\warehouse_records_for_adx.csv", index=False)
print(f"Prepared {len(out)} records for ADX ingestion")
print("Sample summary_context:")
print(out["summary_context"].iloc[0])
