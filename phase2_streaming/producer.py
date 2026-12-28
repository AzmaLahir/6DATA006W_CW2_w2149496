import asyncio
import json
import time
from datetime import datetime, timezone
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData
import pandas as pd

# ---------- Configuration ----------
CONNECTION_STR = ""
EVENTHUB_NAME = "warehouse-events"
CSV_PATH = r"C:\Users\HP\Desktop\Final Year Sem 1\Big data Analytics\CW2 Submission 04th Jan\data\raw\warehouse_iot_dataset.csv"
EVENTS_PER_SECOND = 10                        

# ---------- Load and prepare data ----------
print("Loading warehouse dataset...")
df = pd.read_csv(CSV_PATH)
df = df.sort_values("Timestamp")             
print(f"Loaded {len(df)} rows")

# ---------- Helper: build one event ----------
def build_event(row, replay_start):
    stock = float(row["Current_Stock_Level"])
    capacity = float(row["Stock_Capacity"]) if row["Stock_Capacity"] else 1
    ratio = 1 - (stock / capacity) if capacity > 0 else 0.0
    metric_value = max(0.0, min(1.0, ratio))   # clip to [0, 1]

    # Deterministic event type rules
    if ratio > 0.8:
        event_type = "alert"
    elif ratio > 0.5:
        event_type = "pack"
    elif ratio > 0.2:
        event_type = "pick"
    else:
        event_type = "rfid_scan"

    event = {
        "event_id": f"{row['Product_ID']}_{int(time.time()*1000)}",
        "product_id": str(row["Product_ID"]),
        "category": str(row["Warehouse_ID"]),
        "event_type": event_type,
        "metric_value": round(metric_value, 4),
        "latency_ms": int(row["Transport_Delay_sec"] * 1000),
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }
    return event

# ---------- Async producer ----------
async def run():
    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENTHUB_NAME
    )

    replay_start = datetime.now(timezone.utc)
    print(f"Replay started at: {replay_start.isoformat()}")
    print(f"Sending at ~{EVENTS_PER_SECOND} events/sec. Press Ctrl+C to stop.\n")

    try:
        async with producer:
            for _, row in df.iterrows():
                event = build_event(row, replay_start)
                batch = await producer.create_batch()
                batch.add(EventData(json.dumps(event)))
                await producer.send_batch(batch)
                print(f"Sent: {event['event_id']} | {event['event_type']} | metric={event['metric_value']}")
                await asyncio.sleep(1 / EVENTS_PER_SECOND)
    except KeyboardInterrupt:
        print("\nGraceful shutdown requested.")
    except Exception as e:
        print(f"Send failed: {e}")
    finally:
        print("Producer stopped.")

if __name__ == "__main__":
    asyncio.run(run())
