import os
import pandas as pd
from azure.cosmos import CosmosClient, exceptions

URI = ""
KEY = ""

DATABASE_NAME = "WarehouseDB"
CONTAINER_NAME = "Products"
MAX_DOCS = 1000

def load_source_data():
    df = pd.read_parquet(r"C:\tmp\warehouse_iot_silver")
    print(f"Loaded {len(df)} source records")
    return df

def prepare_documents(df):
    df = df.dropna(subset=["product_id"])
    df = df[df["product_id"].astype(str).str.strip() != ""]
    df = df.head(MAX_DOCS).reset_index(drop=True)
    
    documents = []
    for idx, row in df.iterrows():
        doc = {
            "id": f"{row['product_id']}_{idx}",
            "product_id": str(row["product_id"]),
            "category": str(row["category"]),
            "primary_metric": float(row["primary_metric"]),
            "secondary_metric": float(row["secondary_metric"]),
            "target_label": int(row["target_label"])
        }
        documents.append(doc)
    
    print(f"Prepared {len(documents)} documents for upsert")
    return documents

def bulk_upsert(documents):
    client = CosmosClient(URI, credential=KEY)
    database = client.get_database_client(DATABASE_NAME)
    container = database.get_container_client(CONTAINER_NAME)
    
    success = 0
    failed = 0
    
    for doc in documents:
        try:
            container.upsert_item(doc)
            success += 1
            if success % 100 == 0:
                print(f"Upserted {success} documents...")
        except exceptions.CosmosHttpResponseError as e:
            failed += 1
            print(f"Failed document {doc.get('id')}: {e.message}")
    
    print(f"\nFinished. Success: {success}, Failed: {failed}")
    return success

if __name__ == "__main__":
    df = load_source_data()
    docs = prepare_documents(df)
    if docs:
        count = bulk_upsert(docs)
        print(f"Total documents now in container should be approximately {count}")
