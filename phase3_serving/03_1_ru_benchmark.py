import os
from azure.cosmos import CosmosClient

URI =""
KEY = ""
DATABASE_NAME = "WarehouseDB"
CONTAINER_NAME = "Products"

client = CosmosClient(URI, credential=KEY)
container = client.get_database_client(DATABASE_NAME).get_container_client(CONTAINER_NAME)

TEST_PRODUCT_ID = "P182"          
TEST_ID = "P182_0"                

print("=== RU Benchmark Results ===\n")

# 1. Point read (id + partition key)
print("1. Point read")
item = container.read_item(item=TEST_ID, partition_key=TEST_PRODUCT_ID)
print(f"   RU charge: {item.get('_rid') and container.client_connection.last_response_headers.get('x-ms-request-charge', 'N/A')}")

response = container.read_item(item=TEST_ID, partition_key=TEST_PRODUCT_ID)
ru_point = container.client_connection.last_response_headers.get("x-ms-request-charge")
print(f"   Point-read RU: {ru_point}")

# 2. Projected single-partition query
print("\n2. Projected single-partition query")
query = "SELECT c.id, c.product_id, c.primary_metric, c.secondary_metric FROM c WHERE c.product_id = @pid"
params = [{"name": "@pid", "value": TEST_PRODUCT_ID}]
items = list(container.query_items(
    query=query,
    parameters=params,
    partition_key=TEST_PRODUCT_ID,
    enable_cross_partition_query=False
))
ru_projected = container.client_connection.last_response_headers.get("x-ms-request-charge")
print(f"   Documents returned: {len(items)}")
print(f"   Projected single-partition RU: {ru_projected}")

# 3. Cross-partition query on secondary_metric
print("\n3. Cross-partition query (secondary_metric filter)")
query_cross = "SELECT c.id, c.product_id, c.secondary_metric FROM c WHERE c.secondary_metric > 200"
items_cross = list(container.query_items(
    query=query_cross,
    enable_cross_partition_query=True
))
ru_cross = container.client_connection.last_response_headers.get("x-ms-request-charge")
print(f"   Documents returned: {len(items_cross)}")
print(f"   Cross-partition RU: {ru_cross}")

print("\n=== Summary ===")
print(f"Point read:              {ru_point} RU")
print(f"Projected single-partition: {ru_projected} RU")
print(f"Cross-partition:         {ru_cross} RU")
