import csv
import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

with open("data/raw/olist_orders_dataset.csv", "r") as file:
    orders = csv.DictReader(file)

    for i, order in enumerate(orders):
        if i >= 10:
            break

        producer.send("ecommerce-orders", value=order).get(timeout=10)

        print(f"Sent order {i + 1}: {order['order_id']}")

        time.sleep(2)

producer.flush()
producer.close()

print("Real-time order simulation completed!")
