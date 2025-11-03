from kafka import KafkaProducer
import json

print("🔍 Connecting to Kafka...")

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

metadata = producer.send("news.headlines.raw", {"_probe": "ok"}).get(timeout=10)
print("✅ Message sent:", metadata)
