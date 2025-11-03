import os, json, time
from kafka import KafkaProducer

BROKERS = os.getenv("KAFKA_BROKERS", "kafka:9092")

def make_producer():
    return KafkaProducer(
        bootstrap_servers=BROKERS.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=100,
        acks=1
    )

def backoff(retries):
    import time
    time.sleep(min(60, (2 ** retries)))
