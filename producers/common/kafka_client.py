import json, os, logging, time
from kafka import KafkaProducer
log = logging.getLogger("kafka_client")

def make_producer():
    brokers = os.getenv("KAFKA_BROKERS", "kafka:9092")
    for i in range(10):
        try:
            p = KafkaProducer(
                bootstrap_servers=brokers.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=50, acks="all", retries=3
            )
            log.info("Connected to Kafka at %s", brokers)
            return p
        except Exception as e:
            log.warning("Kafka connect failed (%s), retrying...", e)
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka")
