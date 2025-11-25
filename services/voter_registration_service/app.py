import os
import json
import time
from kafka import KafkaProducer

def connect_producer():
    bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    while True:
        try:
            return KafkaProducer(bootstrap_servers=bs, value_serializer=lambda v: json.dumps(v).encode("utf-8"), key_serializer=lambda k: str(k).encode("utf-8"))
        except Exception:
            time.sleep(3)

def main():
    topic = os.getenv("TOPIC", "eligible_voters")
    producer = connect_producer()
    with open("voters.json", "r") as f:
        voters = json.load(f)
    for v in voters:
        key = v.get("user_id")
        producer.send(topic, key=key, value=v)
    producer.flush()
    while True:
        time.sleep(60)

if __name__ == "__main__":
    main()

