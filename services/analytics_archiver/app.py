import os
import json
import time
from kafka import KafkaConsumer

def main():
    bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "raw_votes")
    while True:
        try:
            consumer = KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset='earliest', enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode('utf-8')))
            for msg in consumer:
                print(json.dumps(msg.value))
        except Exception:
            time.sleep(3)

if __name__ == "__main__":
    main()

