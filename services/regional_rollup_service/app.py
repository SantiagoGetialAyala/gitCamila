import os
import json
import time
import threading
from collections import defaultdict
from kafka import KafkaConsumer
import pika

class Rollup:
    def __init__(self):
        self.counts = defaultdict(lambda: defaultdict(int))
        self.lock = threading.Lock()

    def consume(self):
        bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        topic = os.getenv("KAFKA_TOPIC", "raw_votes")
        while True:
            try:
                consumer = KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset='earliest', enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode('utf-8')))
                for msg in consumer:
                    v = msg.value
                    r = v.get("region")
                    c = v.get("candidate")
                    if r and c:
                        with self.lock:
                            self.counts[r][c] += 1
            except Exception:
                time.sleep(3)

    def publish(self):
        host = os.getenv("RABBITMQ_HOST", "rabbitmq")
        ex = os.getenv("TOPIC_EXCHANGE", "live_results_regional")
        conn = None
        ch = None
        while True:
            try:
                if not conn or conn.is_closed:
                    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
                    ch = conn.channel()
                    ch.exchange_declare(exchange=ex, exchange_type='topic', durable=True)
                with self.lock:
                    snapshot = {k: dict(v) for k, v in self.counts.items()}
                for region, counts in snapshot.items():
                    ch.basic_publish(exchange=ex, routing_key=f"results.{region}", body=json.dumps({"region": region, "counts": counts, "updated_at": int(time.time())}))
                time.sleep(5)
            except Exception:
                time.sleep(3)

def main():
    r = Rollup()
    t = threading.Thread(target=r.consume, daemon=True)
    t.start()
    r.publish()

if __name__ == "__main__":
    main()

