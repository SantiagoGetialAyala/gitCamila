import os
import json
import time
import threading
from collections import defaultdict
from kafka import KafkaConsumer
import pika

class Processor:
    def __init__(self):
        self.counts = defaultdict(int)
        self.lock = threading.Lock()

    def consume(self):
        bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        topic = os.getenv("KAFKA_TOPIC", "raw_votes")
        while True:
            try:
                consumer = KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset='earliest', enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode('utf-8')))
                for msg in consumer:
                    v = msg.value
                    c = v.get("candidate")
                    if c:
                        with self.lock:
                            self.counts[c] += 1
            except Exception:
                time.sleep(3)

    def publish(self):
        host = os.getenv("RABBITMQ_HOST", "rabbitmq")
        ex = os.getenv("FANOUT_EXCHANGE", "live_results_global")
        conn = None
        ch = None
        while True:
            try:
                if not conn or conn.is_closed:
                    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
                    ch = conn.channel()
                    ch.exchange_declare(exchange=ex, exchange_type='fanout', durable=True)
                with self.lock:
                    payload = {"totals": dict(self.counts), "updated_at": int(time.time())}
                ch.basic_publish(exchange=ex, routing_key='', body=json.dumps(payload))
                time.sleep(1)
            except Exception:
                time.sleep(3)

def main():
    p = Processor()
    t = threading.Thread(target=p.consume, daemon=True)
    t.start()
    p.publish()

if __name__ == "__main__":
    main()

