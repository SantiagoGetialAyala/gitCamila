import os
import json
import time
from kafka import KafkaConsumer, KafkaProducer

def connect_consumer(topic, bs):
    while True:
        try:
            return KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset='earliest', enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode('utf-8')))
        except Exception:
            time.sleep(3)

def connect_producer(bs):
    while True:
        try:
            return KafkaProducer(bootstrap_servers=bs, value_serializer=lambda v: json.dumps(v).encode('utf-8'))
        except Exception:
            time.sleep(3)

def main():
    bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    consume_topic = os.getenv("CONSUME_TOPIC", "raw_votes")
    alert_topic = os.getenv("ALERT_TOPIC", "security_alerts")
    consumer = connect_consumer(consume_topic, bs)
    producer = connect_producer(bs)
    ip_users = {}
    alerted = set()
    for msg in consumer:
        v = msg.value
        ip = v.get("ip")
        uid = v.get("user_id")
        if ip and uid:
            s = ip_users.get(ip)
            if s is None:
                s = set()
                ip_users[ip] = s
            s.add(uid)
            if len(s) > 5 and ip not in alerted:
                payload = {"ip": ip, "users_count": len(s), "user_ids": list(s), "detected_at": int(time.time())}
                producer.send(alert_topic, value=payload)
                producer.flush()
                alerted.add(ip)

if __name__ == "__main__":
    main()

