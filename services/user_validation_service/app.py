import os
import json
import time
import threading
from kafka import KafkaConsumer
import pika

class Validator:
    def __init__(self):
        self.valid_users = set()
        self.lock = threading.Lock()

    def update_from_kafka(self):
        bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        topic = os.getenv("KAFKA_TOPIC", "eligible_voters")
        while True:
            try:
                consumer = KafkaConsumer(topic, bootstrap_servers=bs, auto_offset_reset='earliest', enable_auto_commit=True, value_deserializer=lambda v: json.loads(v.decode('utf-8')), key_deserializer=lambda k: k.decode('utf-8') if k else None)
                for msg in consumer:
                    key = msg.key
                    if key:
                        with self.lock:
                            self.valid_users.add(key)
            except Exception:
                time.sleep(3)

    def rpc_server(self):
        host = os.getenv("RABBITMQ_HOST", "rabbitmq")
        queue = os.getenv("RPC_QUEUE", "user_validation_queue")
        while True:
            try:
                conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
                ch = conn.channel()
                ch.queue_declare(queue=queue, durable=True)

                def on_request(ch, method, props, body):
                    try:
                        payload = json.loads(body.decode('utf-8'))
                        user_id = payload.get('user_id')
                        with self.lock:
                            ok = user_id in self.valid_users
                        resp = json.dumps({"status": "valido" if ok else "invalido"})
                    except Exception:
                        resp = json.dumps({"status": "invalido"})
                    ch.basic_publish(exchange='', routing_key=props.reply_to, properties=pika.BasicProperties(correlation_id=props.correlation_id), body=resp)
                    ch.basic_ack(delivery_tag=method.delivery_tag)

                ch.basic_qos(prefetch_count=1)
                ch.basic_consume(queue=queue, on_message_callback=on_request)
                ch.start_consuming()
            except Exception:
                time.sleep(3)

def main():
    v = Validator()
    t1 = threading.Thread(target=v.update_from_kafka, daemon=True)
    t1.start()
    v.rpc_server()

if __name__ == "__main__":
    main()

