import os
import json
import time
import uuid
from flask import Flask, request, jsonify
import pika
from kafka import KafkaProducer

app = Flask(__name__)

def connect_rpc_internal():
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
    ch = conn.channel()
    ch.queue_declare(queue=os.getenv("RPC_QUEUE", "user_validation_queue"), durable=True)
    result = ch.queue_declare(queue='', exclusive=True)
    return conn, ch, result.method.queue

def ensure_rpc():
    global conn, ch, callback_queue, rpc_queue
    rpc_queue = os.getenv("RPC_QUEUE", "user_validation_queue")
    try:
        if conn is None or conn.is_closed or ch is None or ch.is_closed:
            conn, ch, callback_queue = connect_rpc_internal()
    except Exception:
        time.sleep(1)
        conn, ch, callback_queue = connect_rpc_internal()

def connect_producer():
    bs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    while True:
        try:
            return KafkaProducer(bootstrap_servers=bs, value_serializer=lambda v: json.dumps(v).encode("utf-8"), key_serializer=lambda k: str(k).encode("utf-8"))
        except Exception:
            time.sleep(3)

conn = None
ch = None
callback_queue = None
ensure_rpc()
producer = connect_producer()
kafka_topic = os.getenv("KAFKA_TOPIC", "raw_votes")

@app.post("/vote")
def vote():
    payload = request.get_json(force=True)
    user_id = payload.get("user_id")
    correlation_id = str(uuid.uuid4())
    ensure_rpc()
    try:
        ch.basic_publish(exchange='', routing_key=rpc_queue, properties=pika.BasicProperties(reply_to=callback_queue, correlation_id=correlation_id), body=json.dumps({"user_id": user_id}))
    except Exception:
        ensure_rpc()
        ch.basic_publish(exchange='', routing_key=rpc_queue, properties=pika.BasicProperties(reply_to=callback_queue, correlation_id=correlation_id), body=json.dumps({"user_id": user_id}))
    deadline = time.time() + 5
    while time.time() < deadline:
        method_frame, properties, body = ch.basic_get(queue=callback_queue, auto_ack=True)
        if method_frame and properties and properties.correlation_id == correlation_id:
            resp = json.loads(body.decode('utf-8'))
            if resp.get("status") == "valido":
                producer.send(kafka_topic, key=user_id, value={"user_id": user_id, "candidate": payload.get("candidate"), "region": payload.get("region"), "ip": payload.get("ip"), "ts": int(time.time())})
                producer.flush()
                return jsonify({"status": "ok"}), 200
            return jsonify({"status": "unauthorized"}), 401
        time.sleep(0.05)
    return jsonify({"status": "timeout"}), 504

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
