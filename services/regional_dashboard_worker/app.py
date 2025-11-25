import os
import json
import asyncio
import websockets
import pika

clients = {}

async def ws_handler(websocket, path):
    parts = path.strip('/').split('/')
    region = parts[1] if len(parts) > 1 and parts[0] == 'regional' else 'all'
    s = clients.get(region)
    if s is None:
        s = set()
        clients[region] = s
    s.add(websocket)
    try:
        await asyncio.Future()
    except Exception:
        pass
    finally:
        s.discard(websocket)

def rabbit_consume(loop):
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    ex = os.getenv("TOPIC_EXCHANGE", "live_results_regional")
    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
            ch = conn.channel()
            ch.exchange_declare(exchange=ex, exchange_type='topic', durable=True)
            q = ch.queue_declare(queue='', exclusive=True)
            queue_name = q.method.queue
            ch.queue_bind(exchange=ex, queue=queue_name, routing_key="results.*")
            for method, props, body in ch.consume(queue_name, inactivity_timeout=1):
                if method:
                    ch.basic_ack(method.delivery_tag)
                    msg = body.decode('utf-8')
                    try:
                        data = json.loads(msg)
                        region = data.get('region', 'all')
                    except Exception:
                        region = 'all'
                    loop.call_soon_threadsafe(asyncio.create_task, broadcast(region, msg))
        except Exception:
            asyncio.run_coroutine_threadsafe(asyncio.sleep(1), loop)

async def broadcast(region, message):
    targets = clients.get(region, set()) | clients.get('all', set())
    to_close = []
    for ws in targets:
        try:
            await ws.send(message)
        except Exception:
            to_close.append(ws)
    for ws in to_close:
        for s in clients.values():
            s.discard(ws)

def main():
    port = int(os.getenv("WS_PORT", "8082"))
    loop = asyncio.get_event_loop()
    server = websockets.serve(ws_handler, "0.0.0.0", port, ping_interval=20, ping_timeout=20)
    loop.run_until_complete(server)
    import threading
    t = threading.Thread(target=rabbit_consume, args=(loop,), daemon=True)
    t.start()
    loop.run_forever()

if __name__ == "__main__":
    main()

