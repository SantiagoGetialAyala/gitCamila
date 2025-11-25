import os
import json
import asyncio
import websockets
import pika

clients = set()

async def ws_handler(websocket):
    clients.add(websocket)
    try:
        await asyncio.Future()
    except Exception:
        pass
    finally:
        clients.discard(websocket)

def rabbit_consume(loop):
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    ex = os.getenv("FANOUT_EXCHANGE", "live_results_global")
    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=host))
            ch = conn.channel()
            ch.exchange_declare(exchange=ex, exchange_type='fanout', durable=True)
            q = ch.queue_declare(queue='', exclusive=True)
            queue_name = q.method.queue
            ch.queue_bind(exchange=ex, queue=queue_name)
            for method, props, body in ch.consume(queue_name, inactivity_timeout=1):
                if method:
                    ch.basic_ack(method.delivery_tag)
                    msg = body.decode('utf-8')
                    if clients:
                        loop.call_soon_threadsafe(asyncio.create_task, broadcast(msg))
        except Exception:
            asyncio.run_coroutine_threadsafe(asyncio.sleep(1), loop)

async def broadcast(message):
    to_close = []
    for ws in clients:
        try:
            await ws.send(message)
        except Exception:
            to_close.append(ws)
    for ws in to_close:
        clients.discard(ws)

def main():
    port = int(os.getenv("WS_PORT", "8081"))
    loop = asyncio.get_event_loop()
    server = websockets.serve(ws_handler, "0.0.0.0", port, ping_interval=20, ping_timeout=20)
    loop.run_until_complete(server)
    import threading
    t = threading.Thread(target=rabbit_consume, args=(loop,), daemon=True)
    t.start()
    loop.run_forever()

if __name__ == "__main__":
    main()

