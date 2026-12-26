# /// script
# requires-python = ">=3.11"
# dependencies = ["pika==1.5.2"]
# ///
"""RabbitMQ: what happens to one message that always fails, in seven queue setups."""
import json
import threading
import time
import warnings

import pika

from common import N, Recorder, body

warnings.filterwarnings("ignore", category=DeprecationWarning)
PARAMS = pika.ConnectionParameters("localhost")
conn = pika.BlockingConnection(PARAMS)
ch = conn.channel()
ch.confirm_delivery()
ch.basic_qos(prefetch_count=10)


def fresh(name, args=None):
    ch.queue_delete(name)
    ch.queue_declare(name, durable=True, arguments=args or {})


def with_dlq(name):
    """A fanout dead-letter exchange and a queue behind it."""
    ch.exchange_declare(f"dlx.{name}", "fanout", durable=True)
    fresh(f"dlq.{name}")
    ch.queue_bind(f"dlq.{name}", f"dlx.{name}")
    return f"dlx.{name}"


def publish(queue):
    for i in range(N):
        ch.basic_publish("", queue, body(i), pika.BasicProperties(delivery_mode=2))


def watch_dlq(queue, rec, found):
    """Second connection: note when the poison arrives in the dead-letter queue and its headers."""
    c = pika.BlockingConnection(PARAMS)
    k = c.channel()
    for method, props, raw in k.consume(queue, inactivity_timeout=0.05):
        if found.get("stop"):
            break
        if method is not None:
            rec.dead = rec.now()
            found["headers"] = props.headers
            k.basic_ack(method.delivery_tag)
            break
    c.close()


def run(title, queue, verb, requeue, window, dlq=None):
    publish(queue)
    rec = Recorder(title)
    found = {}
    watcher = None
    if dlq:
        watcher = threading.Thread(target=watch_dlq, args=(dlq, rec, found))
        watcher.start()
    start = last = time.monotonic()
    for method, props, raw in ch.consume(queue, inactivity_timeout=0.2):
        now = time.monotonic()
        if now - start > window or (method is None and now - last > 2):
            break
        if method is None:
            continue
        last = now
        if rec.handle(raw):
            ch.basic_ack(method.delivery_tag)
        elif verb == "nack":
            ch.basic_nack(method.delivery_tag, requeue=requeue)
        else:
            ch.basic_reject(method.delivery_tag, requeue=requeue)
    ch.cancel()
    found["stop"] = True
    if watcher:
        watcher.join()
    time.sleep(0.5)
    left = ch.queue_declare(queue, passive=True).method.message_count
    note = f"left in the source queue: {left}"
    if dlq:
        note += "; dead-letter headers: " + json.dumps(found.get("headers"), default=str)
    rec.report(note)


QUORUM = {"x-queue-type": "quorum"}

fresh("c1")
run("1. classic queue, basic.nack requeue=true (5 s window)", "c1", "nack", True, 5)

fresh("q2", QUORUM)
run("2. quorum queue, defaults, basic.nack requeue=true (5 s window)", "q2", "nack", True, 5)

dlx = with_dlq("q3")
fresh("q3", {**QUORUM, "x-delivery-limit": 3, "x-dead-letter-exchange": dlx})
run("3. quorum queue, x-delivery-limit=3 + DLX, basic.nack requeue=true (5 s window)", "q3", "nack", True, 5, "dlq.q3")

dlx = with_dlq("q4")
fresh("q4", {**QUORUM, "x-delivery-limit": 3, "x-dead-letter-exchange": dlx})
run("4. quorum queue, x-delivery-limit=3 + DLX, basic.reject requeue=true", "q4", "reject", True, 20, "dlq.q4")

fresh("q5", QUORUM)
run("5. quorum queue, defaults, basic.reject requeue=true, no DLX", "q5", "reject", True, 20)

dlx = with_dlq("c6")
fresh("c6", {"x-dead-letter-exchange": dlx})
run("6. classic queue + DLX, basic.nack requeue=false", "c6", "nack", False, 20, "dlq.c6")

fresh("c7")
run("7. classic queue, no DLX, basic.nack requeue=false", "c7", "nack", False, 20)

conn.close()
