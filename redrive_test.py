# /// script
# requires-python = ">=3.11"
# dependencies = ["pika==1.5.2", "confluent-kafka==2.16.2", "nats-py==2.17.0"]
# ///
"""Redrive: what happens when a dead-lettered message is sent back to where it came from.

One entity ("account-7") gets two updates. Version 1 fails and is dead-lettered, version 2 is
processed, then version 1 is redriven. The script prints the order in which the handler applied them.
"""
import asyncio
import json
import subprocess
import time
import uuid
import warnings

import nats
import pika
from confluent_kafka import AcknowledgeType, Consumer, Producer, ShareConsumer
from nats.js.api import ConsumerConfig

warnings.filterwarnings("ignore", category=DeprecationWarning)
RUN = uuid.uuid4().hex[:6]
BOOT = "localhost:9092"


def update(v):
    return json.dumps({"account": "account-7", "version": v}).encode()


class Handler:
    """Fails on version 1 until `fixed` is set. Remembers what it applied, in order."""

    def __init__(self):
        self.fixed = False
        self.applied = []
        self.failed = 0

    def __call__(self, raw):
        v = json.loads(raw)["version"]
        if v == 1 and not self.fixed:
            self.failed += 1
            return False
        self.applied.append(v)
        return True


def show(title, h, note=""):
    print(f"## {title}")
    print(f"failed attempts on version 1 : {h.failed}")
    print(f"versions applied, in order   : {h.applied}")
    print(f"state after the redrive      : version {h.applied[-1] if h.applied else None}")
    if note:
        print(f"note                         : {note}")
    print()


# ---------------------------------------------------------------- RabbitMQ
def rabbit():
    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    ch.confirm_delivery()

    def setup(name, args=None):
        ch.exchange_declare(f"dlx.{name}", "fanout", durable=True)
        for q in (name, f"dlq.{name}"):
            ch.queue_delete(q)
        ch.queue_declare(f"dlq.{name}", durable=True)
        ch.queue_bind(f"dlq.{name}", f"dlx.{name}")
        ch.queue_declare(name, durable=True, arguments={"x-dead-letter-exchange": f"dlx.{name}", **(args or {})})

    def work(queue, h, idle=1.0):
        last = time.monotonic()
        for method, props, raw in ch.consume(queue, inactivity_timeout=0.1):
            if method is None:
                if time.monotonic() - last > idle:
                    break
                continue
            last = time.monotonic()
            if h(raw):
                ch.basic_ack(method.delivery_tag)
            else:
                ch.basic_nack(method.delivery_tag, requeue=False)
        ch.cancel()

    def redrive(name, crash_before_ack=False):
        """Move everything from the dead-letter queue back to the source queue."""
        moved = 0
        while True:
            method, props, raw = ch.basic_get(f"dlq.{name}")
            if method is None:
                return moved, None
            ch.basic_publish("", name, raw, pika.BasicProperties(delivery_mode=2, headers=props.headers))
            moved += 1
            if crash_before_ack:
                ch.basic_nack(method.delivery_tag, requeue=True)   # the tool died before it could ack
                crash_before_ack = False
                continue
            ch.basic_ack(method.delivery_tag)
            last_headers = props.headers
            if ch.queue_declare(f"dlq.{name}", passive=True).method.message_count == 0:
                return moved, last_headers

    # A. order: v1 dead-lettered, v2 processed, consumer fixed, v1 redriven
    setup("ra"); h = Handler()
    ch.basic_publish("", "ra", update(1)); work("ra", h)
    ch.basic_publish("", "ra", update(2)); work("ra", h)
    h.fixed = True
    redrive("ra"); work("ra", h)
    show("RabbitMQ A. redrive after the fix", h)

    # B. redrive before the fix
    setup("rb"); h = Handler()
    ch.basic_publish("", "rb", update(1)); work("rb", h)
    for _ in range(3):
        redrive("rb"); work("rb", h)
    method, props, raw = ch.basic_get("dlq.rb", auto_ack=True)
    death = props.headers["x-death"][0]
    show("RabbitMQ B. three redrives while the consumer is still broken", h,
         f"back in the dead-letter queue with x-death count={death['count']}, reason={death['reason']}")

    # C. the redrive tool crashes between publish and ack
    setup("rc"); h = Handler()
    ch.basic_publish("", "rc", update(1)); work("rc", h)
    h.fixed = True
    moved, _ = redrive("rc", crash_before_ack=True); work("rc", h)
    show("RabbitMQ C. redrive tool dies after publishing, before acking the dead-letter queue", h,
         f"messages published back: {moved}")

    # D. retry loop: the dead-letter queue has a 1 s TTL and dead-letters back into the source
    ch.exchange_declare("dlx.rd", "fanout", durable=True)
    ch.exchange_declare("back.rd", "fanout", durable=True)
    for q in ("rd", "wait.rd"):
        ch.queue_delete(q)
    ch.queue_declare("rd", durable=True, arguments={"x-dead-letter-exchange": "dlx.rd"})
    ch.queue_declare("wait.rd", durable=True, arguments={"x-message-ttl": 1000, "x-dead-letter-exchange": "back.rd"})
    ch.queue_bind("wait.rd", "dlx.rd"); ch.queue_bind("rd", "back.rd")
    h = Handler()
    ch.basic_publish("", "rd", update(1))
    counts = []
    start = time.monotonic()
    for method, props, raw in ch.consume("rd", inactivity_timeout=0.1):
        if time.monotonic() - start > 6.5:
            break
        if method is None:
            continue
        h(raw)
        deaths = (props.headers or {}).get("x-death", [])
        counts.append({d["queue"]: d["count"] for d in deaths})
        ch.basic_nack(method.delivery_tag, requeue=False)
    ch.cancel()
    show("RabbitMQ D. delay queue with a 1 s TTL that dead-letters back to the source (6.5 s window)", h,
         f"x-death counts seen by the consumer on the last delivery: {counts[-1]}")
    conn.close()


# ---------------------------------------------------------------- Kafka share group
def kafka():
    def cli(tool, *args):
        subprocess.run(["docker", "compose", "exec", "-T", "kafka", f"/opt/kafka/bin/{tool}",
                        "--bootstrap-server", BOOT, *args], capture_output=True)

    t, g, d = f"acc-{RUN}", f"gacc-{RUN}", f"dlq.acc-{RUN}"
    cli("kafka-topics.sh", "--create", "--topic", t, "--partitions", "1")
    cli("kafka-topics.sh", "--create", "--topic", d, "--partitions", "1", "--config", "errors.deadletterqueue.group.enable=true")
    for cfg in ("share.auto.offset.reset=earliest", f"errors.deadletterqueue.topic.name={d}",
                "errors.deadletterqueue.copy.record.enable=true"):
        cli("kafka-configs.sh", "--alter", "--entity-type", "groups", "--entity-name", g, "--add-config", cfg)
    p = Producer({"bootstrap.servers": BOOT})
    h = Handler()
    offsets = []

    def work(idle=5):
        c = ShareConsumer({"bootstrap.servers": BOOT, "group.id": g, "share.acknowledgement.mode": "explicit",
                           "log_level": 3})
        c.subscribe([t])
        last = time.monotonic()
        while time.monotonic() - last < idle:
            for m in c.poll(0.5):
                if m.error():
                    continue
                last = time.monotonic()
                ok = h(m.value())
                offsets.append((json.loads(m.value())["version"], m.offset(), "ok" if ok else "rejected"))
                c.acknowledge(m, AcknowledgeType.ACCEPT if ok else AcknowledgeType.REJECT)
            c.commit_sync()
        c.close()

    p.produce(t, update(1), key="account-7"); p.flush(); work()
    p.produce(t, update(2), key="account-7"); p.flush(); work()
    h.fixed = True
    r = Consumer({"bootstrap.servers": BOOT, "group.id": f"redrive-{RUN}", "auto.offset.reset": "earliest",
                  "enable.auto.commit": False})
    r.subscribe([d])
    end = time.monotonic() + 15
    headers = None
    while time.monotonic() < end:
        m = r.poll(0.5)
        if m is None or m.error():
            continue
        headers = {k: v.decode() for k, v in m.headers() or []}
        p.produce(t, m.value(), key=m.key()); p.flush()       # same key, so the same partition
        r.commit(message=m, asynchronous=False)
        break
    r.close()
    work()
    show("Kafka share group, broker dead-letter topic. Redrive after the fix", h,
         f"(version, offset in the source topic, result): {offsets}; dead-letter headers: {headers}")


# ---------------------------------------------------------------- NATS JetStream
async def jetstream():
    nc = await nats.connect("nats://localhost:4222")
    js = nc.jetstream()
    stream, subject = f"ACC{RUN}", f"acc.{RUN}"
    await js.add_stream(name=stream, subjects=[subject])
    h = Handler()
    seqs = []
    stuck = []

    async def advisory(msg):
        stuck.append(json.loads(msg.data)["stream_seq"])

    await nc.subscribe(f"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{stream}.>", cb=advisory)
    psub = await js.pull_subscribe(subject, durable="worker", config=ConsumerConfig(max_deliver=2))

    async def work(idle=1.5):
        last = time.monotonic()
        while time.monotonic() - last < idle:
            try:
                msgs = await psub.fetch(10, timeout=0.3)
            except nats.errors.TimeoutError:
                continue
            for m in msgs:
                last = time.monotonic()
                ok = h(m.data)
                seqs.append((json.loads(m.data)["version"], m.metadata.sequence.stream, "ok" if ok else "nak"))
                await (m.ack() if ok else m.nak())

    await js.publish(subject, update(1)); await work()
    await js.publish(subject, update(2)); await work()
    h.fixed = True
    await work()                                   # the fix alone does not bring the message back
    after_fix = list(h.applied)
    raw = await js.get_msg(stream, stuck[0])       # redrive: read it by sequence and publish it again
    await js.publish(subject, raw.data)
    await work()
    show("NATS JetStream, max_deliver=2. Redrive after the fix", h,
         f"applied after the fix but before the redrive: {after_fix}; "
         f"(version, stream sequence, result): {seqs}; sequence named in the advisory: {stuck}")
    await nc.close()


rabbit()
kafka()
asyncio.run(jetstream())
