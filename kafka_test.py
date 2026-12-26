# /// script
# requires-python = ">=3.11"
# dependencies = ["confluent-kafka==2.16.2"]
# ///
"""Kafka: one message that always fails, with a classic consumer group and with a share group."""
import subprocess
import time
import uuid

from confluent_kafka import AcknowledgeType, Consumer, Producer, ShareConsumer, TopicPartition

from common import KEYS, N, POISON, Recorder, body

BOOT = "localhost:9092"
RUN = uuid.uuid4().hex[:6]          # fresh topic and group names on every run


def cli(tool, *args):
    cmd = ["docker", "compose", "exec", "-T", "kafka", f"/opt/kafka/bin/{tool}", "--bootstrap-server", BOOT, *args]
    return subprocess.run(cmd, capture_output=True, text=True).stdout


def topic(name, partitions=KEYS, config=None):
    extra = ["--config", config] if config else []
    cli("kafka-topics.sh", "--create", "--topic", name, "--partitions", str(partitions), *extra)


def group_config(group, config):
    cli("kafka-configs.sh", "--alter", "--entity-type", "groups", "--entity-name", group, "--add-config", config)


def publish(name):
    p = Producer({"bootstrap.servers": BOOT})
    for i in range(N):
        p.produce(name, body(i), partition=i % KEYS)   # one entity key per partition
    p.flush()


def classic(group, auto_commit):
    return Consumer({"bootstrap.servers": BOOT, "group.id": group, "auto.offset.reset": "earliest",
                     "enable.auto.commit": auto_commit, "group.protocol": "consumer"})


def lag(group, name):
    """Messages the group has not committed, summed over partitions."""
    c = classic(group, False)
    parts = [TopicPartition(name, p) for p in range(KEYS)]
    total = 0
    for tp in c.committed(parts, timeout=10):
        low, high = c.get_watermark_offsets(tp, timeout=10)
        total += high - (tp.offset if tp.offset >= 0 else low)
    c.close()
    return total


def read_dead(name, wait=10):
    """First record on a dead-letter topic: (headers, has a value)."""
    c = classic(f"reader-{name}", False)
    c.subscribe([name])
    end = time.monotonic() + wait
    found = None
    while time.monotonic() < end and found is None:
        m = c.poll(0.5)
        if m is not None and not m.error():
            found = ({k: (v.decode(errors="replace") if v else v) for k, v in (m.headers() or [])}, m.value() is not None)
    c.close()
    return found


# 1. Classic group: catch the error, log it, carry on. Offsets commit automatically.
t, g = f"t1-{RUN}", f"g1-{RUN}"
topic(t); publish(t)
rec = Recorder("1. classic group, catch the exception and continue, auto-commit")
c = classic(g, True); c.subscribe([t])
idle = time.monotonic()
while time.monotonic() - idle < 4:
    m = c.poll(0.5)
    if m is None or m.error():
        continue
    idle = time.monotonic()
    rec.handle(m.value())            # a failure is only logged
c.close()
rec.report(f"uncommitted messages left for the group: {lag(g, t)} (the poison counts as consumed)")

# 2. Classic group: the consumer crashes on the error and is restarted. Commit after each success.
t, g = f"t2-{RUN}", f"g2-{RUN}"
topic(t); publish(t)
rec = Recorder("2. classic group, crash on the exception and restart (15 s window)")
restarts = 0
start = time.monotonic()
while time.monotonic() - start < 15:
    c = classic(g, False); c.subscribe([t])
    while time.monotonic() - start < 15:
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        if not rec.handle(m.value()):
            restarts += 1
            break                    # process dies here, nothing committed for this message
        c.commit(message=m, asynchronous=False)
    c.close()
rec.report(f"restarts: {restarts}; uncommitted messages left for the group: {lag(g, t)}")

# 3. Classic group: retry in place three times with a pause, then publish to a dead-letter topic.
t, g, d = f"t3-{RUN}", f"g3-{RUN}", f"t3-{RUN}.dlt"
topic(t); topic(d, 1); publish(t)
rec = Recorder("3. classic group, 3 attempts with 0.5 s and 1 s pauses, then a dead-letter topic")
out = Producer({"bootstrap.servers": BOOT})
c = classic(g, False); c.subscribe([t])
idle = time.monotonic()
while time.monotonic() - idle < 4:
    m = c.poll(0.5)
    if m is None or m.error():
        continue
    idle = time.monotonic()
    for attempt in (1, 2, 3):
        if rec.handle(m.value()):
            break
        if attempt < 3:
            time.sleep(0.5 * attempt)
    else:
        out.produce(d, m.value(), headers={"dlt.topic": m.topic(), "dlt.partition": str(m.partition()),
                                           "dlt.offset": str(m.offset()), "dlt.attempts": "3",
                                           "dlt.error": "ValueError: cannot process"})
        out.flush()
        rec.dead = rec.now()
    c.commit(message=m, asynchronous=False)
c.close()
rec.report(f"uncommitted messages left: {lag(g, t)}; dead-letter record: {read_dead(d)}")


def share_case(title, n, ack, dlq, limit=None):
    t, g = f"t{n}-{RUN}", f"g{n}-{RUN}"
    topic(t); publish(t)
    group_config(g, "share.auto.offset.reset=earliest")
    if limit:
        group_config(g, f"share.delivery.count.limit={limit}")
    d = None
    if dlq:
        d = f"dlq.t{n}-{RUN}"
        topic(d, 1, "errors.deadletterqueue.group.enable=true")
        group_config(g, f"errors.deadletterqueue.topic.name={d}")
        group_config(g, "errors.deadletterqueue.copy.record.enable=true")
    rec = Recorder(title)
    c = ShareConsumer({"bootstrap.servers": BOOT, "group.id": g, "share.acknowledgement.mode": "explicit"})
    c.subscribe([t])
    idle = time.monotonic()
    while time.monotonic() - idle < 6:
        for m in c.poll(0.5):
            if m.error():
                continue
            idle = time.monotonic()
            c.acknowledge(m, AcknowledgeType.ACCEPT if rec.handle(m.value()) else ack)
        c.commit_sync()
    c.close()
    dead = read_dead(d) if d else None
    if dead:
        rec.dead = [x for x, i, s in rec.events if s == "fail"][-1]
    rec.report(f"dead-letter record (headers, value copied): {dead}" if d else "no dead-letter topic configured")


share_case("4. share group, defaults (limit 5), RELEASE on failure, no dead-letter topic", 4, AcknowledgeType.RELEASE, False)
share_case("5. share group, limit 3, RELEASE on failure, broker dead-letter topic", 5, AcknowledgeType.RELEASE, True, 3)
share_case("6. share group, REJECT on failure, broker dead-letter topic", 6, AcknowledgeType.REJECT, True)
