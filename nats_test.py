# /// script
# requires-python = ">=3.11"
# dependencies = ["nats-py==2.17.0"]
# ///
"""NATS JetStream: one message that always fails, in five consumer setups."""
import asyncio
import json
import time
import uuid

import nats
from nats.js.api import ConsumerConfig

from common import N, Recorder, body

RUN = uuid.uuid4().hex[:6]


async def case(nc, js, n, title, window, on_fail, dead_letter=False, **cfg):
    stream, subject = f"S{n}{RUN}", f"orders{n}.{RUN}"
    await js.add_stream(name=stream, subjects=[subject])
    for i in range(N):
        await js.publish(subject, body(i))
    rec = Recorder(title)
    seen = {"advisories": 0, "last": None}
    dlq_stream = f"DLQ{n}{RUN}"

    async def advisory(msg):
        seen["advisories"] += 1
        seen["last"] = json.loads(msg.data)
        if dead_letter and seen["last"]["type"].endswith("max_deliver"):   # copy the stuck message into a dead-letter stream
            raw = await js.get_msg(stream, seen["last"]["stream_seq"])
            await js.publish(f"dlq{n}.{RUN}", raw.data, headers={
                "Dlq-Stream": stream, "Dlq-Seq": str(seen["last"]["stream_seq"]),
                "Dlq-Deliveries": str(seen["last"].get("deliveries"))})
            rec.dead = rec.now()

    if dead_letter:
        await js.add_stream(name=dlq_stream, subjects=[f"dlq{n}.{RUN}"])
    sub = await nc.subscribe(f"$JS.EVENT.ADVISORY.CONSUMER.*.{stream}.>", cb=advisory)
    psub = await js.pull_subscribe(subject, durable="worker", config=ConsumerConfig(**cfg))
    start = idle = time.monotonic()
    while time.monotonic() - start < window and time.monotonic() - idle < 4:
        try:
            msgs = await psub.fetch(10, timeout=0.5)
        except nats.errors.TimeoutError:
            continue
        for m in msgs:
            idle = time.monotonic()
            if rec.handle(m.data):
                await m.ack()
            elif on_fail == "nak":
                await m.nak()
            elif on_fail == "term":
                await m.term()
            # "none": the handler threw and nobody answered the server
    await asyncio.sleep(0.3)
    info = await js.consumer_info(stream, "worker")
    sinfo = await js.stream_info(stream)
    await sub.unsubscribe()
    rec.report(f"messages still stored in the stream: {sinfo.state.messages}; waiting for ack: {info.num_ack_pending}; "
               f"advisories received: {seen['advisories']}; last advisory: {json.dumps(seen['last'])}")


async def main():
    nc = await nats.connect("nats://localhost:4222")
    js = nc.jetstream()
    await case(nc, js, 1, "1. defaults, nak on failure (5 s window)", 5, "nak")
    await case(nc, js, 2, "2. ack_wait=2 s, handler throws and sends nothing (10 s window)", 10, "none", ack_wait=2)
    await case(nc, js, 3, "3. max_deliver=3, nak on failure", 20, "nak", max_deliver=3)
    await case(nc, js, 4, "4. max_deliver=3, backoff 1 s and 2 s, no answer on failure, advisory copied to a dead-letter stream",
               30, "none", True, max_deliver=3, backoff=[1, 2])
    await case(nc, js, 5, "5. defaults, term on failure", 20, "term")
    await nc.close()


asyncio.run(main())
