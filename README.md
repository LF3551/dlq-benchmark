# dlq-benchmark

Scripts for the article [The Dead Letter Queue That Stayed Empty: One Poison Message in RabbitMQ, Kafka and NATS](https://alekseialeinikov.com/en/blog/topics/architecture/dead-letter-queue-rabbitmq-kafka-nats-tested)
([German version](https://alekseialeinikov.com/de/blog/topics/architecture/dead-letter-queue-rabbitmq-kafka-nats-test)).

One message that can never be processed is sent through RabbitMQ, Apache Kafka and NATS JetStream.
Each script counts how often the broker delivers it, where it ends up, what the broker stores with it,
and whether the other messages are still processed.

## What is tested

| Script | Cases |
| --- | --- |
| `rabbitmq_test.py` | classic and quorum queues, `basic.nack` and `basic.reject`, with and without a dead letter exchange, delivery limit |
| `kafka_test.py` | classic consumer group (catch and continue, crash and restart, retry then publish), share group with the broker dead letter queue |
| `nats_test.py` | `nak`, no answer, `max_deliver`, backoff, `term`, a dead letter stream built on the `max_deliver` advisory |
| `redrive_test.py` | version 1 dead-lettered, version 2 applied, version 1 sent back; repeated redrive, a redrive tool that dies, a TTL loop |

Scenario in every case: 200 messages, five keys (`id % 5`), message 50 always fails.

## Versions

RabbitMQ 4.4.2, Apache Kafka 4.4.0, nats-server 2.15.4 (see `compose.yaml`);
pika 1.5.2, confluent-kafka 2.16.2, nats-py 2.17.0 (pinned inside each script).

## Run

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d
uv run rabbitmq_test.py
uv run kafka_test.py
uv run nats_test.py
uv run redrive_test.py
docker compose down
```

Every script prints one block per case: deliveries of the failing message, time of the first and last
failure, whether it reached a dead letter destination, and how many of the other 199 messages were processed.

## Limits

Single node per broker, so nothing here covers failover. 200 messages show behaviour and say nothing
about capacity. Managed services (Amazon SQS, Google Pub/Sub, Azure Service Bus) are not covered.
