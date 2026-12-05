# Kafka orders lab

A learning project for Apache Kafka. A small FastAPI app publishes order events. A consumer process reads them and does the slow work. The same slow step (`app/slow_work.py`, 0.2 s by default) also runs inline behind a second endpoint, so the two approaches can be compared.

| Endpoint | What happens | Response |
|---|---|---|
| `POST /orders/sync` | Runs the slow step inside the request | 200 after about 0.2 s |
| `POST /orders` | Publishes to the `orders` topic, returns immediately | 202 with `partition` and `offset` |

The message key is `customer_id`, so every order of one customer goes to the same partition and is processed in order. The value is UTF-8 JSON.

## Kafka vs a task queue (Celery)

To run a function later, Celery with Redis or RabbitMQ is usually the better tool. It has per-task retries, delayed tasks, schedules and result storage built in. Kafka has none of these; they have to be built by hand. Kafka is not faster than Celery for simple background jobs.

This project uses Kafka because Kafka is a durable, replayable log, which a task queue is not:

- Messages stay in the topic after they are consumed, for the retention period. Resetting a group's offsets replays history.
- Any number of consumer groups can each read every message of the same topic, independently.
- Ordering is guaranteed within a partition, which means per key here.
- Throughput scales with the number of partitions.

## Setup

Requirements: Docker with Compose, and [uv](https://docs.astral.sh/uv/).

```
uv sync                       # creates .venv with pinned versions from uv.lock
cp .env.example .env          # optional; defaults work for local use
docker compose up -d          # starts Kafka 4.3.2 (KRaft, single node) and creates the topic
```

`docker compose up -d` starts two services:

- `kafka`: one broker that is also its own KRaft controller, listening on `localhost:9092`.
- `kafka-init`: a one-shot job that waits for the broker to report healthy, runs `kafka-topics.sh --create --if-not-exists` for `orders` with 3 partitions, and exits. `docker compose ps -a` shows it as `Exited (0)`.

The topic is created up front because auto-creation happens only on the first produce. Without it, a consumer started before any order is posted has no topic to subscribe to.

## Configuration

All settings come from environment variables (or `.env`). Defaults are in `app/config.py`.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address for the first connection |
| `KAFKA_TOPIC` | `orders` | Topic for order events |
| `KAFKA_GROUP_ID` | `order-processors` | Consumer group id |
| `SLOW_WORK_SECONDS` | `0.2` | Duration of the simulated slow step |

## Stage 1: run the producer API and one consumer

Terminal 1, the API:

```
uv run uvicorn app.producer_api:app --reload
```

Terminal 2, the consumer:

```
uv run python -m app.consumer
```

Terminal 3, post 5 orders with synthetic ids:

```
for i in 1 2 3 4 5; do
  curl -s -X POST localhost:8000/orders -H 'content-type: application/json' \
    -d "{\"order_id\":\"o-100$i\",\"customer_id\":\"c-$((i % 3))\",\"amount\":100}"; echo
done
```

Each call returns within a few milliseconds with something like `{"topic":"orders","partition":2,"offset":0}`. The consumer logs one line per order:

```
INFO app.consumer processed partition=2 offset=0 key=c-1 order_id=o-1001
```

Orders with the same `customer_id` always show the same partition. Each partition numbers its offsets separately, starting at 0.

Compare response times of the two endpoints:

```
curl -s -o /dev/null -w "sync:  %{http_code} %{time_total}s\n" -X POST localhost:8000/orders/sync \
  -H 'content-type: application/json' -d '{"order_id":"o-2001","customer_id":"c-1","amount":10}'
curl -s -o /dev/null -w "kafka: %{http_code} %{time_total}s\n" -X POST localhost:8000/orders \
  -H 'content-type: application/json' -d '{"order_id":"o-2002","customer_id":"c-1","amount":10}'
```

On a local run, sync took 0.203 s (the slow step) and the Kafka path 0.004 s (the broker acknowledging the write). The work itself takes the same 0.2 s in both cases; on the Kafka path the consumer does it after the response.

### Committed offsets survive a restart

Stop the consumer with Ctrl+C. It finishes the current record, leaves the group, and logs `consumer stopped`. Start it again: it logs `consumer started` and processes nothing old, because it resumes from the group's committed offsets. Check them:

```
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group order-processors
```

`CURRENT-OFFSET` (committed by the group) equals `LOG-END-OFFSET` (next offset the broker will assign) on each partition, so `LAG` is 0.

### Delivery guarantee

The consumer sets `enable_auto_commit=False` and commits `offset + 1` for a record only after `process_order` returns. That is at-least-once delivery: if the process dies between finishing the work and committing, the record is processed again after restart. Real processing code therefore needs to be idempotent, for example by ignoring an `order_id` it has already handled.

A record that is not valid JSON or fails validation is logged with its partition and offset, then committed and skipped. Kafka has no built-in dead-letter queue; a real system would publish such records to a separate topic for inspection.

The consumer processes one record at a time. One consumer therefore handles at most `1 / SLOW_WORK_SECONDS` orders per second (5 per second at 0.2 s). Stage 3 uses this limit to show lag building up and more consumers draining it faster.

## Stage 2: consumer groups and partitions

No new code. Every step runs the same consumer with different settings and inspects the result with the Kafka CLI scripts inside the container. Output below comes from real runs, trimmed to the relevant lines. Your offsets and member ids will differ.

Start Kafka and the API first (terminal 1):

```
docker compose up -d
uv run uvicorn app.producer_api:app --reload
```

To save typing, define two shell helpers in each terminal that needs them:

```
K() { docker compose exec kafka /opt/kafka/bin/"$@" --bootstrap-server localhost:9092; }
post() { curl -s -X POST localhost:8000/orders -H 'content-type: application/json' \
  -d "{\"order_id\":\"$1\",\"customer_id\":\"$2\",\"amount\":100}"; echo "  <- $1 $2"; }
```

`K kafka-consumer-groups.sh --list` then runs `kafka-consumer-groups.sh --list --bootstrap-server localhost:9092` inside the broker container.

### 2.1 Two consumers in one group split the partitions

Terminal 2 and terminal 3, the same command in each:

```
uv run python -m app.consumer
```

When the second consumer joins, the group rebalances. Each consumer logs its new assignment:

```
consumer A: Setting newly assigned partitions {TopicPartition(topic='orders', partition=2), TopicPartition(topic='orders', partition=0)}
consumer B: Setting newly assigned partitions {TopicPartition(topic='orders', partition=1)}
```

Check from the broker's side (terminal 4):

```
K kafka-consumer-groups.sh --describe --group order-processors --members --verbose
```

```
CONSUMER-ID                       #PARTITIONS  CURRENT-ASSIGNMENT
aiokafka-0.15.0-202719f5-...      2            orders:0,2
aiokafka-0.15.0-8fdc8a13-...      1            orders:1
```

What to observe:
- Every partition has exactly one owner in the group. 3 partitions over 2 consumers gives a 2 and 1 split.
- A third consumer gets one partition each. A fourth would get nothing and sit idle, because the partition count caps the parallelism of a group.
- aiokafka's default assignor is round-robin; the elected group leader (one of the consumers) computes the assignment, and the broker hands it out.

### 2.2 The same key always goes to the same partition

With both consumers running, post 12 orders: 6 customers, twice each.

```
n=1; for round in 1 2; do for c in c-11 c-12 c-13 c-14 c-15 c-16; do
  post o-$((3000 + n)) $c; n=$((n + 1)); done; done
```

```
{"topic":"orders","partition":0,"offset":0}  <- o-3001 c-11
{"topic":"orders","partition":0,"offset":1}  <- o-3002 c-12
{"topic":"orders","partition":0,"offset":2}  <- o-3003 c-13
{"topic":"orders","partition":2,"offset":6}  <- o-3004 c-14
{"topic":"orders","partition":0,"offset":3}  <- o-3005 c-15
{"topic":"orders","partition":1,"offset":4}  <- o-3006 c-16
{"topic":"orders","partition":0,"offset":4}  <- o-3007 c-11
...
{"topic":"orders","partition":2,"offset":7}  <- o-3010 c-14
{"topic":"orders","partition":1,"offset":5}  <- o-3012 c-16
```

What to observe:
- Round 2 sends each customer to the same partition as round 1. c-14 is on partition 2 both times, c-16 on partition 1.
- The split is uneven: 4 of 6 customers hashed to partition 0. Hashing spreads keys evenly only over many keys. With few keys, or one very busy customer, one partition and its consumer get most of the load (a "hot partition"). Stage 3 uses a pool of 20+ customer ids for this reason.
- Each consumer's log shows only its own partitions, and within a partition the offsets are processed in order.

### 2.3 Stopping a consumer triggers a rebalance

Press Ctrl+C in terminal 3. That consumer logs:

```
15:17:15,580 LeaveGroup request succeeded
15:17:15,581 consumer stopped
```

Less than a second later, the remaining consumer logs:

```
15:17:16,292 Revoking previously assigned partitions frozenset({TopicPartition(topic='orders', partition=0), TopicPartition(topic='orders', partition=2)})
15:17:16,298 Setting newly assigned partitions {TopicPartition(topic='orders', partition=0), TopicPartition(topic='orders', partition=1), TopicPartition(topic='orders', partition=2)}
```

What to observe:
- The survivor now owns all 3 partitions and continues each one from the group's committed offset. No order is lost or skipped.
- The rebalance is fast because the consumer sent LeaveGroup on shutdown. A consumer killed with `kill -9` sends nothing, so the broker waits for its session timeout (aiokafka default 10 s) before reassigning, and those partitions are not processed in the meantime.
- During a rebalance all members of the group pause briefly. Frequent restarts therefore slow down the whole group, not just the restarting member.
- A rebalance can take a partition away while the consumer still holds records it fetched for it. The consumer checks its assignment before each record and drops the rest of a revoked partition's batch. If the partition is revoked during `process_order`, the commit is rejected and the consumer logs `commit rejected, partition reassigned during processing`. The new owner then processes that record again from the last committed offset. This is at-least-once delivery during a rebalance: a duplicate, never a loss.

### 2.4 A second consumer group reads everything independently

Stop all consumers. Start one consumer in a new group called `analytics`:

```
KAFKA_GROUP_ID=analytics uv run python -m app.consumer
```

It processes every order in the topic, from offset 0 on each partition (22 records in the run above), even though `order-processors` processed them already. Compare the two groups:

```
K kafka-consumer-groups.sh --describe --all-groups
```

```
GROUP             PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
analytics         0          8               8               0
analytics         1          6               6               0
analytics         2          8               8               0
order-processors  0          8               8               0
order-processors  1          6               6               0
order-processors  2          8               8               0
```

What to observe:
- Each group has its own committed offset per partition. Reading in one group does not move or delete anything for another group.
- A new group with no committed offsets starts at `auto_offset_reset="earliest"`, which means the oldest retained record.
- This is the main difference from a task queue. In Celery one worker takes a task and it is gone. In Kafka a billing service, an analytics job and a fraud check can each read the full order stream, at their own pace, without the producer knowing about them.

### 2.5 Replay: reset a group's offsets

Offsets can only be reset while the group has no running members. Stop the `analytics` consumer, then preview the change with `--dry-run`:

```
K kafka-consumer-groups.sh --group analytics --topic orders --reset-offsets --to-earliest --dry-run
```

```
GROUP      TOPIC   PARTITION  NEW-OFFSET
analytics  orders  0          0
analytics  orders  1          0
analytics  orders  2          0
```

Apply it with `--execute` instead of `--dry-run`, then start the consumer again:

```
K kafka-consumer-groups.sh --group analytics --topic orders --reset-offsets --to-earliest --execute
KAFKA_GROUP_ID=analytics uv run python -m app.consumer
```

All 22 records are processed a second time.

Other reset targets:

| Option | Effect |
|---|---|
| `--to-earliest` | Oldest retained record |
| `--to-latest` | Skip everything; only new records are read |
| `--to-offset 5` | A fixed offset |
| `--shift-by -2` | Move back 2 records |
| `--to-datetime 2026-12-05T15:00:00.000` | First record at or after that time |
| `--topic orders:2` | Limit the reset to partition 2 |

Resetting a group that still has a running member fails:

```
Error: Assignments can only be reset if the group 'order-processors' is inactive, but the current state is Stable.
```

What to observe:
- Replay is possible because consuming does not delete records. They stay until the retention period ends (7 days by default, `retention.ms`).
- Replaying runs `process_order` again for every record. In a real system that would repeat side effects such as payments or emails, so a group is only replayed when its processing is idempotent or is meant to be rebuilt, for example an analytics table.

### 2.6 Inspect topics, offsets and messages with the CLI

Topic layout:

```
K kafka-topics.sh --describe --topic orders
```

```
Topic: orders  PartitionCount: 3  ReplicationFactor: 1  Configs: min.insync.replicas=1
  Topic: orders  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
  Topic: orders  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
  Topic: orders  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

`Leader` is the broker that serves reads and writes for the partition. `Replicas` and `Isr` (in-sync replicas) list a single broker because this setup has only one. With 3 brokers and replication factor 3, each partition would keep copies on 3 brokers and survive the loss of 2.

End offset of each partition (the number of records written so far):

```
K kafka-get-offsets.sh --topic orders
```

```
orders:0:8
orders:1:6
orders:2:8
```

Group progress and lag per partition:

```
K kafka-consumer-groups.sh --describe --group order-processors
```

`LAG = LOG-END-OFFSET - CURRENT-OFFSET` is the number of records the group has not processed yet. To watch lag build up, stop all consumers, post a few orders, run `--describe` again, then start a consumer and watch it drop back to 0.

Read raw messages with keys, partitions and offsets:

```
K kafka-console-consumer.sh --topic orders --from-beginning --max-messages 4 \
  --formatter-property print.key=true \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true
```

```
Partition:0  Offset:0  c-11  {"order_id": "o-3001", "customer_id": "c-11", "amount": 100.0}
Partition:0  Offset:1  c-12  {"order_id": "o-3002", "customer_id": "c-12", "amount": 100.0}
Partition:0  Offset:2  c-13  {"order_id": "o-3003", "customer_id": "c-13", "amount": 100.0}
Partition:0  Offset:3  c-15  {"order_id": "o-3005", "customer_id": "c-15", "amount": 100.0}
```

Read one partition from a given offset:

```
K kafka-console-consumer.sh --topic orders --partition 2 --offset 0 --max-messages 2 \
  --formatter-property print.key=true
```

What to observe:
- The console consumer joins its own throwaway group (`console-consumer-71436` in `--list`), so reading with it does not affect `order-processors` or `analytics`.
- `--from-beginning` reads all partitions, but the output is ordered only within a partition, never across them.
- The console consumer prints full payloads. That is fine for synthetic local data, but on a real cluster it exposes customer data to whoever runs it, so access to it is restricted by ACLs.

## Live dashboard

A browser page to watch the Stage 2 behaviour live: set a produce rate, add and remove consumers, and see partitions move, lag grow and drain, and which consumer handles which order.

```
docker compose up -d
uv run uvicorn app.dashboard:app --port 8080
```

Open http://localhost:8080.

![Dashboard with 4 consumers at 10 orders/s: consumer-4 is idle because the topic has 3 partitions, and partition 0 carries most of the lag](docs/dashboard.png)

| Control or panel | What it does |
|---|---|
| Rate slider and presets | Publishes 0 to 200 synthetic orders per second, keyed by 20 customer ids (`c-1` to `c-20`) |
| + Add consumer / remove | Starts or stops one member of group `dashboard-processors` (up to 6) |
| Consumers | Each member's partitions, the order it is processing now, and its processed count |
| Partitions | End offset, committed offset and lag per partition, coloured by the owning consumer |
| Total lag chart | Sum of lag over the last 2 minutes, sampled every second |
| Recently processed | The last 40 records: consumer, partition, offset, key, order_id, and whether the commit was accepted |

Things to try:

1. **Lag without consumers.** Set 10/s with no consumers. Lag climbs by about 10 per second.
2. **One consumer is not enough.** Add 1 consumer. It owns P0, P1 and P2 and processes about 5/s (0.2 s each), so lag still grows by about 5 per second.
3. **Scaling out.** Add 2 more. After the rebalance each owns one partition, processing reaches about 15/s, and lag drains. In a local run, a backlog of 106 dropped to 14 in 12 seconds with 3 consumers.
4. **The partition limit.** Add a 4th consumer. One of them shows "no partition (idle)": a group cannot use more consumers than the topic has partitions.
5. **Rebalance during work.** Remove a consumer while load is running. Its partitions move to the others within about a second. Occasionally a record shows "rejected" in the commit column: the partition moved while that record was being processed, so the new owner processes it again (at-least-once).
6. **Hot partitions.** Kafka's default partitioner maps the 20 customer ids unevenly: P0 gets 9 (45%), P1 gets 8 (40%), P2 gets 3 (15%). At 10/s, P0 receives 4.5 orders/s against a limit of about 5/s for the one consumer that owns it, so P0 carries most of the lag and recovers slowly after each rebalance pause. This is also why 2 consumers do not handle 10/s: one of them owns two partitions and needs 8.5/s. Throughput is limited per partition, not per consumer.

How it works:

- The dashboard server (`app/dashboard.py`, `app/demo.py`) runs the load generator, the consumers and a lag monitor as asyncio tasks in one process. Each consumer is a real `AIOKafkaConsumer` in the group, using the same `create_consumer` and `process_batches` code as `python -m app.consumer`, so rebalances and commits behave the same.
- The load generator publishes directly with an `AIOKafkaProducer` rather than through `POST /orders`, so the page shows Kafka behaviour, not HTTP latency. Stage 3 measures HTTP latency with Locust.
- The lag monitor uses the admin client to read the group's committed offsets and a group-less consumer to read end offsets.
- The page (`app/static/dashboard.html`) is one HTML file with plain JavaScript that polls `GET /api/state` every second.
- Dashboard consumers use their own group, so they do not take partitions from consumers started in a terminal. To compare, run `KAFKA_GROUP_ID=dashboard-processors uv run python -m app.consumer` in a terminal: it joins the same group and shows up as a lag reduction but not as a card, because the page only lists members it started.

The control endpoints (`PUT /api/load`, `POST` and `DELETE /api/consumers`) have no authentication. Keep the server on 127.0.0.1, which is uvicorn's default.

## Tests

```
uv run pytest
```

The tests replace the Kafka producer with a fake through FastAPI's dependency override and set `SLOW_WORK_SECONDS=0`, so no broker is needed.

## Security note

The broker uses a PLAINTEXT listener with no authentication. This is for local learning only. A real deployment needs TLS for encryption plus SASL or mTLS for client authentication, ACLs per topic and group, and more than one broker. Logs contain only partition, offset, key and `order_id`, never full payloads. All ids in this repo are synthetic.

## Clean up

```
docker compose down -v        # stops Kafka; the topic and offsets are deleted with the container
```
