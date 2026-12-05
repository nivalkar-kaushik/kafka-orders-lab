# CLAUDE.md

## Purpose

Learning project for Apache Kafka. FastAPI is only a thin HTTP layer to publish events. The goal is to understand Kafka (topics, partitions, keys, offsets, consumer groups, rebalancing), not FastAPI. Keep the web code minimal and put the effort into the Kafka code and the explanations around it.

A second goal is to measure the effect of Kafka. The same slow work is run two ways: inline in the request (no Kafka) and offloaded through Kafka (API returns 202, a consumer does the work). A load-testing tool compares latency, throughput and consumer lag for both.

### Why Kafka and not Celery

Offloading work out of a request can also be done with Celery plus Redis or RabbitMQ, and for plain "run this function later" Celery is usually the better fit (built-in retries, delays, schedules, results). Kafka is a durable, replayable event log, not a task queue. This project uses Kafka because I am learning it and because it does things a task queue does not:

- Messages stay in the topic after they are consumed (retention period), so history can be replayed by resetting offsets.
- Many independent consumer groups can each read all messages of the same topic.
- Ordering is guaranteed within a partition (per key).
- High throughput scales with partition count.

Kafka gives no per-message retry, delayed delivery or priorities. Those have to be built by hand. The README must state this trade-off plainly and must not claim Kafka is faster than Celery for simple background jobs.

## Stack (decided)

- Python 3.11+ (3.12 pinned in `.python-version`), managed with uv (`pyproject.toml` + `uv.lock`)
- FastAPI + Uvicorn for the producer API
- aiokafka for both producer and consumer (async client)
- pydantic-settings for config from environment variables
- Kafka broker: `apache/kafka` Docker image in KRaft mode (no ZooKeeper), single node, via Docker Compose
- pytest + httpx for tests
- Locust for load testing (dev dependency, Python test scripts, web UI plus headless mode with CSV output)

Do not add a database, auth, ORM, or any other framework. Celery is optional and only added in Stage 3 if I ask for it. If something extra seems needed, ask first.

## Scenario

Order events.

- Request body for both endpoints: `{ "order_id": str, "customer_id": str, "amount": number }`.
- A simulated slow step lives in `app/slow_work.py` as `async def process_order(order)`. It does `await asyncio.sleep(SLOW_WORK_SECONDS)` to stand in for a database write, payment call or email. Default is 0.2 seconds, configurable by environment variable.
- `POST /orders/sync` (without Kafka): calls `process_order` inside the request, then returns 200. The client waits for the full slow step.
- `POST /orders` (with Kafka): publishes to the `orders` topic and returns 202 right away with the partition and offset. It does not call `process_order`.
- A separate consumer process reads from `orders`, calls the same `process_order`, and logs each event with its partition, offset, key and `order_id`. This consumer is required. Without it the 202 means nothing and the load test would only measure how fast Kafka accepts messages.
- Message key is `customer_id`, so all orders of one customer go to the same partition and stay ordered.
- Value is JSON (UTF-8).
- Both paths must run the exact same `process_order` code so the comparison is fair.

## Build in three stages

### Stage 1: producer API + one consumer

- Docker Compose file for a single KRaft broker, `KAFKA_NUM_PARTITIONS=3`, advertised listener `localhost:9092`.
- `app/config.py`: settings (`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`) with defaults for local use.
- `app/producer_api.py`: FastAPI app. Create and start one `AIOKafkaProducer` in the lifespan handler, stop it on shutdown. Use `send_and_wait` and return partition and offset.
- `app/slow_work.py`: the simulated slow step described in the Scenario section.
- `app/consumer.py`: runnable with `python -m app.consumer`. Uses `AIOKafkaConsumer` with a group id, `auto_offset_reset="earliest"`, and `enable_auto_commit=False`. Calls `process_order` for each message, then commits the offset manually (at-least-once delivery). Handle SIGINT/SIGTERM and close the consumer cleanly.
- Tests for the API using a fake producer injected through a FastAPI dependency, so tests do not need a running broker. Set the slow step to 0 seconds in tests.

Done when: posting 5 orders to `/orders` shows 5 log lines in the consumer with partition and offset, posting to `/orders/sync` returns only after the slow step, and restarting the consumer does not re-read committed messages.

### Stage 2: consumer groups and partitions

No new framework code. Add a README section with exact commands and what to observe:

- Run two consumers with the same `KAFKA_GROUP_ID`. Show that partitions are split between them.
- Stop one consumer and show the rebalance.
- Post orders with several `customer_id` values and show the same customer always lands on the same partition.
- Run a second consumer group (for example `analytics`) with a different group id and show it reads all the same messages independently of `order-processors`. This is something a task queue does not do.
- Replay demo: stop the consumers, reset a group's offsets to the beginning with `kafka-consumer-groups.sh --reset-offsets`, restart, and show the old messages are processed again.
- Show how to inspect the topic and group with the CLI scripts inside the container (`kafka-topics.sh`, `kafka-consumer-groups.sh`, `kafka-console-consumer.sh`), including the per-partition LAG column.

### Live dashboard (added before Stage 3)

- `app/dashboard.py` serves `app/static/dashboard.html` (one HTML file, plain JS, polls `/api/state` every second; no frontend framework or build step).
- Consumers started from the page are asyncio tasks in the dashboard process, each a real member of `DASHBOARD_GROUP_ID` (default `dashboard-processors`). They reuse `create_consumer` and `process_batches` from `app/consumer.py`.
- Load comes from a server-side producer loop (0 to 200 orders/s, 20 synthetic customer ids), not through the HTTP API.
- A lag monitor reads end offsets and the group's committed offsets once per second.
- Local only: control endpoints have no auth, so the server stays on 127.0.0.1.

### Stage 3: load test with and without Kafka

Goal: show the difference between inline processing and Kafka offloading with numbers.

- `locustfile.py` at the repo root. A `--tags` option or two user classes selects the target: `/orders/sync` or `/orders`. Each request uses a unique `order_id` and a `customer_id` picked from a pool of at least 20 synthetic ids, so messages spread across all 3 partitions.
- `benchmarks/README.md` with the exact commands, fixed load profile (for example 50 users, spawn rate 10 per second, 60 seconds, after a 10 second warm-up) and a results table to fill in.
- Run both targets with the same load profile and record: p50 and p95 latency, requests per second, failure count.
- For the Kafka run, also record consumer lag over time (`kafka-consumer-groups.sh --describe`) and the time until lag reaches 0 after the load stops.
- Run the Kafka case with 1 consumer and again with 3 consumers in the same group, to show partitions adding processing capacity.
- Optional, only if I ask: add a Celery plus Redis endpoint as a third case.

What the results should show, and what the README must say honestly: API latency drops sharply with Kafka because the request no longer waits for the work. The work itself is not faster. If requests arrive faster than the consumers can process them, lag grows. A local single broker in Docker shows the pattern, not production numbers.

## Layout

```
.
├── CLAUDE.md
├── README.md
├── docker-compose.yml
├── pyproject.toml
├── uv.lock
├── .python-version
├── .env.example
├── .gitignore
├── locustfile.py
├── app/
│   ├── __init__.py
│   ├── config.py
│   ├── schemas.py
│   ├── slow_work.py
│   ├── producer_api.py
│   ├── consumer.py
│   ├── demo.py
│   ├── dashboard.py
│   └── static/
│       └── dashboard.html
├── benchmarks/
│   └── README.md
├── docs/
│   └── dashboard.png
└── tests/
    ├── conftest.py
    ├── test_producer_api.py
    ├── test_consumer.py
    └── test_dashboard.py
```

## Commands

```
docker compose up -d                       # start Kafka
uv sync                                    # install pinned dependencies into .venv
uv run uvicorn app.producer_api:app --reload   # producer API on :8000
uv run python -m app.consumer              # consumer
uv run uvicorn app.dashboard:app --port 8080   # live dashboard on :8080
uv run pytest                              # tests, no broker needed
uv run locust -f locustfile.py --host http://localhost:8000                                  # load test with web UI
uv run locust -f locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8000    # headless run
docker compose down -v                     # stop Kafka and remove data
```

## Code conventions

- Comments explain Kafka behaviour (why a key, why manual commit, what a rebalance does), not obvious Python. Write them in present tense and make them self-contained. No ticket IDs, no references to earlier behaviour.
- Keep each module small. Flag any module over 800 lines.
- Config only through environment variables. No hardcoded hosts in code other than the local defaults in `config.py`.
- No machine-specific absolute paths in code, configs, or docs.
- When behaviour changes, update `README.md` (and `benchmarks/README.md` if load-test behaviour changes) in the same change.
- Docs style: engineer register, concrete nouns and numbers, no em dashes as a connector, no overclaiming.

## Data and security rules

- Use synthetic data only (for example `order_id="o-1001"`, `customer_id="c-42"`). No real customer or personal data in code, tests, logs, load-test scripts, or examples.
- No secrets in code, commits, logs, or this conversation. Use environment variables. `.env` stays gitignored, `.env.example` holds placeholders only.
- The local broker uses PLAINTEXT with no auth. State in the README that this is for local learning only and that a real deployment needs TLS and SASL or mTLS.
- Validate request bodies with Pydantic. Do not log full payloads in a real setting. Here, logging partition, offset, key and `order_id` is enough.

## Git rules

- Never run `git add`, `git commit`, or `git push` unless I ask for it in that same message. No auto-commits.
- When I do ask: create a branch off the default branch first, use a Conventional Commits message scoped to the requested work (for example `feat(consumer): commit offsets manually`), and do not add a Co-Authored-By trailer.

## Working style

- Before writing code, summarize the plan in a few lines and ask about anything ambiguous. Do not guess on requirements.
- For aiokafka or Kafka docs, ask me to clone or provide the docs locally instead of searching the web, so the examples match the version pinned in `pyproject.toml`.
- After each stage, explain in 5 to 10 lines what Kafka concept the code demonstrates, so I can use it as revision notes.
