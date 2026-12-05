"""Moving parts behind the live dashboard: load generator, consumer pool, lag monitor."""

import asyncio
import contextlib
import itertools
import logging
import random
import time
from collections import deque

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError

from app.config import get_settings
from app.consumer import create_consumer, process_batches
from app.producer_api import create_producer
from app.schemas import Order

log = logging.getLogger(__name__)

CUSTOMER_IDS = tuple(f"c-{n}" for n in range(1, 21))
MAX_RATE = 200
MAX_CONSUMERS = 6
FEED_SIZE = 40
LAG_HISTORY_SECONDS = 120


class LoadGenerator:
    """Publishes `rate` synthetic orders per second, keyed by customer_id."""

    TICK_SECONDS = 0.1

    def __init__(self, producer: AIOKafkaProducer, topic: str) -> None:
        self.producer = producer
        self.topic = topic
        self.rate = 0
        self.acked = 0
        self.failed = 0
        self._seq = itertools.count(1)
        self._run_id = time.strftime("%H%M%S")

    async def run(self) -> None:
        due = 0.0
        while True:
            started = time.monotonic()
            due = due + self.rate * self.TICK_SECONDS if self.rate else 0.0
            while due >= 1:
                due -= 1
                await self._send_one()
            elapsed = time.monotonic() - started
            await asyncio.sleep(max(0.0, self.TICK_SECONDS - elapsed))

    async def _send_one(self) -> None:
        order = Order(
            order_id=f"o-{self._run_id}-{next(self._seq)}",
            customer_id=random.choice(CUSTOMER_IDS),
            amount=round(random.uniform(100, 5000), 2),
        )
        try:
            # send() only queues the record in the producer's buffer; the broker
            # acknowledges it later, in a batch with other records. This is what
            # lets one producer reach hundreds of records per second.
            ack = await self.producer.send(
                self.topic, key=order.customer_id, value=order.model_dump()
            )
        except KafkaError:
            self.failed += 1
            log.warning("load generator send failed", exc_info=True)
            return
        ack.add_done_callback(self._on_ack)

    def _on_ack(self, ack: asyncio.Future) -> None:
        if ack.cancelled() or ack.exception() is not None:
            self.failed += 1
        else:
            self.acked += 1


class DemoConsumer:
    """One member of the dashboard consumer group, running as an asyncio task."""

    def __init__(self, member_no: int, group_id: str, feed: deque) -> None:
        self.member_no = member_no
        self.name = f"consumer-{member_no}"
        self.group_id = group_id
        self.feed = feed
        self.status = "starting"
        self.current: dict | None = None
        self.processed = 0
        self.rejected = 0
        self.stop = asyncio.Event()
        self._consumer: AIOKafkaConsumer | None = None
        self.task = asyncio.create_task(self._run(), name=self.name)

    def partitions(self) -> list[int]:
        if self._consumer is None or self.status != "running":
            return []
        return sorted(tp.partition for tp in self._consumer.assignment())

    # RecordTracker interface, called by app.consumer.handle()
    def started(self, record: ConsumerRecord, order_id: str) -> None:
        self.current = {
            "order_id": order_id,
            "key": record.key.decode("utf-8") if record.key is not None else None,
            "partition": record.partition,
            "offset": record.offset,
        }

    def finished(self, record: ConsumerRecord, order_id: str, committed: bool) -> None:
        self.current = None
        if committed:
            self.processed += 1
        else:
            self.rejected += 1
        self.feed.appendleft(
            {
                "time": time.strftime("%H:%M:%S"),
                "consumer": self.name,
                "member_no": self.member_no,
                "partition": record.partition,
                "offset": record.offset,
                "key": record.key.decode("utf-8") if record.key is not None else None,
                "order_id": order_id,
                "committed": committed,
            }
        )

    async def _run(self) -> None:
        consumer = create_consumer(self.group_id)
        try:
            # start() joins the group: the broker rebalances and every member,
            # including this one, gets a new set of partitions.
            await consumer.start()
            self._consumer = consumer
            self.status = "running"
            while not self.stop.is_set():
                batches = await consumer.getmany(timeout_ms=200)
                await process_batches(consumer, batches, self.stop, tracker=self)
        except Exception:
            log.warning("%s failed", self.name, exc_info=True)
            self.status = "failed"
        finally:
            if self.status != "failed":
                self.status = "stopping"
            self.current = None
            # stop() sends LeaveGroup, so the remaining members get this
            # member's partitions right away.
            await consumer.stop()

    def snapshot(self) -> dict:
        return {
            "member_no": self.member_no,
            "name": self.name,
            "status": self.status,
            "partitions": self.partitions(),
            "current": self.current,
            "processed": self.processed,
            "rejected": self.rejected,
        }


class LagMonitor:
    """Reads end offsets and the group's committed offsets once per second."""

    def __init__(self, topic: str, group_id: str, bootstrap_servers: str) -> None:
        self.topic = topic
        self.group_id = group_id
        self.admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
        # No group_id: this client only asks for end offsets and never joins a group.
        self.offsets = AIOKafkaConsumer(bootstrap_servers=bootstrap_servers)
        self.partitions: list[dict] = []
        self.history: deque = deque(maxlen=LAG_HISTORY_SECONDS)

    async def start(self) -> None:
        await self.admin.start()
        await self.offsets.start()

    async def stop(self) -> None:
        await self.offsets.stop()
        await self.admin.close()

    async def run(self) -> None:
        while True:
            try:
                await self._sample()
            except KafkaError:
                log.warning("lag sample failed", exc_info=True)
            await asyncio.sleep(1)

    async def _sample(self) -> None:
        [described] = await self.admin.describe_topics([self.topic])
        partition_ids = sorted(p["partition"] for p in described["partitions"])
        if not partition_ids:
            return
        tps = [TopicPartition(self.topic, p) for p in partition_ids]
        # End offset = offset the next produced record will get on that partition.
        ends = await self.offsets.end_offsets(tps)
        # Committed offset = next offset the group will read. -1 means the group
        # has never committed on that partition.
        committed = await self.admin.list_consumer_group_offsets(self.group_id, partitions=tps)
        rows = []
        for tp in tps:
            meta = committed.get(tp)
            done = meta.offset if meta is not None and meta.offset >= 0 else 0
            rows.append(
                {
                    "partition": tp.partition,
                    "end_offset": ends[tp],
                    "committed": done,
                    "lag": max(ends[tp] - done, 0),
                }
            )
        self.partitions = rows
        self.history.append(sum(row["lag"] for row in rows))


class Demo:
    """Owns all dashboard components for the lifetime of the dashboard server."""

    def __init__(self) -> None:
        settings = get_settings()
        self.topic = settings.kafka_topic
        self.group_id = settings.dashboard_group_id
        self.producer = create_producer()
        self.load = LoadGenerator(self.producer, self.topic)
        self.lag = LagMonitor(self.topic, self.group_id, settings.kafka_bootstrap_servers)
        self.feed: deque = deque(maxlen=FEED_SIZE)
        self.consumers: dict[int, DemoConsumer] = {}
        self._member_no = itertools.count(1)
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        await self.producer.start()
        await self.lag.start()
        self._tasks = [
            asyncio.create_task(self.load.run(), name="load-generator"),
            asyncio.create_task(self.lag.run(), name="lag-monitor"),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for consumer in list(self.consumers.values()):
            consumer.stop.set()
        await asyncio.gather(
            *self._tasks, *(c.task for c in self.consumers.values()), return_exceptions=True
        )
        await self.lag.stop()
        await self.producer.stop()

    def add_consumer(self) -> DemoConsumer | None:
        if len(self.consumers) >= MAX_CONSUMERS:
            return None
        consumer = DemoConsumer(next(self._member_no), self.group_id, self.feed)
        self.consumers[consumer.member_no] = consumer
        return consumer

    def remove_consumer(self, member_no: int) -> bool:
        consumer = self.consumers.get(member_no)
        if consumer is None:
            return False
        consumer.stop.set()
        consumer.task.add_done_callback(lambda _: self.consumers.pop(member_no, None))
        return True

    def snapshot(self) -> dict:
        return {
            "topic": self.topic,
            "group_id": self.group_id,
            "limits": {"max_rate": MAX_RATE, "max_consumers": MAX_CONSUMERS},
            "slow_work_seconds": get_settings().slow_work_seconds,
            "load": {"rate": self.load.rate, "acked": self.load.acked, "failed": self.load.failed},
            "consumers": [c.snapshot() for c in self.consumers.values()],
            "partitions": self.lag.partitions,
            "lag_history": list(self.lag.history),
            "feed": list(self.feed),
        }


@contextlib.asynccontextmanager
async def running_demo():
    demo = Demo()
    await demo.start()
    try:
        yield demo
    finally:
        await demo.stop()
