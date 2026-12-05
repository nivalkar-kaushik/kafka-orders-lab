"""Order consumer. Run with: uv run python -m app.consumer"""

import asyncio
import json
import logging
import signal
from typing import Protocol

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, IllegalStateError
from pydantic import ValidationError

from app.config import get_settings
from app.schemas import Order
from app.slow_work import process_order

log = logging.getLogger("app.consumer")


class RecordTracker(Protocol):
    """Receives progress events, for example to show them on the dashboard."""

    def started(self, record: ConsumerRecord, order_id: str) -> None: ...

    def finished(self, record: ConsumerRecord, order_id: str, committed: bool) -> None: ...


async def handle(
    consumer: AIOKafkaConsumer, record: ConsumerRecord, tracker: RecordTracker | None = None
) -> None:
    key = record.key.decode("utf-8") if record.key is not None else None
    try:
        order = Order.model_validate(json.loads(record.value))
    except (ValueError, ValidationError):
        # A record that can never be parsed would block its partition forever if
        # left uncommitted (a "poison pill"). Kafka has no built-in dead-letter
        # queue, so this consumer logs it and commits past it.
        log.error(
            "skipping malformed record partition=%d offset=%d key=%s",
            record.partition,
            record.offset,
            key,
        )
        order = None
    else:
        if tracker is not None:
            tracker.started(record, order.order_id)
        await process_order(order)
        log.info(
            "processed partition=%d offset=%d key=%s order_id=%s",
            record.partition,
            record.offset,
            key,
            order.order_id,
        )
    # The committed offset is the position of the NEXT record to read, hence +1.
    # Committing only after process_order finishes gives at-least-once delivery:
    # a crash between processing and commit means the record is read again.
    committed = True
    try:
        await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})
    except (CommitFailedError, IllegalStateError):
        committed = False
        # A rebalance moved the partition to another member while process_order
        # ran. The commit is rejected, so the new owner starts from the last
        # committed offset and processes this record again (a duplicate, not a loss).
        log.warning(
            "commit rejected, partition reassigned during processing partition=%d offset=%d",
            record.partition,
            record.offset,
        )
    if tracker is not None and order is not None:
        tracker.finished(record, order.order_id, committed)


async def process_batches(
    consumer: AIOKafkaConsumer,
    batches: dict[TopicPartition, list[ConsumerRecord]],
    stop: asyncio.Event,
    tracker: RecordTracker | None = None,
) -> None:
    for tp, records in batches.items():
        # One record at a time: per-partition order is kept, and one
        # consumer's throughput is capped at 1 / SLOW_WORK_SECONDS.
        for record in records:
            if stop.is_set():
                # Unprocessed records stay uncommitted and are read again
                # by whichever member owns the partition next.
                return
            if tp not in consumer.assignment():
                # A rebalance can revoke a partition while records fetched for it
                # are still in this batch. The new owner reads them from the last
                # committed offset, so this consumer drops the rest of them.
                log.info(
                    "partition revoked, skipping rest of batch partition=%d from offset=%d",
                    tp.partition,
                    record.offset,
                )
                break
            await handle(consumer, record, tracker)


def create_consumer(group_id: str) -> AIOKafkaConsumer:
    settings = get_settings()
    return AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        # Members of one group share the partitions; each partition is read by
        # exactly one member. Starting or stopping a member triggers a rebalance.
        group_id=group_id,
        # Used only when the group has no committed offset for a partition:
        # a brand-new group starts from the oldest retained record.
        auto_offset_reset="earliest",
        # Offsets are committed by hand after the work is done (see handle()).
        enable_auto_commit=False,
    )


async def consume(stop: asyncio.Event) -> None:
    settings = get_settings()
    consumer = create_consumer(settings.kafka_group_id)
    await consumer.start()
    log.info("consumer started group=%s topic=%s", settings.kafka_group_id, settings.kafka_topic)
    try:
        while not stop.is_set():
            # A short poll timeout lets the loop notice the stop signal.
            batches = await consumer.getmany(timeout_ms=500)
            await process_batches(consumer, batches, stop)
    finally:
        # stop() leaves the group, so the broker rebalances the partitions to the
        # remaining members right away instead of waiting for a session timeout.
        await consumer.stop()
        log.info("consumer stopped")


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await consume(stop)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
