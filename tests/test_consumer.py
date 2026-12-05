import asyncio
import json
from typing import NamedTuple

from aiokafka import TopicPartition
from aiokafka.errors import CommitFailedError, IllegalStateError

from app.consumer import process_batches

P0 = TopicPartition("orders", 0)
P1 = TopicPartition("orders", 1)


class FakeRecord(NamedTuple):
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes


def record(tp: TopicPartition, offset: int) -> FakeRecord:
    value = {"order_id": f"o-{offset}", "customer_id": "c-42", "amount": 10.0}
    return FakeRecord(tp.topic, tp.partition, offset, b"c-42", json.dumps(value).encode())


class FakeConsumer:
    """Mimics the parts of AIOKafkaConsumer used by process_batches.

    revoke_after_commits takes a partition away after N successful commits,
    the way a rebalance does while a batch is still being processed.
    """

    def __init__(self, assigned, revoke=None, revoke_after_commits=None, commit_error=None):
        self.assigned = set(assigned)
        self.revoke = revoke
        self.revoke_after_commits = revoke_after_commits
        self.commit_error = commit_error
        self.committed: list[tuple[TopicPartition, int]] = []

    def assignment(self):
        return frozenset(self.assigned)

    async def commit(self, offsets):
        if self.commit_error is not None:
            raise self.commit_error
        [(tp, offset)] = offsets.items()
        if tp not in self.assigned:
            raise IllegalStateError(f"Partition {tp} is not assigned")
        self.committed.append((tp, offset))
        if len(self.committed) == self.revoke_after_commits:
            self.assigned.discard(self.revoke)


def run(consumer, batches):
    asyncio.run(process_batches(consumer, batches, asyncio.Event()))


def test_commits_next_offset_after_each_record():
    consumer = FakeConsumer({P0})

    run(consumer, {P0: [record(P0, 5), record(P0, 6)]})

    assert consumer.committed == [(P0, 6), (P0, 7)]


def test_skips_rest_of_batch_for_partition_revoked_by_rebalance():
    # P1 is revoked after the first commit; its remaining records belong to the new owner.
    consumer = FakeConsumer({P0, P1}, revoke=P1, revoke_after_commits=1)

    run(consumer, {P1: [record(P1, 8), record(P1, 9)], P0: [record(P0, 3)]})

    assert consumer.committed == [(P1, 9), (P0, 4)]


class RecordingTracker:
    def __init__(self) -> None:
        self.events: list[tuple] = []

    def started(self, record, order_id):
        self.events.append(("started", record.offset, order_id))

    def finished(self, record, order_id, committed):
        self.events.append(("finished", record.offset, order_id, committed))


def test_tracker_sees_start_and_finish_of_each_record():
    consumer = FakeConsumer({P0})
    tracker = RecordingTracker()

    asyncio.run(process_batches(consumer, {P0: [record(P0, 5)]}, asyncio.Event(), tracker))

    assert tracker.events == [("started", 5, "o-5"), ("finished", 5, "o-5", True)]


def test_tracker_reports_rejected_commit():
    consumer = FakeConsumer({P0}, commit_error=CommitFailedError("group rebalanced"))
    tracker = RecordingTracker()

    asyncio.run(process_batches(consumer, {P0: [record(P0, 5)]}, asyncio.Event(), tracker))

    assert tracker.events[-1] == ("finished", 5, "o-5", False)


def test_failed_commit_after_rebalance_does_not_crash():
    consumer = FakeConsumer({P0}, commit_error=CommitFailedError("group rebalanced"))

    run(consumer, {P0: [record(P0, 1), record(P0, 2)]})

    assert consumer.committed == []
