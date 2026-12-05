from typing import NamedTuple

import pytest
from aiokafka.errors import KafkaConnectionError
from fastapi.testclient import TestClient

from app import producer_api
from app.producer_api import app, get_producer

ORDER = {"order_id": "o-1001", "customer_id": "c-42", "amount": 499.0}


class FakeMetadata(NamedTuple):
    topic: str
    partition: int
    offset: int


class FakeProducer:
    """Stands in for AIOKafkaProducer so tests need no running broker."""

    def __init__(self, fail: bool = False) -> None:
        self.sent: list[dict] = []
        self.fail = fail

    async def send_and_wait(self, topic, value=None, key=None):
        if self.fail:
            raise KafkaConnectionError("broker down")
        self.sent.append({"topic": topic, "key": key, "value": value})
        return FakeMetadata(topic=topic, partition=1, offset=len(self.sent) - 1)


@pytest.fixture
def producer():
    fake = FakeProducer()
    app.dependency_overrides[get_producer] = lambda: fake
    yield fake
    app.dependency_overrides.clear()


@pytest.fixture
def client():
    # Not used as a context manager, so the lifespan (real producer) never runs.
    return TestClient(app)


def test_publish_returns_202_with_partition_and_offset(client, producer):
    response = client.post("/orders", json=ORDER)

    assert response.status_code == 202
    assert response.json() == {"topic": "orders", "partition": 1, "offset": 0}


def test_publish_uses_customer_id_as_key(client, producer):
    client.post("/orders", json=ORDER)

    [sent] = producer.sent
    assert sent["key"] == "c-42"
    assert sent["value"] == ORDER


def test_publish_does_not_run_slow_work(client, producer, monkeypatch):
    async def must_not_run(order):
        raise AssertionError("process_order must not run on the Kafka path")

    monkeypatch.setattr(producer_api, "process_order", must_not_run)

    assert client.post("/orders", json=ORDER).status_code == 202


def test_publish_returns_503_when_broker_fails(client):
    app.dependency_overrides[get_producer] = lambda: FakeProducer(fail=True)
    try:
        response = client.post("/orders", json=ORDER)
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 503


def test_sync_runs_slow_work_and_returns_200(client, monkeypatch):
    processed = []

    async def record(order):
        processed.append(order.order_id)

    monkeypatch.setattr(producer_api, "process_order", record)

    response = client.post("/orders/sync", json=ORDER)

    assert response.status_code == 200
    assert response.json() == {"order_id": "o-1001", "status": "processed"}
    assert processed == ["o-1001"]


@pytest.mark.parametrize(
    "body",
    [
        {"order_id": "o-1", "customer_id": "c-1"},
        {"order_id": "o-1", "customer_id": "c-1", "amount": -5},
        {"order_id": "", "customer_id": "c-1", "amount": 10},
    ],
)
def test_invalid_body_is_rejected(client, producer, body):
    assert client.post("/orders", json=body).status_code == 422
    assert producer.sent == []
