from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.dashboard import app


class FakeDemo:
    def __init__(self, max_consumers: int = 2) -> None:
        self.load = SimpleNamespace(rate=0)
        self.consumers: dict[int, SimpleNamespace] = {}
        self.max_consumers = max_consumers

    def add_consumer(self):
        if len(self.consumers) >= self.max_consumers:
            return None
        member_no = len(self.consumers) + 1
        consumer = SimpleNamespace(member_no=member_no, name=f"consumer-{member_no}")
        self.consumers[member_no] = consumer
        return consumer

    def remove_consumer(self, member_no: int) -> bool:
        return self.consumers.pop(member_no, None) is not None

    def snapshot(self) -> dict:
        return {"load": {"rate": self.load.rate}, "consumers": list(self.consumers)}


@pytest.fixture
def demo():
    fake = FakeDemo()
    app.state.demo = fake
    yield fake
    del app.state.demo


@pytest.fixture
def client():
    # Not used as a context manager, so the lifespan (real Kafka clients) never runs.
    return TestClient(app)


def test_page_is_served(client):
    response = client.get("/")

    assert response.status_code == 200
    assert "Kafka live dashboard" in response.text


def test_set_load_rate(client, demo):
    assert client.put("/api/load", json={"rate": 25}).json() == {"rate": 25}
    assert demo.load.rate == 25


@pytest.mark.parametrize("rate", [-1, 201])
def test_load_rate_out_of_range_is_rejected(client, demo, rate):
    assert client.put("/api/load", json={"rate": rate}).status_code == 422
    assert demo.load.rate == 0


def test_add_consumer_until_limit(client, demo):
    assert client.post("/api/consumers").status_code == 201
    assert client.post("/api/consumers").status_code == 201
    assert client.post("/api/consumers").status_code == 409


def test_remove_consumer(client, demo):
    client.post("/api/consumers")

    assert client.delete("/api/consumers/1").status_code == 204
    assert client.delete("/api/consumers/1").status_code == 404
