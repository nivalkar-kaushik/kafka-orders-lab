import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from fastapi import Depends, FastAPI, HTTPException, Request

from app.config import get_settings
from app.schemas import Order, ProcessResult, PublishResult
from app.slow_work import process_order

log = logging.getLogger(__name__)


def create_producer() -> AIOKafkaProducer:
    settings = get_settings()
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        # acks="all": the broker confirms only after every in-sync replica has the
        # record. With one broker that is the leader alone, but the setting matches
        # what a durable multi-broker setup needs.
        acks="all",
        request_timeout_ms=10_000,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # One producer per process. It keeps TCP connections to the broker open and
    # batches records internally, so creating one per request would be wasteful.
    producer = create_producer()
    await producer.start()
    app.state.producer = producer
    try:
        yield
    finally:
        # stop() flushes any records still buffered in the producer.
        await producer.stop()


app = FastAPI(title="Kafka orders lab", lifespan=lifespan)


def get_producer(request: Request) -> AIOKafkaProducer:
    return request.app.state.producer


@app.post("/orders", status_code=202, response_model=PublishResult)
async def publish_order(
    order: Order, producer: Annotated[AIOKafkaProducer, Depends(get_producer)]
) -> PublishResult:
    """Publish the order to Kafka and return without doing the slow work.

    202 Accepted means the event is stored in the topic; a consumer processes it later.
    """
    topic = get_settings().kafka_topic
    try:
        # The key decides the partition (hash of key modulo partition count), so
        # every order of one customer lands on the same partition and keeps its order.
        metadata = await producer.send_and_wait(
            topic, key=order.customer_id, value=order.model_dump()
        )
    except KafkaError:
        log.warning("publish failed order_id=%s", order.order_id, exc_info=True)
        raise HTTPException(status_code=503, detail="event broker unavailable") from None
    return PublishResult(topic=metadata.topic, partition=metadata.partition, offset=metadata.offset)


@app.post("/orders/sync", response_model=ProcessResult)
async def process_order_inline(order: Order) -> ProcessResult:
    """Do the slow work inside the request. The client waits for all of it."""
    await process_order(order)
    return ProcessResult(order_id=order.order_id, status="processed")
