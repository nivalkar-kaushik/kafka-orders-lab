from pydantic import BaseModel, Field


class Order(BaseModel):
    """Order event. Used as the HTTP request body and as the Kafka message value."""

    order_id: str = Field(min_length=1, max_length=64, examples=["o-1001"])
    customer_id: str = Field(min_length=1, max_length=64, examples=["c-42"])
    amount: float = Field(gt=0, examples=[499.0])


class PublishResult(BaseModel):
    """Where the broker stored the event: partition plus offset identify it uniquely."""

    topic: str
    partition: int
    offset: int


class ProcessResult(BaseModel):
    order_id: str
    status: str
