import asyncio

from app.config import get_settings
from app.schemas import Order


async def process_order(order: Order) -> None:
    """Simulated slow step (database write, payment call, email).

    Both the inline endpoint and the Kafka consumer call this function, so the
    two paths do exactly the same work.
    """
    await asyncio.sleep(get_settings().slow_work_seconds)
