import asyncio
import logging

import asyncpg
from aiokafka.errors import KafkaError
from prometheus_client import Gauge, start_http_server

from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
from observability.tracing import configure_logging, trace
from repositories.outbox import OutboxRepository

BATCH_SIZE = 100
POLL_INTERVAL_S = 1
RECONNECT_INTERVAL_S = 5
SEND_TIMEOUT_S = 10

logger = logging.getLogger(__name__)


async def publish_batch(producer, limit: int = BATCH_SIZE) -> int:
    async with get_pg_connection() as connection:
        async with connection.transaction():
            outbox = OutboxRepository(connection)
            rows = await outbox.select_unpublished_for_update(limit)
            for row in rows:
                with trace(row["trace_id"]) as current:
                    await asyncio.wait_for(
                        producer.send_and_wait(
                            row["topic"], key=row["key"].encode(), value=row["payload"],
                            headers=[("trace_id", current.encode())],
                        ),
                        timeout=SEND_TIMEOUT_S,
                    )
                    logger.info("Published task_id=%s", row["payload"].get("task_id"))
            if rows:
                await outbox.mark_published([row["id"] for row in rows])
            return len(rows)


unpublished = Gauge("outbox_unpublished", "Unpublished outbox rows")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")


async def monitor_outbox():
    while True:
        try:
            async with get_pg_connection() as connection:
                count, age = await connection.fetchrow("""
                    SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
                    FROM outbox WHERE published_at IS NULL
                """)
                unpublished.set(count)
                oldest.set(float(age))
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Cannot measure outbox: %s", error)
            unpublished.set(float("nan"))
            oldest.set(float("nan"))
        await asyncio.sleep(5)


async def main() -> None:
    await asyncio.gather(monitor_outbox(), publish())


async def publish() -> None:
    while True:
        try:
            async with get_kafka_producer() as producer:
                while True:
                    count = await publish_batch(producer)
                    if count:
                        logger.info("Published %s events", count)
                    else:
                        await asyncio.sleep(POLL_INTERVAL_S)
        except (KafkaError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Relay unavailable: %s; retrying", error)
            await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    start_http_server(8002)
    configure_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
