import asyncio
import logging

import asyncpg
from aiokafka.errors import KafkaError

from hw3.database import get_pg_connection
from hw3.outbox import OutboxRepository
from jobs.kafka import get_kafka_producer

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
                await asyncio.wait_for(
                    producer.send_and_wait(
                        row["topic"], key=row["key"].encode("utf-8"), value=row["payload"],
                    ),
                    timeout=SEND_TIMEOUT_S,
                )
            if rows:
                await outbox.mark_published([row["id"] for row in rows])
            return len(rows)


async def main() -> None:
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
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
