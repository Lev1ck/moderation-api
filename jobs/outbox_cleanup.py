import asyncio
import logging

from hw3.database import get_pg_connection

LOCK_ID = 5_000_001
logger = logging.getLogger(__name__)


async def cleanup() -> tuple[int, int] | None:
    async with get_pg_connection() as connection:
        if not await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", LOCK_ID):
            logger.info("Outbox cleanup is already running")
            return None
        try:
            async with connection.transaction():
                outbox = await connection.execute(
                    "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
                )
                events = await connection.execute(
                    "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
                )
            return int(outbox.split()[-1]), int(events.split()[-1])
        finally:
            await connection.execute("SELECT pg_advisory_unlock($1::bigint)", LOCK_ID)


async def main() -> int:
    result = await cleanup()
    if result is not None:
        logger.info("Deleted %s outbox rows and %s processed events", *result)
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    raise SystemExit(asyncio.run(main()))
