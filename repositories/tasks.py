from contextlib import AsyncExitStack, asynccontextmanager
from uuid import UUID

import asyncpg

from clients.postgres import acquire
from clients.redis import RedisPredictionStorage, cache_call, cache_lock
from repositories.advertisements import ItemRepository
from repositories.outbox import OutboxRepository
from schemas.tasks import ModerationResult
from settings import MODERATION_TOPIC


class ModerationTaskRepository:
    def __init__(self, connection: asyncpg.Connection | asyncpg.Pool,
                 cache: RedisPredictionStorage):
        self.connection = connection
        self.cache = cache

    async def create(self, item_id: int) -> int | None:
        async with self.connection.transaction():
            item = await self.connection.fetchval(
                "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE", item_id,
            )
            if item is None:
                return None

            task = await self.connection.fetchrow(
                """INSERT INTO moderation_results (item_id, status)
                   VALUES ($1, 'pending') RETURNING id, created_at""",
                item_id,
            )
            await OutboxRepository(self.connection).insert(
                topic=MODERATION_TOPIC,
                key=str(item_id),
                payload={
                    "task_id": task["id"],
                    "item_id": item_id,
                    "created_at": task["created_at"].isoformat(),
                },
            )
            return task["id"]

    async def get(self, task_id: int) -> ModerationResult | None:
        result = await cache_call(self.cache.get, task_id, lookup=True)
        if result is not None:
            return result

        async with cache_lock(self.cache, task_id) as locked:
            result = await cache_call(self.cache.get, task_id) if locked else None
            if result is not None:
                return result

            async with acquire(self.connection) as connection:
                row = await connection.fetchrow(
                    """SELECT id AS task_id, status, is_violation, error_message
                       FROM moderation_results WHERE id = $1""",
                    task_id,
                )
            if row is None:
                return None
            result = ModerationResult(**dict(row))
            if locked:
                await cache_call(self.cache.set, task_id, result)
            return result

    @asynccontextmanager
    async def mutation(self, task_id: int):
        # Keep the cache lock through commit, preventing a miss from refilling stale data.
        async with AsyncExitStack() as locks:
            async with self.connection.transaction():
                yield
                await locks.enter_async_context(cache_lock(self.cache, task_id))
                await cache_call(self.cache.delete, task_id)

    async def close_item(self, item_id: int) -> bool:
        async with AsyncExitStack() as locks:
            async with self.connection.transaction():
                if not await ItemRepository(self.connection).mark_closed(item_id):
                    return False
                rows = await self.connection.fetch(
                    "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
                )
                for task_id in sorted(row["id"] for row in rows):
                    await locks.enter_async_context(cache_lock(self.cache, task_id))
                    await cache_call(self.cache.delete, task_id)
        await cache_call(self.cache.close_item, item_id)
        return True

    async def get_for_update(self, task_id: int):
        return await self.connection.fetchrow(
            "SELECT item_id, status, created_at FROM moderation_results WHERE id = $1 FOR UPDATE",
            task_id,
        )

    async def claim_event(self, event_id: UUID) -> bool:
        return await self.connection.fetchval(
            """INSERT INTO processed_events (event_id) VALUES ($1)
               ON CONFLICT DO NOTHING RETURNING event_id""",
            event_id,
        ) is not None

    async def complete(self, task_id: int, is_violation: bool) -> None:
        await self.connection.execute(
            """UPDATE moderation_results
               SET status = 'completed', is_violation = $2, processed_at = now()
               WHERE id = $1 AND status = 'pending'""",
            task_id, is_violation,
        )

    async def fail(self, task_id: int, error: str) -> None:
        await self.connection.execute(
            """UPDATE moderation_results
               SET status = 'failed', error_message = $2, processed_at = now()
               WHERE id = $1 AND status = 'pending'""",
            task_id, error,
        )
