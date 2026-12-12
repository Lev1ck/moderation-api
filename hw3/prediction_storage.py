from contextlib import asynccontextmanager

from redis.asyncio import Redis

from hw3.schemas import ModerationResult
from hw3.settings import get_redis_url

# Results are polled frequently just after submission; 5 minutes covers that burst
# and bounds memory use. Writes invalidate immediately instead of waiting for TTL.
PREDICTION_TTL_SECONDS = 300


class RedisPredictionStorage:
    def __init__(self, client: Redis, ttl: int = PREDICTION_TTL_SECONDS,
                 prefix: str = "moderation:result"):
        self.client = client
        self.ttl = ttl
        self.prefix = prefix

    def key(self, task_id: int) -> str:
        return f"{self.prefix}:{task_id}"

    def lock(self, task_id: int):
        return self.client.lock(f"{self.key(task_id)}:lock", timeout=60, blocking_timeout=10)

    async def get(self, task_id: int) -> ModerationResult | None:
        value = await self.client.get(self.key(task_id))
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set(self, task_id: int, result: ModerationResult) -> None:
        await self.client.set(self.key(task_id), result.model_dump_json(), ex=self.ttl)

    async def delete(self, task_id: int) -> None:
        await self.client.delete(self.key(task_id))


@asynccontextmanager
async def get_redis_storage():
    async with Redis.from_url(get_redis_url(), socket_connect_timeout=2, socket_timeout=2) as client:
        yield RedisPredictionStorage(client)
