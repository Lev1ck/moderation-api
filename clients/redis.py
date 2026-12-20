import logging
from contextlib import AsyncExitStack, asynccontextmanager

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from observability.metrics import cache_requests
from schemas.tasks import ModerationResult
from settings import get_redis_url

# Results are polled frequently just after submission; 5 minutes covers that burst
# and bounds memory use. Writes invalidate immediately instead of waiting for TTL.
PREDICTION_TTL_SECONDS = 300
logger = logging.getLogger(__name__)


class RedisPredictionStorage:
    def __init__(self, client: Redis, ttl: int = PREDICTION_TTL_SECONDS,
                 prefix: str = "moderation:result"):
        self.client = client
        self.ttl = ttl
        self.prefix = prefix

    def item_key(self, item_id: int) -> str:
        return f"{self.prefix}:item:{item_id}"

    async def get_item(self, item_id: int) -> bytes | None:
        return await cache_call(self.client.get, self.item_key(item_id), lookup=True)

    async def set_item(self, item_id: int, result: bool) -> None:
        # Never overwrite a concurrent close marker with a late prediction.
        await cache_call(self.client.set, self.item_key(item_id), int(result), ex=self.ttl, nx=True)

    async def close_item(self, item_id: int) -> None:
        await self.client.set(self.item_key(item_id), "closed", ex=self.ttl)

    def key(self, task_id: int) -> str:
        return f"{self.prefix}:{task_id}"

    def lock(self, task_id: int):
        return self.client.lock(f"{self.key(task_id)}:lock", timeout=60, blocking_timeout=0.5, sleep=0.01)

    async def get(self, task_id: int) -> ModerationResult | None:
        value = await self.client.get(self.key(task_id))
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set(self, task_id: int, result: ModerationResult) -> None:
        await self.client.set(self.key(task_id), result.model_dump_json(), ex=self.ttl)

    async def delete(self, task_id: int) -> None:
        await self.client.delete(self.key(task_id))


@asynccontextmanager
async def get_redis_storage():
    async with Redis.from_url(get_redis_url(), socket_connect_timeout=0.15, socket_timeout=0.15,
                              retry=Retry(NoBackoff(), 0)) as client:
        yield RedisPredictionStorage(client)


def record_error(error):
    cache_requests.labels("error").inc()
    logger.warning("Redis unavailable: %s", error)


async def cache_call(operation, *args, lookup=False, **kwargs):
    try:
        value = await operation(*args, **kwargs)
    except (RedisError, OSError, TimeoutError, ValueError) as error:
        record_error(error)
        return None
    if lookup:
        cache_requests.labels("miss" if value is None else "hit").inc()
    return value


@asynccontextmanager
async def cache_lock(cache, task_id):
    stack = AsyncExitStack()
    try:
        try:
            await stack.enter_async_context(cache.lock(task_id))
        except (RedisError, OSError, TimeoutError) as error:
            record_error(error)
            yield False
        else:
            yield True
    finally:
        await cache_call(stack.aclose)
