import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Annotated

import asyncpg
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from hw3.database import DatabaseUnavailable, acquire
from hw3.moderation_tasks import ModerationTaskRepository
from hw3.prediction_storage import RedisPredictionStorage, cache_call, get_redis_storage
from hw3.repositories import ItemRepository
from hw3.schemas import MAX_ID, AsyncPredictionRequest, ModerationResult, TaskCreated
from hw3.settings import DEFAULT_DSN, get_dsn
from hw6.bulkhead import predict_sync
from hw6.tracing import configure_logging
from hw6.metrics import pool_limit, pool_used
from main import create_app
from routers.predict import get_service
from services.audit import audit_prediction
from services.moderation import ModelError, ModerationService


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with asyncpg.create_pool(get_dsn(), min_size=0) as pool, get_redis_storage() as cache:
        app.state.pool = pool
        pool_used.set_function(lambda: pool.get_size() - pool.get_idle_size())
        pool_limit.set(pool.get_max_size())
        app.state.cache = cache
        yield


async def get_connection(request: Request):
    async with acquire(request.app.state.pool) as connection:
        yield connection


def get_pool(request: Request):
    return request.app.state.pool


def get_cache(request: Request) -> RedisPredictionStorage:
    return request.app.state.cache


logger = logging.getLogger(__name__)
if logging.getLogger("uvicorn").handlers:
    configure_logging()

app = create_app(lifespan=lifespan)


@app.exception_handler(DatabaseUnavailable)
async def database_error(_: Request, exc: DatabaseUnavailable):
    return JSONResponse({"detail": "Database unavailable"}, status_code=503)


@app.exception_handler(ModelError)
async def model_error(_: Request, exc: ModelError):
    return JSONResponse({"detail": "Prediction failed"}, status_code=500)


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(pool=Depends(get_pool), cache=Depends(get_cache)):
    try:
        async with asyncio.timeout(0.5):
            await pool.fetchval("SELECT 1")
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    try:
        async with asyncio.timeout(0.3):
            await cache.client.ping()
    except (RedisError, OSError, TimeoutError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.post("/simple_predict", response_model=bool, responses={
    400: {"description": "Invalid item ID"}, 404: {"description": "Item not found"},
})
async def simple_predict(
    request: Request,
    item_id: Annotated[int, Query(gt=0, le=MAX_ID)],
    background_tasks: BackgroundTasks,
    pool: asyncpg.Pool = Depends(get_pool),
    cache: RedisPredictionStorage = Depends(get_cache),
    service: ModerationService = Depends(get_service),
) -> bool:
    async with acquire(pool) as connection:
        ad = await ItemRepository(connection).for_prediction(item_id)
    if ad is None:
        raise HTTPException(404, "Item not found")
    key = f"{cache.prefix}:item:{item_id}:{int(ad.is_verified_seller)}:{ad.images_qty}"
    value = await cache_call(cache.client.get, key, lookup=True)
    if value is None:
        result = await predict_sync(request, service, ad)
        await cache_call(cache.client.set, key, int(result), ex=cache.ttl)
    else:
        result = value == b"1"
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result


@app.post("/async_predict", response_model=TaskCreated, status_code=202, responses={
    400: {"description": "Invalid item ID"}, 404: {"description": "Item not found"},
})
async def async_predict(
    data: AsyncPredictionRequest,
    connection: asyncpg.Connection = Depends(get_connection),
    cache: RedisPredictionStorage = Depends(get_cache),
) -> TaskCreated:
    task_id = await ModerationTaskRepository(connection, cache).create(data.item_id)
    if task_id is None:
        raise HTTPException(404, "Item not found")
    logger.info("Queued task_id=%s", task_id)
    return TaskCreated(task_id=task_id)


@app.get("/moderation_result/{task_id}", response_model=ModerationResult, responses={
    400: {"description": "Invalid task ID"}, 404: {"description": "Task not found"},
})
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=MAX_ID)],
    pool: asyncpg.Pool = Depends(get_pool),
    cache: RedisPredictionStorage = Depends(get_cache),
) -> ModerationResult:
    try:
        result = await ModerationTaskRepository(pool, cache).get(task_id)
    except (TimeoutError, OSError, asyncpg.PostgresError) as error:
        raise HTTPException(503, "Database unavailable") from error
    if result is None:
        raise HTTPException(404, "Task not found")
    return result


@app.post("/close", response_model=bool, responses={
    400: {"description": "Invalid item ID"}, 404: {"description": "Item not found"},
})
async def close(
    item_id: Annotated[int, Query(gt=0, le=MAX_ID)],
    connection: asyncpg.Connection = Depends(get_connection),
    cache: RedisPredictionStorage = Depends(get_cache),
) -> bool:
    if not await ModerationTaskRepository(connection, cache).close_item(item_id):
        raise HTTPException(404, "Item not found")
    return True
