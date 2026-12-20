import asyncio
import logging
from typing import Annotated

import asyncpg
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Path,
    Query,
    Request,
)
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from clients.postgres import acquire
from clients.redis import RedisPredictionStorage
from repositories.tasks import ModerationTaskRepository
from schemas.tasks import MAX_ID, AsyncPredictionRequest, ModerationResult, TaskCreated
from services.audit import audit_prediction
from services.moderation import ModerationService, get_service
from services.predictions import predict_item


async def get_connection(request: Request):
    async with acquire(request.app.state.pool) as connection:
        yield connection


def get_pool(request: Request):
    return request.app.state.pool


def get_cache(request: Request) -> RedisPredictionStorage:
    return request.app.state.cache


logger = logging.getLogger(__name__)
router = APIRouter()


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready")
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


@router.post("/simple_predict", response_model=bool, responses={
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
    result = await predict_item(pool, cache, service, request.app.state.model_slots, item_id)
    if result is None:
        raise HTTPException(404, "Item not found")
    background_tasks.add_task(audit_prediction, item_id, result, "/simple_predict")
    return result


@router.post("/async_predict", response_model=TaskCreated, status_code=202, responses={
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


@router.get("/moderation_result/{task_id}", response_model=ModerationResult, responses={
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


@router.post("/close", response_model=bool, responses={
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
