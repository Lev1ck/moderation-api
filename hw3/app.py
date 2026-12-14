from contextlib import asynccontextmanager
from typing import Annotated

import asyncpg
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from hw3.moderation_tasks import ModerationTaskRepository
from hw3.prediction_storage import RedisPredictionStorage, get_redis_storage
from hw3.repositories import ItemRepository
from hw3.schemas import MAX_ID, AsyncPredictionRequest, ModerationResult, TaskCreated
from hw3.settings import DEFAULT_DSN, get_dsn
from main import create_app
from routers.predict import get_service
from services.audit import audit_prediction
from services.moderation import ModerationService


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with asyncpg.create_pool(get_dsn(), min_size=0) as pool, get_redis_storage() as cache:
        app.state.pool = pool
        app.state.cache = cache
        yield


async def get_connection(request: Request):
    async with request.app.state.pool.acquire() as connection:
        yield connection


def get_pool(request: Request):
    return request.app.state.pool


def get_cache(request: Request) -> RedisPredictionStorage:
    return request.app.state.cache


app = create_app(lifespan=lifespan)


@app.exception_handler(RedisError)
async def redis_error_handler(_: Request, exc: RedisError):
    return JSONResponse(status_code=503, content={"detail": "Cache unavailable"})


@app.post("/simple_predict", response_model=bool, responses={
    400: {"description": "Invalid item ID"}, 404: {"description": "Item not found"},
})
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=MAX_ID)],
    background_tasks: BackgroundTasks,
    connection: asyncpg.Connection = Depends(get_connection),
    service: ModerationService = Depends(get_service),
) -> bool:
    ad = await ItemRepository(connection).for_prediction(item_id)
    if ad is None:
        raise HTTPException(404, "Item not found")
    result = await service.predict_async(ad)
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
    return TaskCreated(task_id=task_id)


@app.get("/moderation_result/{task_id}", response_model=ModerationResult, responses={
    400: {"description": "Invalid task ID"}, 404: {"description": "Task not found"},
})
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, le=MAX_ID)],
    pool: asyncpg.Pool = Depends(get_pool),
    cache: RedisPredictionStorage = Depends(get_cache),
) -> ModerationResult:
    result = await ModerationTaskRepository(pool, cache).get(task_id)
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
