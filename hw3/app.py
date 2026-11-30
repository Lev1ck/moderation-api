import os
from contextlib import asynccontextmanager
from typing import Annotated

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query, Request

from hw3.repositories import ItemRepository
from main import create_app
from routers.predict import get_service
from services.moderation import ModerationService

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5435/hw"


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with asyncpg.create_pool(os.getenv("DATABASE_URL", DEFAULT_DSN), min_size=0) as pool:
        app.state.pool = pool
        yield


async def get_connection(request: Request):
    async with request.app.state.pool.acquire() as connection:
        yield connection


app = create_app(lifespan=lifespan)


@app.post("/simple_predict", response_model=bool, responses={
    400: {"description": "Invalid item ID"}, 404: {"description": "Item not found"},
})
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2147483647)],
    connection: asyncpg.Connection = Depends(get_connection),
    service: ModerationService = Depends(get_service),
) -> bool:
    ad = await ItemRepository(connection).for_prediction(item_id)
    if ad is None:
        raise HTTPException(404, "Item not found")
    return service.predict(ad)
