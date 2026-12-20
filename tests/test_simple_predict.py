import os
from uuid import uuid4

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

from clients.redis import get_redis_storage
from main import app
from repositories.advertisements import ItemRepository, UserRepository
from routers.tasks import get_cache, get_connection, get_pool
from settings import DEFAULT_DSN

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def connection():
    conn = await asyncpg.connect(os.getenv("DATABASE_URL", DEFAULT_DSN))
    transaction = conn.transaction()
    await transaction.start()
    try:
        yield conn
    finally:
        await transaction.rollback()
        await conn.close()


@pytest.fixture
async def cache():
    async with get_redis_storage() as storage:
        storage.prefix = f"test:moderation:{uuid4()}"
        try:
            yield storage
        finally:
            keys = [key async for key in storage.client.scan_iter(match=f"{storage.prefix}:*")]
            if keys:
                await storage.client.delete(*keys)


@pytest.fixture
async def client(connection, cache):
    app.dependency_overrides[get_connection] = lambda: connection
    app.dependency_overrides[get_pool] = lambda: connection
    app.dependency_overrides[get_cache] = lambda: cache
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as api:
            yield api
    finally:
        for dependency in (get_connection, get_pool, get_cache):
            del app.dependency_overrides[dependency]


@pytest.fixture
def create_ad(connection):
    async def create(verified, images):
        seller = await UserRepository(connection).create("Иван", "Петров", verified, 2)
        item = await ItemRepository(connection).create(seller, "Велосипед", "С пробегом", 3, images)
        return seller, item
    return create


@pytest.mark.parametrize("verified,images,expected", [
    (False, 0, True), (True, 0, False), (False, 1, False),
])
async def test_simple_predict(client, create_ad, verified, images, expected):
    _, item = await create_ad(verified, images)
    response = await client.post("/simple_predict", params={"item_id": item})
    assert response.status_code == 200
    assert response.json() is expected


async def test_create_and_read(connection, create_ad):
    seller, item = await create_ad(True, 2)
    user = await connection.fetchrow("SELECT * FROM users WHERE id = $1", seller)
    assert dict(user) == dict(id=seller, first_name="Иван", last_name="Петров",
                              is_verified=True, violations_qty=2)
    ad = await ItemRepository(connection).for_prediction(item)
    assert ad.model_dump() == dict(item_id=item, seller_id=seller, is_verified_seller=True,
                                   name="Велосипед", description="С пробегом", category=3, images_qty=2)


async def test_missing_item(client, connection, create_ad):
    _, item = await create_ad(False, 0)
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item)
    assert (await client.post("/simple_predict", params={"item_id": item})).status_code == 404


@pytest.mark.parametrize("value", [None, "", "abc", "1.5", "0", "-1", "2147483648"])
async def test_invalid_id(client, value):
    params = {} if value is None else {"item_id": value}
    assert (await client.post("/simple_predict", params=params)).status_code == 400
