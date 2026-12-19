import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import ConnectionError

from clients.redis import RedisPredictionStorage
from repositories.tasks import ModerationTaskRepository
from schemas.tasks import ModerationResult
from tests.test_async_moderation import consumer, job_db, message, producer, task
from tests.test_simple_predict import (
    anyio_backend,
    cache,
    client,
    connection,
    create_ad,
)
from workers import moderation_worker as worker

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.mark.parametrize("status,violation,error", [
    ("pending", None, None), ("completed", False, None),
    ("completed", True, None), ("failed", None, "bad"),
])
async def test_storage_roundtrip(cache, status, violation, error):
    result = ModerationResult(task_id=42, status=status, is_violation=violation, error_message=error)
    assert await cache.get(42) is None
    await cache.set(42, result)
    assert await cache.get(42) == result
    assert 0 < await cache.client.ttl(cache.key(42)) <= cache.ttl
    await cache.delete(42)
    await cache.delete(42)
    assert await cache.get(42) is None


async def test_storage_expiration(cache):
    storage = RedisPredictionStorage(cache.client, ttl=1, prefix=cache.prefix)
    result = ModerationResult(task_id=42, status="completed", is_violation=False, error_message=None)
    await storage.set(42, result)
    assert await storage.client.pttl(storage.key(42)) > 0
    for _ in range(40):
        if await storage.get(42) is None:
            break
        await asyncio.sleep(0.05)
    assert await storage.get(42) is None


async def test_concurrent_misses_use_single_db_query(cache):
    result = ModerationResult(task_id=42, status="completed", is_violation=False, error_message=None)
    async def read(*args):
        await asyncio.sleep(0.05)
        return result.model_dump()
    db = MagicMock(fetchrow=AsyncMock(side_effect=read))
    repository = ModerationTaskRepository(db, cache)
    assert await asyncio.gather(*(repository.get(42) for _ in range(5))) == [result] * 5
    db.fetchrow.assert_awaited_once()


@pytest.mark.parametrize("failed", [False, True])
async def test_worker_invalidates_cached_pending(
    client, cache, task, message, job_db, producer, consumer, monkeypatch, failed,
):
    task_id = task[1]
    url = f"/moderation_result/{task_id}"
    assert (await client.get(url)).json()["status"] == "pending"
    assert (await cache.get(task_id)).status == "pending"
    if failed:
        monkeypatch.setattr(worker, "predict_item", AsyncMock(side_effect=worker.PermanentModerationError("bad")))
    await worker.consume_message(consumer, producer, message)
    assert await cache.get(task_id) is None
    result = (await client.get(url)).json()
    assert result["status"] == ("failed" if failed else "completed")
    assert (await cache.get(task_id)).model_dump() == result


async def test_close_deletes_all_results_and_skips_queued_event(
    client, connection, cache, task, message, job_db, producer, consumer, create_ad,
):
    item_id, task_id = task
    other_id = (await client.post("/async_predict", json={"item_id": item_id})).json()["task_id"]
    _, unrelated_item = await create_ad(True, 1)
    unrelated = (await client.post("/async_predict", json={"item_id": unrelated_item})).json()["task_id"]
    repository = ModerationTaskRepository(connection, cache)
    async with repository.mutation(other_id):
        await repository.complete(other_id, False)
    for result_id in (task_id, other_id, unrelated):
        assert (await client.get(f"/moderation_result/{result_id}")).status_code == 200
        assert await cache.get(result_id) is not None

    assert (await client.post("/close", params={"item_id": item_id})).json() is True
    assert await connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert await connection.fetchval("SELECT count(*) FROM moderation_results WHERE item_id = $1", item_id) == 0
    for result_id in (task_id, other_id):
        assert await cache.get(result_id) is None
        assert (await client.get(f"/moderation_result/{result_id}")).status_code == 404

    assert (await client.get(f"/moderation_result/{unrelated}")).status_code == 200
    assert await cache.get(unrelated) is not None
    assert (await client.post("/close", params={"item_id": item_id})).status_code == 200
    assert (await client.post("/simple_predict", params={"item_id": item_id})).status_code == 404
    assert (await client.post("/async_predict", json={"item_id": item_id})).status_code == 404

    await worker.consume_message(consumer, producer, message)
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    assert (await client.get(f"/moderation_result/{task_id}")).status_code == 404


async def test_close_redis_error_commits(client, connection, cache, task, monkeypatch):
    item_id, task_id = task
    assert (await client.get(f"/moderation_result/{task_id}")).status_code == 200
    monkeypatch.setattr(cache, "delete", AsyncMock(side_effect=ConnectionError("offline")))
    response = await client.post("/close", params={"item_id": item_id})
    assert response.status_code == 200
    assert await connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert await connection.fetchval("SELECT count(*) FROM moderation_results WHERE id = $1", task_id) == 0


async def test_worker_redis_error_completes_task(
    client, connection, cache, task, message, job_db, producer, consumer, monkeypatch,
):
    task_id = task[1]
    await client.get(f"/moderation_result/{task_id}")
    with monkeypatch.context() as patch:
        patch.setattr(cache, "delete", AsyncMock(side_effect=ConnectionError("offline")))
        await worker.consume_message(consumer, producer, message)
    consumer.commit.assert_awaited_once()
    producer.send_and_wait.assert_not_awaited()
    assert await connection.fetchval("SELECT status FROM moderation_results WHERE id = $1", task_id) == "completed"


@pytest.mark.parametrize("value", [None, "0", "-1", "abc", "1.5", "2147483648"])
async def test_invalid_close_id(client, value):
    params = {} if value is None else {"item_id": value}
    assert (await client.post("/close", params=params)).status_code == 400


async def test_close_unknown_item(client, connection, create_ad):
    _, item_id = await create_ad(False, 0)
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    assert (await client.post("/close", params={"item_id": item_id})).status_code == 404


async def test_close_during_prediction(client, create_ad, cache, monkeypatch):
    _, item_id = await create_ad(False, 0)
    started, finish = asyncio.Event(), asyncio.Event()

    async def predict(self, ad):
        started.set()
        await finish.wait()
        return True

    monkeypatch.setattr("services.moderation.ModerationService.predict_async", predict)
    url = f"/simple_predict?item_id={item_id}"
    pending = asyncio.create_task(client.post(url))
    try:
        await asyncio.wait_for(started.wait(), 1)
        assert (await client.post(f"/close?item_id={item_id}")).status_code == 200
    finally:
        finish.set()
        await pending
    assert (await client.post(url)).status_code == 404
    assert await cache.client.get(cache.item_key(item_id)) == b"closed"


async def test_item_cache_hit_and_close(client, create_ad, cache, monkeypatch):
    _, item_id = await create_ad(True, 1)
    url = f"/simple_predict?item_id={item_id}"
    assert (await client.post(url)).json() is False
    assert 0 < await cache.client.ttl(cache.item_key(item_id)) <= cache.ttl
    read = AsyncMock(side_effect=AssertionError("cache hit queried PostgreSQL"))
    monkeypatch.setattr("repositories.advertisements.ItemRepository.for_prediction", read)
    assert (await client.post(url)).json() is False
    assert (await client.post(f"/close?item_id={item_id}")).status_code == 200
    assert (await client.post(url)).status_code == 404
    read.assert_not_awaited()
