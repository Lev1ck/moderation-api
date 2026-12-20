from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from repositories.tasks import ModerationTaskRepository
from schemas.tasks import ModerationResult
from services.moderation import ModerationService

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@asynccontextmanager
async def guard(*args):
    yield


@pytest.fixture
def repository():
    connection = SimpleNamespace(
        fetchrow=AsyncMock(), fetchval=AsyncMock(), fetch=AsyncMock(),
        execute=AsyncMock(), transaction=MagicMock(side_effect=guard),
    )
    cache = SimpleNamespace(
        get=AsyncMock(return_value=None), set=AsyncMock(), delete=AsyncMock(), close_item=AsyncMock(),
        lock=MagicMock(side_effect=guard),
    )
    return ModerationTaskRepository(connection, cache)


@pytest.fixture
def result():
    return ModerationResult(task_id=42, status="completed", is_violation=False, error_message=None)


async def test_cache_hit_skips_postgres(repository, result):
    repository.cache.get.return_value = result
    assert await repository.get(42) == result
    repository.cache.get.assert_awaited_once_with(42)
    repository.connection.fetchrow.assert_not_awaited()
    repository.cache.set.assert_not_awaited()
    repository.cache.lock.assert_not_called()


async def test_cache_miss_populates_redis(repository, result):
    repository.connection.fetchrow.return_value = result.model_dump()
    assert await repository.get(42) == result
    assert repository.cache.get.await_count == 2
    repository.cache.lock.assert_called_once_with(42)
    repository.connection.fetchrow.assert_awaited_once()
    assert repository.connection.fetchrow.await_args.args[-1] == 42
    repository.cache.set.assert_awaited_once_with(42, result)


async def test_double_check_prevents_duplicate_query(repository, result):
    repository.cache.get.side_effect = [None, result]
    assert await repository.get(42) == result
    repository.connection.fetchrow.assert_not_awaited()
    repository.cache.set.assert_not_awaited()


async def test_missing_result_is_not_cached(repository):
    repository.connection.fetchrow.return_value = None
    assert await repository.get(42) is None
    repository.cache.set.assert_not_awaited()


@pytest.mark.parametrize("operation,value", [("complete", False), ("fail", "bad")])
async def test_mutation_invalidates_before_commit(repository, operation, value):
    events = []

    @asynccontextmanager
    async def transaction():
        events.append("begin")
        yield
        events.append("commit")

    @asynccontextmanager
    async def lock(task_id):
        assert task_id == 42
        events.append("lock")
        yield
        events.append("unlock")

    async def delete(task_id):
        assert task_id == 42
        events.append("delete")

    repository.connection.transaction.side_effect = transaction
    repository.cache.lock.side_effect = lock
    repository.cache.delete.side_effect = delete
    async with repository.mutation(42):
        await getattr(repository, operation)(42, value)
    repository.connection.execute.assert_awaited_once()
    assert repository.connection.execute.await_args.args[1:] == (42, value)
    repository.cache.delete.assert_awaited_once_with(42)
    assert events == ["begin", "lock", "delete", "commit", "unlock"]


async def test_failed_mutation_does_not_invalidate(repository):
    with pytest.raises(RuntimeError):
        async with repository.mutation(42):
            raise RuntimeError("DB error")
    repository.cache.delete.assert_not_awaited()


async def test_close_invalidates_every_result(repository):
    repository.connection.fetchval.return_value = 10
    repository.connection.fetch.return_value = [{"id": 43}, {"id": 42}]
    assert await repository.close_item(10)
    repository.connection.fetchval.assert_awaited_once()
    assert repository.connection.fetchval.await_args.args[-1] == 10
    repository.connection.fetch.assert_awaited_once()
    assert repository.connection.fetch.await_args.args[-1] == 10
    assert [call.args for call in repository.cache.delete.await_args_list] == [(42,), (43,)]


async def test_close_missing_item(repository):
    repository.connection.fetchval.return_value = None
    assert not await repository.close_item(10)
    repository.connection.fetch.assert_not_awaited()
    repository.cache.delete.assert_not_awaited()


async def test_prediction_delay(monkeypatch, no_model_delay):
    uniform = MagicMock(return_value=2.5)
    monkeypatch.setattr("services.moderation.uniform", uniform)
    service = ModerationService(MagicMock())
    service.predict = MagicMock(return_value=False)
    ad = MagicMock()
    assert await service.predict_async(ad) is False
    uniform.assert_called_once_with(0.1, 6.0)
    no_model_delay.assert_awaited_once_with(2.5)
    service.predict.assert_called_once_with(ad)
