import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from jobs import moderation_monitor as monitor
from repositories.outbox import OutboxRepository
from repositories.tasks import ModerationTaskRepository
from services import audit
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC
from tests.test_simple_predict import (
    anyio_backend,
    cache,
    client,
    connection,
    create_ad,
)
from workers import moderation_worker as worker
from workers import outbox_relay as relay

pytestmark = pytest.mark.anyio


@pytest.fixture
def job_db(connection, cache, monkeypatch):
    @asynccontextmanager
    async def connect():
        yield connection

    for module in (worker, relay, monitor):
        monkeypatch.setattr(module, "get_pg_connection", connect)
    @asynccontextmanager
    async def redis_storage():
        yield cache

    monkeypatch.setattr(worker, "get_redis_storage", redis_storage)
    monkeypatch.setattr(worker.asyncio, "sleep", AsyncMock())


@pytest.fixture
async def task(client, create_ad):
    _, item = await create_ad(False, 0)
    response = await client.post("/async_predict", json={"item_id": item})
    assert response.status_code == 202
    return item, response.json()["task_id"]


@pytest.fixture
async def message(connection, task):
    item, task_id = task
    raw = await connection.fetchval(
        "SELECT payload FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    )
    return SimpleNamespace(
        value=raw.encode(), key=str(item).encode(), topic=MODERATION_TOPIC, partition=1, offset=7,
    )


@pytest.fixture
def producer():
    return SimpleNamespace(send_and_wait=AsyncMock())


@pytest.fixture
def consumer():
    return SimpleNamespace(commit=AsyncMock())


@pytest.mark.integration
async def test_create_task(client, connection, task):
    item, task_id = task
    row = await connection.fetchrow(
        "SELECT * FROM moderation_results WHERE id = $1", task_id,
    )
    assert row["item_id"] == item
    assert row["status"] == "pending"
    assert row["is_violation"] is None and row["processed_at"] is None
    event = await connection.fetchrow(
        "SELECT * FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    )
    body = json.loads(event["payload"])
    assert event["topic"] == MODERATION_TOPIC and event["key"] == str(item)
    assert event["published_at"] is None
    assert body == dict(event_id=str(event["event_id"]), task_id=task_id,
                        item_id=item, created_at=row["created_at"].isoformat())
    assert (await client.get(f"/moderation_result/{task_id}")).json() == {
        "task_id": task_id, "status": "pending", "is_violation": None, "error_message": None,
    }


@pytest.mark.parametrize("body", [
    {}, {"item_id": None}, {"item_id": True}, {"item_id": "1"}, {"item_id": 1.5},
    {"item_id": 0}, {"item_id": -1}, {"item_id": 2147483648}, {"item_id": 1, "extra": 1},
])
@pytest.mark.integration
async def test_invalid_body(client, body):
    assert (await client.post("/async_predict", json=body)).status_code == 400


@pytest.mark.parametrize("value", ["abc", "1.5", "0", "-1", "2147483648"])
@pytest.mark.integration
async def test_invalid_task_id(client, value):
    assert (await client.get(f"/moderation_result/{value}")).status_code == 400


@pytest.mark.integration
async def test_missing_item(client, connection, create_ad):
    _, item = await create_ad(False, 0)
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item)
    assert (await client.post("/async_predict", json={"item_id": item})).status_code == 404


@pytest.mark.integration
async def test_missing_task(client, connection, task):
    _, task_id = task
    await connection.execute("DELETE FROM moderation_results WHERE id = $1", task_id)
    assert (await client.get(f"/moderation_result/{task_id}")).status_code == 404


@pytest.mark.integration
async def test_atomic_create(connection, create_ad, monkeypatch, cache):
    _, item = await create_ad(False, 0)
    before = await connection.fetchval("SELECT count(*) FROM outbox")
    async def fail(self, *args, **kwargs):
        await self.connection.execute("SELECT 1 / 0")
    monkeypatch.setattr(OutboxRepository, "insert", fail)
    with pytest.raises(Exception, match="division by zero"):
        await ModerationTaskRepository(connection, cache).create(item)
    assert await connection.fetchval(
        "SELECT count(*) FROM moderation_results WHERE item_id = $1", item,
    ) == 0
    assert await connection.fetchval("SELECT count(*) FROM outbox") == before


@pytest.mark.integration
async def test_relay(connection, task, job_db, producer):
    item, task_id = task
    await connection.execute("UPDATE outbox SET published_at = now()")
    await connection.execute(
        "UPDATE outbox SET published_at = NULL WHERE (payload->>'task_id')::int = $1", task_id,
    )
    await OutboxRepository(connection).insert(MODERATION_TOPIC, "old", {"task_id": -1})
    await connection.execute("UPDATE outbox SET published_at = now() WHERE key = 'old'")
    assert await relay.publish_batch(producer) == 1
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    assert args == (MODERATION_TOPIC,)
    assert kwargs["key"] == str(item).encode()
    assert kwargs["value"]["task_id"] == task_id
    assert await connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
    assert await relay.publish_batch(producer) == 0
    producer.send_and_wait.assert_awaited_once()


@pytest.mark.integration
async def test_relay_failure(connection, task, job_db, producer):
    _, task_id = task
    await connection.execute("UPDATE outbox SET published_at = now() WHERE (payload->>'task_id')::int <> $1", task_id)
    producer.send_and_wait.side_effect = TimeoutError("Kafka offline")
    with pytest.raises(TimeoutError):
        await relay.publish_batch(producer)
    assert await connection.fetchval(
        "SELECT published_at FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    ) is None


@pytest.mark.integration
async def test_duplicate(client, connection, task, message, job_db, producer, consumer, monkeypatch):
    spy = AsyncMock(wraps=worker.predict_item)
    monkeypatch.setattr(worker, "predict_item", spy)
    await worker.consume_message(consumer, producer, message)
    await worker.consume_message(consumer, producer, message)
    spy.assert_awaited_once()
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(MODERATION_TOPIC, 1): 8})
    producer.send_and_wait.assert_not_awaited()
    assert await connection.fetchval("SELECT count(*) FROM processed_events WHERE event_id = $1",
                                     worker.parse_event(message.value).event_id) == 1
    assert (await client.get(f"/moderation_result/{task[1]}")).json() == {
        "task_id": task[1], "status": "completed", "is_violation": True, "error_message": None,
    }


@pytest.mark.parametrize("failures,expected_status,attempts", [
    ([worker.TemporaryModerationError("timeout")] * 2 + [True], "completed", 3),
    ([worker.PermanentModerationError("deleted")], "failed", 1),
    ([worker.TemporaryModerationError("timeout")] * 3, "failed", 3),
])
@pytest.mark.integration
async def test_retry(client, task, message, job_db, producer, consumer, monkeypatch,
                     failures, expected_status, attempts):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    predict = AsyncMock(side_effect=failures)
    monkeypatch.setattr(worker, "predict_item", predict)
    await worker.consume_message(consumer, producer, message)
    result = (await client.get(f"/moderation_result/{task[1]}")).json()
    assert result["status"] == expected_status
    assert predict.await_count == attempts
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == int(expected_status == "failed")
    assert worker.asyncio.sleep.await_count == attempts - 1
    consumer.commit.assert_awaited_once_with({TopicPartition(MODERATION_TOPIC, 1): 8})
    if expected_status == "completed":
        assert result["is_violation"] is True and result["error_message"] is None
        producer.send_and_wait.assert_not_awaited()
    else:
        assert result["is_violation"] is None and result["error_message"]
        producer.send_and_wait.assert_awaited_once()
        args, kwargs = producer.send_and_wait.await_args
        assert args == (MODERATION_DLQ_TOPIC,)
        assert kwargs["key"] == message.key
        assert kwargs["value"]["attempts"] == attempts
        assert kwargs["value"]["original"] == json.loads(message.value)
        assert kwargs["value"]["source"] == dict(topic=MODERATION_TOPIC, partition=1, offset=7)
        assert kwargs["value"]["error_type"] == type(failures[0]).__name__
        assert kwargs["value"]["error"] == str(failures[0])
        assert datetime.fromisoformat(kwargs["value"]["failed_at"]).tzinfo is not None


@pytest.mark.integration
async def test_deleted_item(client, connection, task, message, job_db, producer, consumer):
    await connection.execute("DELETE FROM advertisements WHERE id = $1", task[0])
    await worker.consume_message(consumer, producer, message)
    result = (await client.get(f"/moderation_result/{task[1]}")).json()
    assert result["status"] == "failed"
    assert "not found" in result["error_message"]
    worker.asyncio.sleep.assert_not_awaited()


@pytest.mark.integration
async def test_dlq_failure_no_commit(client, task, message, job_db, producer, consumer, monkeypatch):
    monkeypatch.setattr(worker, "predict_item", AsyncMock(side_effect=worker.PermanentModerationError("bad")))
    producer.send_and_wait.side_effect = TimeoutError("DLQ offline")
    with pytest.raises(TimeoutError):
        await worker.consume_message(consumer, producer, message)
    consumer.commit.assert_not_awaited()
    assert (await client.get(f"/moderation_result/{task[1]}")).json()["status"] == "pending"


@pytest.mark.integration
async def test_invalid_event(job_db, producer, consumer):
    msg = SimpleNamespace(value=b"invalid json", key=b"1", topic=MODERATION_TOPIC, partition=0, offset=0)
    await worker.consume_message(consumer, producer, msg)
    assert producer.send_and_wait.await_args.kwargs["value"]["attempts"] == 1
    assert producer.send_and_wait.await_args.kwargs["value"]["error_type"] == "PermanentModerationError"
    consumer.commit.assert_awaited_once()
    worker.asyncio.sleep.assert_not_awaited()


@pytest.mark.parametrize("attempt", [0, 1, 2, 3, 5, 10])
@pytest.mark.parametrize("jitter", [0, worker.BACKOFF_JITTER_S])
def test_backoff(attempt, jitter, monkeypatch):
    monkeypatch.setattr(worker.random, "uniform", lambda low, high: jitter)
    delay = worker.backoff_delay(attempt)
    assert delay == min(worker.BACKOFF_BASE_S * 2 ** attempt, worker.BACKOFF_CAP_S) + jitter
    assert delay <= worker.BACKOFF_CAP_S + worker.BACKOFF_JITTER_S
    if attempt:
        assert delay >= worker.backoff_delay(attempt - 1)


@pytest.mark.integration
async def test_audit(client, task, tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_LOG", path)
    item, _ = task
    assert (await client.post("/simple_predict", params={"item_id": item})).json() is True
    payload = dict(item_id=item, seller_id=1, is_verified_seller=False, name="ad",
                   description="ad", category=1, images_qty=0)
    assert (await client.post("/predict", json=payload)).json() is True
    records = [json.loads(line) for line in path.read_text().splitlines()]
    assert [row["endpoint"] for row in records] == ["/simple_predict", "/predict"]
    for row in records:
        assert row["item_id"] == item and row["is_violation"] is True
        assert datetime.fromisoformat(row["timestamp"]).tzinfo is not None


@pytest.mark.integration
async def test_audit_failure(client, task, monkeypatch):
    def fail(*args):
        raise OSError("disk full")
    monkeypatch.setattr(audit, "append_json_line", fail)
    response = await client.post("/simple_predict", params={"item_id": task[0]})
    assert response.status_code == 200 and response.json() is True


@pytest.mark.integration
async def test_monitor(connection, task, job_db, cache):
    await connection.execute("UPDATE moderation_results SET created_at = now() - interval '11 minutes' WHERE id = $1", task[1])
    await connection.execute("UPDATE outbox SET created_at = now() - interval '12 minutes' WHERE (payload->>'task_id')::int = $1", task[1])
    metrics = await monitor.collect_metrics()
    assert metrics["ok"] and metrics["alert"]
    assert metrics["pending_count"] >= 1 and metrics["oldest_pending_age_s"] >= 660
    assert metrics["unpublished_count"] >= 1 and metrics["oldest_unpublished_age_s"] >= 720
    tasks = ModerationTaskRepository(connection, cache)
    async with tasks.mutation(task[1]):
        await tasks.fail(task[1], "test")
    assert (await monitor.collect_metrics())["failed_last_hour"] >= 1


async def test_monitor_db_error(monkeypatch):
    @asynccontextmanager
    async def unavailable():
        raise OSError("DB offline")
        yield
    monkeypatch.setattr(monitor, "get_pg_connection", unavailable)
    result = await monitor.collect_metrics()
    assert result["ok"] is False and result["error"] == "DB offline"


def test_monitor_lock(tmp_path, monkeypatch):
    import fcntl
    lock_path = tmp_path / "monitor.lock"
    monkeypatch.setattr(monitor, "LOCK_FILE", lock_path)
    collect = AsyncMock()
    monkeypatch.setattr(monitor, "collect_metrics", collect)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert monitor.main() == 0
    collect.assert_not_awaited()


@pytest.mark.integration
async def test_trace_chain(client, connection, create_ad, job_db, producer, consumer):
    from observability.tracing import trace_id

    _, item = await create_ad(False, 1)
    response = await client.post("/async_predict", json={"item_id": item},
                                 headers={"X-Request-ID": "trace-test"})
    assert response.headers["X-Request-ID"] == "trace-test"
    task_id = response.json()["task_id"]
    await connection.execute(
        "UPDATE outbox SET published_at = now() WHERE (payload->>'task_id')::int <> $1", task_id,
    )
    assert await connection.fetchval(
        "SELECT trace_id FROM outbox WHERE (payload->>'task_id')::int = $1", task_id,
    ) == "trace-test"
    await relay.publish_batch(producer)
    message = producer.send_and_wait.await_args.kwargs
    assert message["headers"] == [("trace_id", b"trace-test")]
    msg = SimpleNamespace(topic=MODERATION_TOPIC, partition=0, offset=0,
                          value=json.dumps(message["value"]).encode(), headers=message["headers"])

    async def commit(offsets):
        assert trace_id.get() == "trace-test"

    consumer.commit.side_effect = commit
    await worker.consume_message(consumer, producer, msg)
    consumer.commit.assert_awaited_once()
    assert trace_id.get() is None


async def test_worker_retries_without_database(monkeypatch):
    process = AsyncMock(side_effect=[worker.TemporaryModerationError("slow"), True])
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", process)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    event = object()
    assert await worker.handle_with_retry(event)
    assert process.await_count == 2
    sleep.assert_awaited_once()
    assert worker.BACKOFF_BASE_S <= sleep.await_args.args[0] <= worker.BACKOFF_BASE_S + worker.BACKOFF_JITTER_S


@pytest.mark.parametrize("offline", [False, True])
async def test_unparseable_message_dlq_before_commit(producer, consumer, offline):
    msg = SimpleNamespace(value=b"{bad", key=b"1", topic=MODERATION_TOPIC, partition=1, offset=8)
    if offline:
        producer.send_and_wait.side_effect = TimeoutError()
        with pytest.raises(TimeoutError):
            await worker.consume_message(consumer, producer, msg)
        consumer.commit.assert_not_awaited()
    else:
        await worker.consume_message(consumer, producer, msg)
        consumer.commit.assert_awaited_once_with({TopicPartition(MODERATION_TOPIC, 1): 9})
    producer.send_and_wait.assert_awaited_once()
    assert producer.send_and_wait.await_args.args[0] == MODERATION_DLQ_TOPIC


async def test_monitor_healthy_without_database(monkeypatch):
    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(fetchrow=AsyncMock(return_value={
            "pending_count": 1, "oldest_pending_age_s": 7, "unpublished_count": 0,
            "oldest_unpublished_age_s": 0, "failed_last_hour": 0,
        }))

    monkeypatch.setattr(monitor, "get_pg_connection", connect)
    result = await monitor.collect_metrics()
    assert result["ok"] and not result["alert"]
