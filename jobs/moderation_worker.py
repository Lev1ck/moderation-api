import asyncio
import base64
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import ValidationError
from redis.exceptions import RedisError

from hw3.database import get_pg_connection
from hw3.moderation_tasks import ModerationTaskRepository
from hw3.prediction_storage import RedisPredictionStorage, get_redis_storage
from hw3.repositories import ItemRepository
from hw3.schemas import MAX_ID, ModerationEvent
from hw3.settings import MODERATION_DLQ_TOPIC
from hw6.tracing import configure_logging, trace, trace_id
from jobs.kafka import get_kafka_consumer, get_kafka_producer
from routers.predict import get_service
from services.moderation import ModelError

MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_CAP_S = 10.0
BACKOFF_JITTER_S = 0.5
RECONNECT_INTERVAL_S = 5
DLQ_TIMEOUT_S = 10

logger = logging.getLogger(__name__)
messages_total = Counter("moderation_messages_total", "Message outcomes", ["status"])
retries = Counter("moderation_retries_total", "Additional attempts")
dlq = Counter("moderation_dlq_total", "Acknowledged DLQ writes")
e2e = Histogram("moderation_task_e2e_seconds", "Task creation to persisted result",
                buckets=(.1, .5, 1, 2, 3, 5, 10, 15, 30, 60, 120, 300, 600))


class TemporaryModerationError(Exception):
    attempts = 1


class PermanentModerationError(Exception):
    attempts = 1


RETRYABLE_ERRORS = (
    TemporaryModerationError, TimeoutError, OSError,
    asyncpg.PostgresConnectionError, asyncpg.InterfaceError,
    asyncpg.CannotConnectNowError, asyncpg.TooManyConnectionsError,
    asyncpg.SerializationError, asyncpg.DeadlockDetectedError,
)


def parse_event(raw: bytes) -> ModerationEvent:
    try:
        return ModerationEvent.model_validate_json(raw)
    except (ValidationError, TypeError, ValueError) as error:
        raise PermanentModerationError(f"Invalid event: {error}") from error


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE_S * 2 ** attempt, BACKOFF_CAP_S) + random.uniform(0, BACKOFF_JITTER_S)


async def predict_item(ad) -> bool:
    try:
        return await get_service().predict_async(ad)
    except (TimeoutError, ModelError) as error:
        raise TemporaryModerationError(str(error) or "Model timeout") from error


async def handle_event(event: ModerationEvent) -> bool:
    async with get_pg_connection() as connection:
        status = await connection.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2",
            event.task_id, event.item_id,
        )
        items = ItemRepository(connection)
        if status is None:
            if await items.is_closed(event.item_id):
                return False
            raise PermanentModerationError(f"Invalid task {event.task_id} for item {event.item_id}")
        if status != "pending":
            return False
        ad = await items.for_prediction(event.item_id)
        if ad is None:
            raise PermanentModerationError(f"Item {event.item_id} not found")

    result = await predict_item(ad)
    async with get_pg_connection() as connection, get_redis_storage() as cache:
        return await save_result(connection, cache, event, result)


async def save_result(connection, cache: RedisPredictionStorage, event: ModerationEvent, result: bool):
    tasks = ModerationTaskRepository(connection, cache)
    async with tasks.mutation(event.task_id):
        if not await tasks.claim_event(event.event_id):
            logger.info("Duplicate event_id=%s skipped", event.event_id)
            return False

        task = await tasks.get_for_update(event.task_id)
        if task is None and await ItemRepository(connection).is_closed(event.item_id):
            logger.info("Closed item %s: task %s skipped", event.item_id, event.task_id)
            return False
        if task is None or task["item_id"] != event.item_id:
            raise PermanentModerationError(f"Invalid task {event.task_id} for item {event.item_id}")
        if task["status"] != "pending":
            logger.info("Task %s is already finalized", event.task_id)
            return False

        await tasks.complete(event.task_id, result)
    e2e.observe(max(0, (datetime.now(timezone.utc) - task["created_at"]).total_seconds()))
    return True


async def handle_with_retry(event: ModerationEvent) -> bool:
    for attempt in range(MAX_ATTEMPTS):
        try:
            return await handle_event(event)
        except RETRYABLE_ERRORS as error:
            logger.warning("Temporary error, attempt %s/%s: %s", attempt + 1, MAX_ATTEMPTS, error)
            if attempt + 1 == MAX_ATTEMPTS:
                failure = TemporaryModerationError(str(error) or type(error).__name__)
                failure.attempts = attempt + 1
                raise failure from error
            retries.inc()
            await asyncio.sleep(backoff_delay(attempt))
        except RedisError:
            raise
        except PermanentModerationError as error:
            error.attempts = attempt + 1
            raise
        except Exception as error:
            failure = PermanentModerationError(str(error) or type(error).__name__)
            failure.attempts = attempt + 1
            raise failure from error


def original_message(raw: bytes):
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError, TypeError):
        return {"encoding": "base64", "data": base64.b64encode(raw).decode("ascii")} if raw is not None else None


async def send_to_dlq(producer, msg, error: Exception, attempts: int) -> None:
    await asyncio.wait_for(
        producer.send_and_wait(
            MODERATION_DLQ_TOPIC,
            key=msg.key,
            headers=[("trace_id", trace_id.get().encode())] if trace_id.get() else [],
            value={
                "original": original_message(msg.value),
                "error_type": type(error).__name__,
                "error": str(error),
                "attempts": attempts,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
            },
        ),
        timeout=DLQ_TIMEOUT_S,
    )
    dlq.inc()


async def finalize_failure(producer, msg, error: Exception) -> None:
    original = original_message(msg.value)
    data = original if isinstance(original, dict) else {}
    task_id = data.get("task_id")
    if type(task_id) is not int or not 1 <= task_id <= MAX_ID:
        task_id = None
    try:
        event_id = UUID(data["event_id"])
    except (KeyError, ValueError, TypeError, AttributeError):
        event_id = None

    if event_id is None and task_id is None:
        await send_to_dlq(producer, msg, error, error.attempts)
        return

    async with get_pg_connection() as connection, get_redis_storage() as cache:
        tasks = ModerationTaskRepository(connection, cache)
        transaction = tasks.mutation(task_id) if task_id is not None else connection.transaction()
        async with transaction:
            if event_id is not None and not await tasks.claim_event(event_id):
                logger.info("Duplicate failed event_id=%s skipped", event_id)
                return
            await send_to_dlq(producer, msg, error, error.attempts)
            if task_id is not None:
                await tasks.fail(task_id, str(error))


async def process_message(producer, msg) -> None:
    try:
        event = parse_event(msg.value)
        completed = await handle_with_retry(event)
        status = "completed" if completed else "duplicate"
        messages_total.labels(status).inc()
        logger.info("Moderation %s task_id=%s", status, event.task_id)
    except (TemporaryModerationError, PermanentModerationError) as error:
        logger.warning("Moderation failed: %s", error)
        await finalize_failure(producer, msg, error)
        messages_total.labels("failed").inc()


async def consume_message(consumer, producer, msg) -> None:
    headers = dict(getattr(msg, "headers", None) or [])
    value = (headers.get("trace_id") or b"").decode("ascii", errors="replace")
    with trace(value):
        await process_message(producer, msg)
        await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})


async def consume_until_stopped(consumer, producer, stop: asyncio.Event) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        for messages in batches.values():
            for msg in messages:
                if stop.is_set():
                    return
                await consume_message(consumer, producer, msg)


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for sig in signals:
        loop.add_signal_handler(sig, stop.set)
    try:
        await run_worker(stop)
    finally:
        for sig in signals:
            loop.remove_signal_handler(sig)


async def run_worker(stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            async with get_kafka_producer() as producer, get_kafka_consumer() as consumer:
                await consume_until_stopped(consumer, producer, stop)
        except (KafkaError, RedisError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Worker unavailable: %s; retrying", error)
            try:
                await asyncio.wait_for(stop.wait(), timeout=RECONNECT_INTERVAL_S)
            except TimeoutError:
                pass


if __name__ == "__main__":
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    configure_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
