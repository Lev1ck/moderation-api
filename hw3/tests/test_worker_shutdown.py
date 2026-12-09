import asyncio
import signal
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiokafka import TopicPartition

from hw3.settings import MODERATION_TOPIC
from jobs import moderation_worker as worker
from hw3.tests.test_simple_predict import anyio_backend

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
async def test_graceful_shutdown(monkeypatch, sig):
    events = []
    handlers = {}
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", lambda signum, callback: handlers.update({signum: callback}))
    monkeypatch.setattr(loop, "remove_signal_handler", lambda signum: handlers.pop(signum))

    partition = TopicPartition(MODERATION_TOPIC, 0)
    message = SimpleNamespace(topic=MODERATION_TOPIC, partition=0, offset=3)
    consumer = SimpleNamespace(getmany=AsyncMock(return_value={partition: [message]}))

    async def commit(offsets):
        assert offsets == {partition: 4}
        events.append("commit")

    async def process(producer, msg):
        events.append("started")
        handlers[sig]()
        await asyncio.sleep(0)
        events.append("completed")

    consumer.commit = AsyncMock(side_effect=commit)
    monkeypatch.setattr(worker, "process_message", process)

    @asynccontextmanager
    async def get_consumer():
        try:
            yield consumer
        finally:
            events.append("consumer closed")

    @asynccontextmanager
    async def get_producer():
        try:
            yield object()
        finally:
            events.append("producer closed")

    monkeypatch.setattr(worker, "get_kafka_consumer", get_consumer)
    monkeypatch.setattr(worker, "get_kafka_producer", get_producer)
    await worker.main()
    assert events == ["started", "completed", "commit", "consumer closed", "producer closed"]
    assert not handlers
    consumer.getmany.assert_awaited_once()


async def test_stop_while_polling(monkeypatch):
    stop = asyncio.Event()

    async def poll(**kwargs):
        stop.set()
        return {TopicPartition(MODERATION_TOPIC, 0): [object()]}

    consumer = SimpleNamespace(getmany=AsyncMock(side_effect=poll), commit=AsyncMock())
    process = AsyncMock()
    monkeypatch.setattr(worker, "process_message", process)
    await worker.consume_until_stopped(consumer, object(), stop)
    process.assert_not_awaited()
    consumer.commit.assert_not_awaited()


async def test_stop_before_poll():
    stop = asyncio.Event()
    stop.set()
    consumer = SimpleNamespace(getmany=AsyncMock(), commit=AsyncMock())
    await worker.consume_until_stopped(consumer, object(), stop)
    consumer.getmany.assert_not_awaited()
