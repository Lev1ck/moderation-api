from contextlib import asynccontextmanager
from uuid import uuid4

import pytest

from hw3.database import get_pg_connection
from jobs import outbox_cleanup as cleanup
from hw3.tests.test_simple_predict import anyio_backend, connection

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.fixture
def cleanup_db(connection, monkeypatch):
    @asynccontextmanager
    async def connect():
        yield connection

    monkeypatch.setattr(cleanup, "get_pg_connection", connect)


@pytest.fixture
async def old_and_new_rows(connection):
    outbox_ids = [uuid4() for _ in range(4)]
    for event_id, age in zip(outbox_ids, ["25 hours", "1 day", "1 hour", None]):
        await connection.execute(
            """INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
               VALUES ($1, 'moderation.requests', '1', '{}', now() - interval '30 days',
                       now() - $2::text::interval)""",
            event_id, age,
        )
    processed_ids = [uuid4() for _ in range(3)]
    for event_id, age in zip(processed_ids, ["8 days", "7 days", "1 day"]):
        await connection.execute(
            "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, now() - $2::text::interval)",
            event_id, age,
        )
    return outbox_ids, processed_ids


async def remaining(connection, table, ids):
    rows = await connection.fetch(
        f"SELECT event_id FROM {table} WHERE event_id = ANY($1::uuid[])", ids,
    )
    return {row["event_id"] for row in rows}


async def test_cleanup_retention(connection, cleanup_db, old_and_new_rows):
    outbox_ids, processed_ids = old_and_new_rows
    await cleanup.cleanup()
    assert await remaining(connection, "outbox", outbox_ids) == set(outbox_ids[1:])
    assert await remaining(connection, "processed_events", processed_ids) == set(processed_ids[1:])
    assert await cleanup.cleanup() == (0, 0)
    async with get_pg_connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1::bigint)", cleanup.LOCK_ID)
        await other.execute("SELECT pg_advisory_unlock($1::bigint)", cleanup.LOCK_ID)


async def test_cleanup_skips_held_lock(connection, cleanup_db, old_and_new_rows):
    outbox_ids, processed_ids = old_and_new_rows
    async with get_pg_connection() as other:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1::bigint)", cleanup.LOCK_ID)
        try:
            assert await cleanup.cleanup() is None
            assert await remaining(connection, "outbox", outbox_ids) == set(outbox_ids)
            assert await remaining(connection, "processed_events", processed_ids) == set(processed_ids)
        finally:
            await other.execute("SELECT pg_advisory_unlock($1::bigint)", cleanup.LOCK_ID)
    await cleanup.cleanup()
    assert await remaining(connection, "outbox", outbox_ids) == set(outbox_ids[1:])
