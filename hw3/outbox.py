import json
from uuid import uuid4

import asyncpg


class OutboxRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def insert(self, topic: str, key: str, payload: dict):
        event_id = uuid4()
        await self.connection.execute(
            """INSERT INTO outbox (event_id, topic, key, payload)
               VALUES ($1, $2, $3, $4::jsonb)""",
            event_id, topic, key, json.dumps({**payload, "event_id": str(event_id)}),
        )
        return event_id

    async def select_unpublished_for_update(self, limit: int):
        rows = await self.connection.fetch(
            """SELECT id, topic, key, payload FROM outbox
               WHERE published_at IS NULL
               ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED""",
            limit,
        )
        return [{**dict(row), "payload": json.loads(row["payload"])} for row in rows]

    async def mark_published(self, ids: list[int]) -> None:
        await self.connection.execute(
            "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
            ids,
        )
