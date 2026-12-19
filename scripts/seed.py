import asyncio
import json
from pathlib import Path

from clients.postgres import get_pg_connection
from repositories.advertisements import UserRepository


async def seed():
    async with get_pg_connection() as db, db.transaction():
        seller = await UserRepository(db).create("Load", "Test", False)
        rows = await db.fetch("""
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            SELECT $1, 'Load ' || n, 'Test', 1, n % 3 FROM generate_series(1, 1000) n
            RETURNING id
        """, seller)
    Path("load/items.json").write_text(json.dumps([row["id"] for row in rows]))


if __name__ == "__main__":
    asyncio.run(seed())
