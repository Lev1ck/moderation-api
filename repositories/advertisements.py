import asyncpg

from schemas.moderation import PredictionRequest


class UserRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(self, first_name: str, last_name: str, is_verified: bool,
                     violations_qty: int = 0) -> int:
        return await self.connection.fetchval(
            """INSERT INTO users (first_name, last_name, is_verified, violations_qty)
               VALUES ($1, $2, $3, $4) RETURNING id""",
            first_name, last_name, is_verified, violations_qty,
        )


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(self, seller_id: int, name: str, description: str,
                     category: int, images_qty: int) -> int:
        return await self.connection.fetchval(
            """INSERT INTO advertisements (seller_id, name, description, category, images_qty)
               VALUES ($1, $2, $3, $4, $5) RETURNING id""",
            seller_id, name, description, category, images_qty,
        )

    async def for_prediction(self, item_id: int) -> PredictionRequest | None:
        row = await self.connection.fetchrow(
            """SELECT i.id AS item_id, i.seller_id, u.is_verified AS is_verified_seller,
                      i.name, i.description, i.category, i.images_qty
               FROM advertisements i JOIN users u ON u.id = i.seller_id
               WHERE i.id = $1 AND NOT i.is_closed""",
            item_id,
        )
        return PredictionRequest(**row) if row else None

    async def task_status(self, task_id: int, item_id: int) -> str | None:
        return await self.connection.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2",
            task_id, item_id,
        )

    async def is_closed(self, item_id: int) -> bool:
        return bool(await self.connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1", item_id,
        ))

    async def mark_closed(self, item_id: int) -> bool:
        return await self.connection.fetchval(
            "UPDATE advertisements SET is_closed = true WHERE id = $1 RETURNING id", item_id,
        ) is not None
