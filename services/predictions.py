from clients.postgres import acquire
from clients.redis import RedisPredictionStorage
from repositories.advertisements import ItemRepository
from services.bulkhead import predict_sync


async def predict_item(pool, cache: RedisPredictionStorage, service, slots, item_id: int) -> bool | None:
    value = await cache.get_item(item_id)
    if value == b"closed":
        return None
    if value in (b"0", b"1"):
        return value == b"1"

    async with acquire(pool) as connection:
        ad = await ItemRepository(connection).for_prediction(item_id)
    if ad is None:
        return None

    result = await predict_sync(slots, service, ad)
    await cache.set_item(item_id, result)
    return result
