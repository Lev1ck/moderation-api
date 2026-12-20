import asyncio

import settings
from observability.metrics import model_in_flight, model_rejected


class ModelBusy(Exception):
    pass


async def predict_sync(slots, service, ad) -> bool:
    if slots is not None:
        try:
            async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
                await slots.acquire()
        except TimeoutError as error:
            model_rejected.inc()
            raise ModelBusy from error

    try:
        with model_in_flight.track_inprogress():
            return await service.predict_async(ad)
    finally:
        if slots is not None:
            slots.release()
