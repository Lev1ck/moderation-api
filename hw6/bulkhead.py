import asyncio

from fastapi import HTTPException, Request

from hw3 import settings
from hw6.metrics import model_in_flight, model_rejected


async def predict_sync(request: Request, service, ad) -> bool:
    slots = request.app.state.model_slots
    if slots is not None:
        try:
            async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
                await slots.acquire()
        except TimeoutError as error:
            model_rejected.inc()
            raise HTTPException(503, "Model busy. Retry later.", headers={"Retry-After": "1"}) from error

    try:
        with model_in_flight.track_inprogress():
            return await service.predict_async(ad)
    finally:
        if slots is not None:
            slots.release()
