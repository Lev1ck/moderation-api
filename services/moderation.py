import asyncio
from asyncio import sleep, to_thread
from random import random, uniform

import settings
from observability.metrics import model_time, predictions
from repositories.moderation import ModerationRepository
from schemas.moderation import PredictionRequest


class ModelError(Exception):
    pass


class ModerationService:
    def __init__(self, repository: ModerationRepository):
        self.repository = repository

    def predict(self, ad: PredictionRequest) -> bool:
        return not (
            ad.is_verified_seller
            or ad.images_qty >= self.repository.get_min_images_qty()
        )

    async def predict_async(self, ad: PredictionRequest) -> bool:
        with model_time.time():
            try:
                async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
                    await sleep(uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S))
                    if random() < settings.MODEL_FAILURE_RATE:
                        raise ModelError("Injected model failure")
                    result = await to_thread(self.predict, ad)
            except TimeoutError:
                predictions.labels("timeout").inc()
                raise
            except Exception:
                predictions.labels("error").inc()
                raise
            predictions.labels("violation" if result else "ok").inc()
            return result


def get_service() -> ModerationService:
    return ModerationService(ModerationRepository())
