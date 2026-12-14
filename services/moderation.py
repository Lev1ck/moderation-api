from asyncio import sleep, to_thread
from random import uniform

from repositories.moderation import ModerationRepository
from schemas.moderation import PredictionRequest


class ModerationService:
    def __init__(self, repository: ModerationRepository):
        self.repository = repository

    def predict(self, ad: PredictionRequest) -> bool:
        return not (
            ad.is_verified_seller
            or ad.images_qty >= self.repository.get_min_images_qty()
        )

    async def predict_async(self, ad: PredictionRequest) -> bool:
        await sleep(uniform(0.1, 6.0))
        return await to_thread(self.predict, ad)
