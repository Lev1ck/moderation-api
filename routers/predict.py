from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException

from repositories.moderation import ModerationRepository
from schemas.moderation import PredictionRequest
from services.audit import audit_prediction
from services.moderation import ModerationService

router = APIRouter()


def get_service() -> ModerationService:
    return ModerationService(ModerationRepository())


@router.post(
    "/predict",
    response_model=bool,
    responses={400: {"description": "Invalid request"}, 500: {"description": "Prediction failed"}},
)
async def predict(
    ad: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_service),
) -> bool:
    try:
        result = await service.predict_async(ad)
    except TimeoutError:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc
    background_tasks.add_task(audit_prediction, ad.item_id, result, "/predict")
    return result
