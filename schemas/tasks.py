from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

MAX_ID = 2147483647
PositiveId = Annotated[int, Field(gt=0, le=MAX_ID)]


class AsyncPredictionRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: PositiveId


class TaskCreated(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: datetime
