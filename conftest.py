from unittest.mock import AsyncMock

import pytest


@pytest.fixture(autouse=True)
def no_model_delay(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("services.moderation.sleep", sleep)
    return sleep
