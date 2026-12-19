import asyncio
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError
from starlette.datastructures import State

import settings
from clients.redis import RedisPredictionStorage
from main import app, create_app
from repositories.advertisements import ItemRepository
from repositories.tasks import ModerationTaskRepository
from routers.tasks import get_cache, get_pool
from schemas.moderation import PredictionRequest

pytestmark = pytest.mark.anyio
AD = dict(item_id=1, seller_id=2, is_verified_seller=False, name="ad",
          description="test", category=1, images_qty=0)


@pytest.fixture
def anyio_backend():
    return "asyncio"


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.fixture
def pool():
    pool = MagicMock(spec=asyncpg.Pool)
    pool.acquire = AsyncMock()
    return pool


@pytest.fixture
def cache():
    storage = RedisPredictionStorage(AsyncMock())
    storage.client.get.return_value = None
    return storage


@pytest.fixture
async def api(pool, cache, monkeypatch):
    app.dependency_overrides[get_pool] = lambda: pool
    app.dependency_overrides[get_cache] = lambda: cache
    monkeypatch.setattr(ItemRepository, "for_prediction", AsyncMock(return_value=PredictionRequest(**AD)))
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            yield client
    finally:
        del app.dependency_overrides[get_pool], app.dependency_overrides[get_cache]


async def test_route_labels(api, monkeypatch):
    monkeypatch.setattr(ModerationTaskRepository, "get", AsyncMock(return_value=None))
    for path, urls in [
        ("/moderation_result/{task_id}", ["/moderation_result/1", "/moderation_result/2"]),
        ("unmatched", ["/unknown/123"]),
    ]:
        labels = dict(method="GET", path=path, status="404")
        before = sample("http_requests_total", **labels)
        for url in urls:
            assert (await api.get(url)).status_code == 404
        assert sample("http_requests_total", **labels) - before == len(urls)


async def test_exception():
    test_app = create_app()

    @test_app.get("/fail")
    async def fail():
        raise RuntimeError()

    labels = dict(method="GET", path="/fail", status="500")
    before = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    transport = ASGITransport(app=test_app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/fail")).status_code == 500
    assert sample("http_requests_total", **labels) - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("url", ["/predict", "/simple_predict?item_id=1"])
async def test_timeout(api, monkeypatch, url):
    monkeypatch.setattr("services.moderation.sleep", asyncio.sleep)
    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", .05)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", .05)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", .005)
    before = sample("model_predictions_total", result="timeout")
    response = await api.post(url, json=AD)
    assert response.status_code == 503 and "/async_predict" in response.text
    assert sample("model_predictions_total", result="timeout") - before == 1


@pytest.mark.parametrize("operation", ["get", "set"])
async def test_cache_error(api, cache, operation):
    getattr(cache.client, operation).side_effect = ConnectionError("offline")
    before = sample("cache_requests_total", result="error")
    response = await api.post("/simple_predict?item_id=1")
    assert response.status_code == 200 and response.json() is True
    assert sample("cache_requests_total", result="error") - before == 1


async def test_pool_exhausted(api, pool):
    pool.acquire.side_effect = TimeoutError()
    assert (await api.post("/simple_predict?item_id=1")).status_code == 503
    pool.acquire.assert_awaited_once_with(timeout=.2)


@pytest.mark.parametrize("db_error,redis_error,code,status", [
    (None, None, 200, "ok"),
    (TimeoutError(), None, 503, "unavailable"),
    (None, ConnectionError(), 200, "degraded"),
])
async def test_health(api, pool, cache, db_error, redis_error, code, status):
    pool.fetchval.side_effect = db_error
    cache.client.ping.side_effect = redis_error
    for url, expected in [("/health/live", 200), ("/health/ready", code), ("/metrics", 200)]:
        labels = dict(method="GET", path=url, status=str(expected))
        before = sample("http_requests_total", **labels)
        response = await api.get(url)
        assert response.status_code == expected
        assert sample("http_requests_total", **labels) == before
        if url == "/health/live":
            pool.fetchval.assert_not_awaited()
            cache.client.ping.assert_not_awaited()
        if url == "/health/ready":
            assert response.json()["status"] == status
            if redis_error:
                assert response.json()["dependency"] == "redis"


async def test_failure_injection(api, monkeypatch):
    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result="error")
    assert (await api.post("/simple_predict?item_id=1")).status_code == 500
    assert sample("model_predictions_total", result="error") - before == 1


async def test_cache_hit_skips_model(api, cache, pool):
    cache.client.get.return_value = b"0"
    before = sample("cache_requests_total", result="hit")
    response = await api.post("/simple_predict?item_id=1")
    assert response.status_code == 200 and response.json() is False
    assert sample("cache_requests_total", result="hit") - before == 1
    cache.client.set.assert_not_awaited()
    pool.acquire.assert_not_awaited()


async def test_worker_timeout(monkeypatch):
    from workers import moderation_worker as worker

    monkeypatch.setattr("services.moderation.ModerationService.predict_async",
                        AsyncMock(side_effect=TimeoutError()))
    with pytest.raises(worker.TemporaryModerationError, match="Model timeout"):
        await worker.predict_item(PredictionRequest(**AD))


async def test_shared_slots_and_recovery(api, monkeypatch):
    entered, finish = asyncio.Event(), asyncio.Event()

    async def hold(self, ad):
        entered.set()
        await finish.wait()
        return False

    monkeypatch.setattr(app, "state", State({"model_slots": asyncio.Semaphore(1)}))
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", .01)
    monkeypatch.setattr("services.moderation.ModerationService.predict_async", hold)
    active = sample("model_in_flight")
    rejected = sample("model_rejected_total")
    first = asyncio.create_task(api.post("/predict", json=AD))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert sample("model_in_flight") == active + 1
        for url in ("/simple_predict?item_id=1", "/predict"):
            response = await api.post(url, json=AD)
            assert response.status_code == 503
            assert response.headers["Retry-After"] == "1"
        assert sample("model_rejected_total") - rejected == 2
    finally:
        finish.set()
        await first
    assert sample("model_in_flight") == active
    assert (await api.post("/simple_predict?item_id=1")).status_code == 200


async def test_trace_isolation(api):
    from observability.tracing import trace_id

    responses = await asyncio.gather(*[
        api.get("/", headers={"X-Request-ID": value}) for value in ("one", "two")
    ])
    assert [r.headers["X-Request-ID"] for r in responses] == ["one", "two"]
    generated = (await api.get("/missing")).headers["X-Request-ID"]
    assert generated and generated != (await api.get("/")).headers["X-Request-ID"]
    assert trace_id.get() is None
    assert 'trace_id=' not in (await api.get("/metrics")).text
