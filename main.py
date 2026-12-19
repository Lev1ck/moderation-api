import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from clients.postgres import DatabaseUnavailable
from clients.redis import get_redis_storage
from observability.metrics import RequestMetrics, metrics, pool_limit, pool_used
from observability.tracing import TraceMiddleware, configure_logging
from routers.predict import router as predict_router
from routers.tasks import router as task_router
from services.bulkhead import ModelBusy
from services.moderation import ModelError
from settings import MODEL_MAX_CONCURRENCY, get_dsn


async def validation_error_handler(_: Request, exc: RequestValidationError):
    errors = [
        {"field": ".".join(map(str, error["loc"])), "message": error["msg"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


async def root():
    return {"message": "Ad Moderation API"}


def create_app(*, lifespan=None) -> FastAPI:
    app = FastAPI(title="Ad Moderation API", lifespan=lifespan)
    app.add_middleware(RequestMetrics)
    app.add_middleware(TraceMiddleware)
    app.state.model_slots = asyncio.Semaphore(MODEL_MAX_CONCURRENCY) if MODEL_MAX_CONCURRENCY else None

    @app.exception_handler(Exception)
    async def internal_error(request, exc):
        return JSONResponse({"detail": "Internal server error"}, status_code=500,
                            headers={"X-Request-ID": request.state.trace_id})

    app.get("/metrics", include_in_schema=False)(metrics)

    @app.exception_handler(ModelBusy)
    async def busy(request, exc):
        return JSONResponse({"detail": "Model busy. Retry later."}, status_code=503,
                            headers={"Retry-After": "1"})

    @app.exception_handler(TimeoutError)
    async def model_timeout(request, exc):
        return JSONResponse({"detail": "Model timeout. Try /async_predict."}, status_code=503)

    app.include_router(predict_router)
    app.include_router(task_router)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.get("/")(root)
    return app


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with asyncpg.create_pool(get_dsn(), min_size=0) as pool, get_redis_storage() as cache:
        app.state.pool = pool
        pool_used.set_function(lambda: pool.get_size() - pool.get_idle_size())
        pool_limit.set(pool.get_max_size())
        app.state.cache = cache
        yield


if logging.getLogger("uvicorn").handlers:
    configure_logging()

app = create_app(lifespan=lifespan)


@app.exception_handler(DatabaseUnavailable)
async def database_error(_: Request, exc: DatabaseUnavailable):
    return JSONResponse({"detail": "Database unavailable"}, status_code=503)


@app.exception_handler(ModelError)
async def model_error(_: Request, exc: ModelError):
    return JSONResponse({"detail": "Prediction failed"}, status_code=500)
