import asyncio

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from hw3.settings import MODEL_MAX_CONCURRENCY
from hw6.metrics import RequestMetrics, metrics
from hw6.tracing import TraceMiddleware
from routers.predict import router as predict_router


async def validation_error_handler(_: Request, exc: RequestValidationError):
    errors = [
        {"field": ".".join(map(str, error["loc"])), "message": error["msg"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": errors})


async def root():
    return {"message": "Hello World"}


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

    @app.exception_handler(TimeoutError)
    async def model_timeout(request, exc):
        return JSONResponse({"detail": "Model timeout. Try /async_predict."}, status_code=503)

    app.include_router(predict_router)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.get("/")(root)
    return app


app = create_app()
