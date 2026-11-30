from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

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
    app.include_router(predict_router)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.get("/")(root)
    return app


app = create_app()
