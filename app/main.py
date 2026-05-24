from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.routes import router as api_router
from app.core.config import settings
from app.core.handlers import register_handlers
from app.core.logging import configure_logging
from app.core.middleware import RequestTimingMiddleware


def create_app() -> FastAPI:
    configure_logging(settings.log_level)

    app = FastAPI(title=settings.app_name, version=settings.version)

    app.add_middleware(RequestTimingMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_allow_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_handlers(app)

    @app.get("/")
    def root():
        return {"message": "FastAPI server running", "service": settings.app_name}


    app.include_router(api_router, prefix="/api")
    return app


app = create_app()

