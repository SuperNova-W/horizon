from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg_pool import PoolTimeout
from starlette.exceptions import HTTPException

from .config import Settings
from .cache import PublicationCache
from .db import ReadDatabase
from .errors import PublicationNotFound, ReadUnavailable
from .projects import router as project_router
from .portfolio import router as portfolio_router
from .routers import router
from .lead_matching import router as lead_matching_router


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(application):
        database = (
            ReadDatabase(settings.api_database_url.get_secret_value())
            if settings.api_database_url
            else None
        )
        application.state.database = database
        publication_cache = PublicationCache(
            size=settings.publication_cache_size,
            ttl=settings.publication_cache_ttl_seconds,
            max_inflight=settings.publication_cache_max_inflight,
            max_waiters=settings.publication_cache_max_waiters,
            loader_timeout=settings.publication_cache_loader_timeout_seconds,
        )
        application.state.publication_cache = publication_cache
        try:
            if database:
                await database.open()
            yield
        finally:
            await publication_cache.close()
            if database:
                await database.close()

    application = FastAPI(
        title="Horizon read API",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/api/v1/docs",
        openapi_url="/api/v1/openapi.json",
    )
    application.state.settings = settings

    # Starlette's HTTPException also covers unknown routes and wrong methods,
    # so every error uses the same {"error": {...}} envelope.
    @application.exception_handler(HTTPException)
    async def http_error(request, error):
        code = {400: "bad_request", 404: "not_found", 503: "unavailable"}.get(
            error.status_code,
            "bad_request" if error.status_code < 500 else "unavailable",
        )
        return JSONResponse(
            {"error": {"code": code, "message": error.detail}},
            status_code=error.status_code,
            headers=error.headers,
        )

    @application.exception_handler(RequestValidationError)
    async def validation_error(request, error):
        # Validation errors must not echo input tokens, identities, or unsafe query content.
        return JSONResponse(
            {
                "error": {
                    "code": "bad_request",
                    "message": "Invalid request parameters.",
                }
            },
            status_code=400,
        )

    @application.exception_handler(PublicationNotFound)
    async def missing(request, error):
        return JSONResponse(
            {
                "error": {
                    "code": "not_found",
                    "message": "No completed publication matches this selection.",
                }
            },
            status_code=404,
        )

    async def unavailable(request, error):
        return JSONResponse(
            {
                "error": {
                    "code": "unavailable",
                    "message": "This Horizon read is not available.",
                }
            },
            status_code=503,
        )

    for error_type in (ReadUnavailable, psycopg.Error, PoolTimeout):
        application.add_exception_handler(error_type, unavailable)

    application.include_router(router)
    application.include_router(project_router)
    application.include_router(portfolio_router)
    application.include_router(lead_matching_router)

    @application.get("/")
    def read_root():
        return {"Hello": "World from Horizon Server"}

    return application


app = create_app()
