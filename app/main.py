"""FastAPI control plane. Runs the pipeline reconciliation loop in the background."""

import asyncio
import logging
from contextlib import asynccontextmanager, suppress

from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse
from prometheus_client import REGISTRY

from app.api import dashboard, pipelines, sources
from app.config import get_settings
from app.database import new_session
from app.errors import ApiError
from app.logging_config import configure_logging
from app.security import bootstrap_default_key
from app.services.metrics import ReplicationCollector
from app.services.pipelines import reconcile_all

logger = logging.getLogger(__name__)


async def _reconcile_loop(interval: int) -> None:
    while True:
        await asyncio.to_thread(reconcile_all)
        await asyncio.sleep(interval)


@asynccontextmanager
async def lifespan(_: FastAPI):
    configure_logging("api")
    settings = get_settings()
    bootstrap_default_key()
    REGISTRY.register(ReplicationCollector(new_session))
    task = asyncio.create_task(_reconcile_loop(settings.reconcile_interval_seconds))
    logger.info("API started (env=%s)", settings.app_env)
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


app = FastAPI(
    title="ETL Pipeline Manager",
    version="1.0.0",
    description="Oracle to ClickHouse CDC replication. Register Oracle sources, browse eligible tables, configure and monitor Debezium-based "
                "replication pipelines into the shared ClickHouse destination. Authenticate with the X-API-Key header.",
    lifespan=lifespan,
)


@app.exception_handler(ApiError)
async def api_error_handler(_: Request, exc: ApiError) -> JSONResponse:
    return JSONResponse(status_code=exc.status, content={"detail": exc.detail, **exc.extra})


@app.exception_handler(Exception)
async def unexpected_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


api = APIRouter(prefix="/api/v1")
api.include_router(sources.router)
api.include_router(pipelines.router)
api.include_router(dashboard.router)
app.include_router(api)
app.include_router(dashboard.health_router)
