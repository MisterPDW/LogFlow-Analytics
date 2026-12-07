from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import asyncio
import logging

from routes.analysis import router
from database import init_db, close_db, AsyncSessionLocal
from repositories import EventRepository
from config import config

logging.basicConfig(level=config.log_level)
logger = logging.getLogger(__name__)


async def periodic_cleanup():
    while True:
        try:
            await asyncio.sleep(config.db_cleanup_interval_hours * 3600)

            async with AsyncSessionLocal() as session:
                repo = EventRepository(session)
                result = await repo.cleanup_old_records()

        except asyncio.CancelledError:
            raise
        except Exception:
            pass


@asynccontextmanager
async def lifespan(application: FastAPI):
    await init_db()

    cleanup_task = None
    if config.db_cleanup_enabled:
        cleanup_task = asyncio.create_task(periodic_cleanup())

    yield

    if cleanup_task:
        cleanup_task.cancel()
        try:
            await cleanup_task
        except asyncio.CancelledError:
            pass

    await close_db()


app = FastAPI(
    title="Analysis API",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router)


@app.get("/")
async def root():
    return {
        "message": "Analysis API v2",
        "docs": "/docs",
    }


@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "analysis-api"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="127.0.0.1",
        port=8000,
        reload=True,
    )