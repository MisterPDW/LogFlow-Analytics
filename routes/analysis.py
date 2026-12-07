from fastapi import APIRouter, HTTPException, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from datetime import datetime, timezone
import uuid
import asyncio
import logging

from models import AnalysisRequest, AnalysisResult, AnalysisStatus
from storage import task_storage
from tasks import run_analysis
from database import get_session
from repositories import EventRepository

router = APIRouter(prefix="/analysis", tags=["analysis"])
logger = logging.getLogger(__name__)


@router.post("/start")
async def start_analysis(request: AnalysisRequest):
    task_id = str(uuid.uuid4())
    current_time = datetime.now(timezone.utc)

    task_storage[task_id] = AnalysisResult(
        task_id=task_id,
        status=AnalysisStatus.PENDING,
        created_at=current_time,
        updated_at=current_time,
        progress=0.0,
        steps=[],
        result=None,
        error=None
    )

    asyncio.create_task(
        run_analysis(task_id, request.dataset_id, request.params)
    )

    return {
        "task_id": task_id,
        "status": "accepted",
        "message": "Analysis started"
    }


@router.get("/status/{task_id}")
async def get_status(task_id: str):
    if task_id not in task_storage:
        raise HTTPException(status_code=404, detail="Task not found")
    return task_storage[task_id]


@router.get("/active")
async def get_active_tasks():
    return [
        {
            "task_id": task.task_id,
            "status": task.status,
            "progress": task.progress,
            "steps": task.steps
        }
        for task in task_storage.values()
        if task.status in (AnalysisStatus.PENDING, AnalysisStatus.RUNNING)
    ]


@router.delete("/cancel/{task_id}")
async def cancel_task(task_id: str):
    if task_id not in task_storage:
        raise HTTPException(status_code=404, detail="Task not found")

    task = task_storage[task_id]

    if task.status in (AnalysisStatus.COMPLETED, AnalysisStatus.FAILED):
        raise HTTPException(
            status_code=400,
            detail=f"Cannot cancel task with status: {task.status}"
        )

    for t in asyncio.all_tasks():
        if t.get_name() == f"analysis_{task_id}":
            t.cancel()
            break

    task.status = AnalysisStatus.FAILED
    task.error = "Cancelled by user"
    task.updated_at = datetime.now(timezone.utc)

    return {"message": "Task cancelled"}


@router.get("/db/stats")
async def get_db_stats(session: AsyncSession = Depends(get_session)):
    repo = EventRepository(session)
    stats = await repo.get_all_stats(limit=100)

    return {
        "total": len(stats),
        "items": [
            {
                "id": s.id,
                "task_id": s.task_id,
                "total_lines": s.total_lines,
                "errors_count": s.errors_count,
                "warnings_count": s.warnings_count,
                "throughput": s.throughput,
                "created_at": s.created_at.isoformat(),
            }
            for s in stats
        ]
    }


@router.get("/db/task/{task_id}")
async def get_task_from_db(
    task_id: str,
    session: AsyncSession = Depends(get_session)
):
    repo = EventRepository(session)
    stats = await repo.get_stats_by_task(task_id)

    if not stats:
        raise HTTPException(404, "Task not found in DB")

    level_counts = await repo.count_events_by_level(task_id)

    return {
        "task_id": stats.task_id,
        "total_lines": stats.total_lines,
        "errors_count": stats.errors_count,
        "warnings_count": stats.warnings_count,
        "level_counts": level_counts,
        "period_start": stats.period_start.isoformat() if stats.period_start else None,
        "period_end": stats.period_end.isoformat() if stats.period_end else None,
        "throughput": stats.throughput,
        "processing_time": stats.processing_time,
    }


@router.get("/db/events/{task_id}")
async def get_events_from_db(
    task_id: str,
    level: str | None = None,
    limit: int = 100,
    session: AsyncSession = Depends(get_session)
):
    repo = EventRepository(session)
    events = await repo.get_events_by_task(task_id, level=level, limit=limit)

    return {
        "task_id": task_id,
        "filter": {"level": level},
        "count": len(events),
        "items": [
            {
                "id": e.id,
                "level": e.level,
                "service": e.service,
                "timestamp": e.timestamp.isoformat() if e.timestamp else None,
                "message": e.message[:200],
            }
            for e in events
        ]
    }


@router.get("/db/top-errors")
async def get_top_errors(
    limit: int = 10,
    session: AsyncSession = Depends(get_session)
):
    repo = EventRepository(session)
    errors = await repo.get_top_errors_across_tasks(limit=limit)
    return {"top_errors": errors}


@router.delete("/db/cleanup")
async def cleanup_old_records(
    days: int = 30,
    session: AsyncSession = Depends(get_session)
):
    repo = EventRepository(session)
    result = await repo.cleanup_old_records(days=days)
    return {"deleted": result, "days": days}