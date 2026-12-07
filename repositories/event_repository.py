from __future__ import annotations

import json
import logging
from datetime import datetime, timezone, timedelta
from typing import List, Optional, Dict, Any

from sqlalchemy import select, func, delete
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from database import RawEvent, AggregatedStat
from config import config

logger = logging.getLogger(__name__)


class EventRepository:

    def __init__(self, session: AsyncSession):
        self.session = session

    async def save_raw_events(
        self,
        task_id: str,
        events: List[Dict[str, Any]],
        batch_size: int | None = None,
    ) -> int:
        if batch_size is None:
            batch_size = config.db_batch_size

        saved = 0
        for i in range(0, len(events), batch_size):
            batch = events[i:i + batch_size]

            raw_events = [
                RawEvent(
                    task_id=task_id,
                    service=e.get("service"),
                    file_path=e.get("file_path"),
                    chunk_id=e.get("chunk_id"),
                    timestamp=e.get("timestamp"),
                    level=e.get("level", "INFO"),
                    message=e.get("message", "")[:10000],
                )
                for e in batch
            ]

            self.session.add_all(raw_events)
            await self.session.flush()
            saved += len(raw_events)

        await self.session.commit()
        return saved

    async def get_events_by_task(
        self,
        task_id: str,
        level: Optional[str] = None,
        limit: int = 1000,
    ) -> List[RawEvent]:
        stmt = select(RawEvent).where(RawEvent.task_id == task_id)
        if level:
            stmt = stmt.where(RawEvent.level == level)
        stmt = stmt.order_by(RawEvent.id.desc()).limit(limit)
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def count_events_by_level(self, task_id: str) -> Dict[str, int]:
        stmt = (
            select(RawEvent.level, func.count(RawEvent.id))
            .where(RawEvent.task_id == task_id)
            .group_by(RawEvent.level)
        )
        result = await self.session.execute(stmt)
        return {row[0]: row[1] for row in result.all()}

    async def save_aggregated_stats(
        self,
        task_id: str,
        stats: Dict[str, Any],
        service: Optional[str] = None,
    ) -> AggregatedStat:
        period_stmt = select(
            func.min(RawEvent.timestamp),
            func.max(RawEvent.timestamp),
        ).where(RawEvent.task_id == task_id)

        period_result = await self.session.execute(period_stmt)
        period_row = period_result.first()
        period_start = period_row[0] if period_row else None
        period_end = period_row[1] if period_row else None

        aggregated = AggregatedStat(
            task_id=task_id,
            service=service,
            period_start=period_start,
            period_end=period_end,
            total_lines=stats.get("total_lines", 0),
            total_files=stats.get("processed_files", 0),
            errors_count=stats.get("total_errors", 0),
            warnings_count=stats.get("total_warnings", 0),
            level_counts=json.dumps(stats.get("level_counts", {})),
            top_errors=json.dumps(stats.get("top_errors", [])),
            processing_time=stats.get("total_time"),
            throughput=stats.get("throughput_lines_per_sec"),
        )

        self.session.add(aggregated)
        await self.session.commit()
        await self.session.refresh(aggregated)

        return aggregated

    async def get_stats_by_task(self, task_id: str) -> Optional[AggregatedStat]:
        stmt = select(AggregatedStat).where(AggregatedStat.task_id == task_id)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_all_stats(self, limit: int = 100, offset: int = 0) -> List[AggregatedStat]:
        stmt = (
            select(AggregatedStat)
            .order_by(AggregatedStat.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def get_top_errors_across_tasks(self, limit: int = 10) -> List[Dict[str, Any]]:
        stmt = (
            select(RawEvent.message, func.count(RawEvent.id).label("count"))
            .where(RawEvent.level.in_(["ERROR", "CRITICAL"]))
            .group_by(RawEvent.message)
            .order_by(func.count(RawEvent.id).desc())
            .limit(limit)
        )
        result = await self.session.execute(stmt)
        return [{"message": row[0], "count": row[1]} for row in result.all()]

    async def delete_events_by_task(self, task_id: str) -> int:
        stmt = delete(RawEvent).where(RawEvent.task_id == task_id)
        result = await self.session.execute(stmt)
        await self.session.commit()
        return result.rowcount if isinstance(result, CursorResult) else 0

    async def cleanup_old_records(self, days: int | None = None) -> Dict[str, int]:
        if days is None:
            days = config.db_retention_days

        cutoff = datetime.now(timezone.utc) - timedelta(days=days)

        stmt_events = delete(RawEvent).where(RawEvent.created_at < cutoff)
        result_events = await self.session.execute(stmt_events)
        events_deleted = result_events.rowcount if isinstance(result_events, CursorResult) else 0

        stmt_stats = delete(AggregatedStat).where(AggregatedStat.created_at < cutoff)
        result_stats = await self.session.execute(stmt_stats)
        stats_deleted = result_stats.rowcount if isinstance(result_stats, CursorResult) else 0

        await self.session.commit()

        return {
            "events_deleted": events_deleted,
            "stats_deleted": stats_deleted,
        }