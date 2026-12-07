from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import aiofiles

from storage import task_storage
from models import AnalysisStatus
from services.data_collector import DataCollector
from services.log_processor import LogProcessor
from database import AsyncSessionLocal
from repositories import EventRepository
from config import config

logger = logging.getLogger(__name__)


async def run_analysis(task_id: str, dataset_id: str, params: dict):
    task = task_storage[task_id]

    try:
        task.status = AnalysisStatus.RUNNING
        task.updated_at = datetime.now(timezone.utc)
        task.progress = 0
        task.steps = ["Init"]

        collected_files: list[str] = []
        collection = {"success_count": 0, "errors": []}
        saved_path = None

        async with DataCollector() as collector:
            collection = await collector.collect_all_services()

            saved_path = await collector.save_to_file(
                collection, f"collection_{task_id}.json"
            )

            task.steps.append(f"Collected {collection['success_count']} services")
            task.progress = 30

            if params.get("download_files", False):
                file_ids = [f"log_{i:04d}" for i in range(100)]
                file_result = await collector.collect_100_files(
                    base_url=params.get("file_url", "https://api.example.com/logs"),
                    file_ids=file_ids,
                    folder=f"analysis_{task_id}"
                )

                collected_files = [
                    str(Path("data") / f"analysis_{task_id}" / f"{fid}.log")
                    for fid in file_result.get("downloaded", {}).keys()
                ]

                task.steps.append(f"Downloaded {file_result['success_count']} files")
                task.progress = 50

        task.steps.append("Processing logs")
        task.progress = 55

        if not collected_files:
            collected_files = await _create_test_files(task_id)

        def progress_callback(completed: int, total: int):
            progress = 55 + int((completed / total) * 25)
            task.progress = progress
            task.updated_at = datetime.now(timezone.utc)

        async with LogProcessor(
            max_workers=config.processing_workers,
            chunk_size=config.processing_chunk_size,
        ) as processor:
            processing_result = await processor.process_files(
                collected_files,
                progress_callback=progress_callback
            )

        task.steps.append(
            f"Processed {processing_result.get('processed_files', 0)} files"
        )
        task.progress = 80

        task.steps.append("Saving to database")
        task.progress = 85

        events = processing_result.pop("events", [])

        async with AsyncSessionLocal() as session:
            repo = EventRepository(session)

            events_saved = await repo.save_raw_events(
                task_id=task_id,
                events=events,
            )

            aggregated = await repo.save_aggregated_stats(
                task_id=task_id,
                stats=processing_result,
            )

            task.steps.append(f"Saved {events_saved} events")
            task.progress = 95

        report_path = await _save_report(task_id, processing_result)

        task.status = AnalysisStatus.COMPLETED
        task.progress = 100
        task.result = {
            "summary": f"Analysis {dataset_id} completed",
            "collection": {
                "services": collection.get('success_count', 0),
                "files": len(collected_files),
                "collection_file": saved_path,
            },
            "processing": processing_result,
            "database": {
                "raw_events_saved": events_saved,
                "aggregated_id": aggregated.id,
            },
            "report_path": str(report_path),
            "params": params,
        }
        task.steps.append("Done")
        task.updated_at = datetime.now(timezone.utc)

    except asyncio.CancelledError:
        task.status = AnalysisStatus.FAILED
        task.error = "Cancelled"
        task.updated_at = datetime.now(timezone.utc)
        raise
    except Exception as e:
        task.status = AnalysisStatus.FAILED
        task.error = str(e)
        task.updated_at = datetime.now(timezone.utc)


async def _create_test_files(task_id: str) -> list[str]:
    import random

    folder = Path(f"data/test_{task_id}")
    folder.mkdir(parents=True, exist_ok=True)

    levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    messages = [
        "User login successful",
        "Database connection timeout",
        "Payment processing failed for user {uid}",
        "Cache miss for key {key}",
        "API rate limit exceeded from IP {ip}",
        "File uploaded successfully",
        "Authentication error: invalid token",
        "Connection refused to {url}",
    ]

    files = []
    for i in range(5):
        file_path = folder / f"test_{i}.log"
        lines = []

        for _ in range(1000):
            level = random.choice(levels)
            msg = random.choice(messages)
            msg = msg.format(
                uid=random.randint(1, 10000),
                key=f"key_{random.randint(1, 100)}",
                ip=f"192.168.{random.randint(1, 255)}.{random.randint(1, 255)}",
                url=f"https://api.example.com/endpoint/{random.randint(1, 100)}"
            )
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            lines.append(f"{timestamp} [{level}] {msg}\n")

        async with aiofiles.open(file_path, 'w', encoding='utf-8') as f:
            await f.writelines(lines)

        files.append(str(file_path))

    return files


async def _save_report(task_id: str, result: dict) -> Path:
    report_path = Path(f"data/report_{task_id}.json")
    report_path.parent.mkdir(exist_ok=True)

    report_data = {k: v for k, v in result.items() if k != "events"}

    async with aiofiles.open(report_path, 'w', encoding='utf-8') as f:
        await f.write(json.dumps(report_data, indent=2, default=str, ensure_ascii=False))

    return report_path