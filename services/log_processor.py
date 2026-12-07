from __future__ import annotations

import asyncio
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional, Callable
from collections import Counter
from pathlib import Path

logger = logging.getLogger(__name__)


@dataclass
class ChunkResult:
    chunk_id: int
    file_path: str
    lines_processed: int
    errors_found: int
    warnings_found: int
    level_counts: Dict[str, int] = field(default_factory=dict)
    top_errors: List[tuple] = field(default_factory=list)
    processing_time: float = 0.0
    error: Optional[str] = None
    events: List[Dict[str, Any]] = field(default_factory=list)


LOG_PATTERN = re.compile(
    r'(?P<timestamp>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})'
    r'.*?'
    r'(?P<level>DEBUG|INFO|WARNING|ERROR|CRITICAL)'
    r'.*?'
    r'(?P<message>.*)'
)

ERROR_PATTERN = re.compile(r'error|exception|failed|fatal', re.IGNORECASE)
IP_PATTERN = re.compile(r'\b(?:\d{1,3}\.){3}\d{1,3}\b')
URL_PATTERN = re.compile(r'https?://\S+')
NUMBER_PATTERN = re.compile(r'\d+')


class LogProcessor:

    def __init__(
        self,
        max_workers: int = 4,
        chunk_size: int = 1000,
        max_memory_mb: int = 100
    ):
        self.max_workers = max_workers
        self.chunk_size = chunk_size
        self.max_memory_mb = max_memory_mb
        self.executor: Optional[ThreadPoolExecutor] = None

    async def __aenter__(self):
        self.executor = ThreadPoolExecutor(
            max_workers=self.max_workers,
            thread_name_prefix="log_processor"
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.executor:
            self.executor.shutdown(wait=True)

    def _process_chunk(
        self,
        chunk_id: int,
        file_path: str,
        lines: List[str]
    ) -> ChunkResult:
        start_time = time.time()

        try:
            level_counts: Counter = Counter()
            error_messages: Counter = Counter()
            errors_found = 0
            warnings_found = 0
            events: List[Dict[str, Any]] = []

            service = self._extract_service_name(file_path)

            for line in lines:
                match = LOG_PATTERN.search(line)

                if match:
                    level = match.group('level')
                    message = match.group('message').strip()
                    ts_str = match.group('timestamp')

                    try:
                        ts = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                        ts = ts.replace(tzinfo=timezone.utc)
                    except ValueError:
                        ts = None

                    level_counts[level] += 1

                    if level in ('ERROR', 'CRITICAL'):
                        errors_found += 1
                        normalized = self._normalize_message(message)
                        error_messages[normalized] += 1
                    elif level == 'WARNING':
                        warnings_found += 1

                    events.append({
                        "service": service,
                        "file_path": file_path,
                        "chunk_id": chunk_id,
                        "timestamp": ts,
                        "level": level,
                        "message": message,
                    })
                else:
                    if ERROR_PATTERN.search(line):
                        errors_found += 1
                        level_counts['UNKNOWN_ERROR'] += 1
                        events.append({
                            "service": service,
                            "file_path": file_path,
                            "chunk_id": chunk_id,
                            "timestamp": None,
                            "level": "UNKNOWN_ERROR",
                            "message": line.strip()[:1000],
                        })

            top_errors = error_messages.most_common(5)

            return ChunkResult(
                chunk_id=chunk_id,
                file_path=file_path,
                lines_processed=len(lines),
                errors_found=errors_found,
                warnings_found=warnings_found,
                level_counts=dict(level_counts),
                top_errors=top_errors,
                processing_time=time.time() - start_time,
                events=events,
            )

        except Exception as e:
            return ChunkResult(
                chunk_id=chunk_id,
                file_path=file_path,
                lines_processed=0,
                errors_found=0,
                warnings_found=0,
                error=str(e),
                processing_time=time.time() - start_time,
            )

    @staticmethod
    def _normalize_message(message: str) -> str:
        normalized = NUMBER_PATTERN.sub('<NUM>', message)
        normalized = IP_PATTERN.sub('<IP>', normalized)
        normalized = URL_PATTERN.sub('<URL>', normalized)
        return normalized[:200]

    @staticmethod
    def _extract_service_name(file_path: str) -> str:
        name = Path(file_path).stem
        for prefix in ("log_", "test_"):
            if name.startswith(prefix):
                name = name[len(prefix):]
        return name or "unknown"

    def _read_file_in_chunks(self, file_path: str) -> List[tuple]:
        chunks = []
        chunk_id = 0
        current_lines = []

        try:
            with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
                for line in f:
                    current_lines.append(line)
                    if len(current_lines) >= self.chunk_size:
                        chunks.append((chunk_id, file_path, current_lines))
                        current_lines = []
                        chunk_id += 1

                if current_lines:
                    chunks.append((chunk_id, file_path, current_lines))

            return chunks

        except Exception:
            return []

    async def process_files(
        self,
        file_paths: List[str],
        progress_callback: Optional[Callable[[int, int], None]] = None
    ) -> Dict[str, Any]:
        if not self.executor:
            raise RuntimeError("Processor not initialized")

        start_time = time.time()
        loop = asyncio.get_event_loop()

        read_tasks = [
            loop.run_in_executor(self.executor, self._read_file_in_chunks, fp)
            for fp in file_paths
        ]
        files_chunks = await asyncio.gather(*read_tasks)

        all_chunks: List[tuple] = []
        for chunks in files_chunks:
            all_chunks.extend(chunks)

        total_chunks = len(all_chunks)

        if total_chunks == 0:
            return {
                "total_files": len(file_paths),
                "total_chunks": 0,
                "error": "No data"
            }

        process_tasks = [
            loop.run_in_executor(
                self.executor, self._process_chunk, cid, fp, lines
            )
            for cid, fp, lines in all_chunks
        ]

        chunk_results: List[ChunkResult] = []
        completed = 0

        for coro in asyncio.as_completed(process_tasks):
            result = await coro
            chunk_results.append(result)
            completed += 1

            if progress_callback:
                progress_callback(completed, total_chunks)

        aggregated = self._aggregate_results(chunk_results, file_paths)
        aggregated["total_time"] = time.time() - start_time
        aggregated["workers"] = self.max_workers
        aggregated["throughput_lines_per_sec"] = (
            aggregated["total_lines"] / aggregated["total_time"]
            if aggregated["total_time"] > 0 else 0
        )

        return aggregated

    @staticmethod
    def _aggregate_results(
        chunk_results: List[ChunkResult],
        file_paths: List[str]
    ) -> Dict[str, Any]:
        total_lines = 0
        total_errors = 0
        total_warnings = 0
        all_level_counts: Counter = Counter()
        all_error_messages: Counter = Counter()
        failed_chunks = []
        all_events: List[Dict[str, Any]] = []

        by_file: Dict[str, List[ChunkResult]] = {}

        for result in chunk_results:
            if result.error:
                failed_chunks.append({
                    "chunk_id": result.chunk_id,
                    "file": result.file_path,
                    "error": result.error
                })
                continue

            total_lines += result.lines_processed
            total_errors += result.errors_found
            total_warnings += result.warnings_found
            all_level_counts.update(result.level_counts)
            all_error_messages.update(result.top_errors)
            all_events.extend(result.events)

            by_file.setdefault(result.file_path, []).append(result)

        file_stats = [
            {
                "file_path": fp,
                "chunks": len(chunks),
                "lines": sum(c.lines_processed for c in chunks),
                "errors": sum(c.errors_found for c in chunks),
                "warnings": sum(c.warnings_found for c in chunks),
                "processing_time": sum(c.processing_time for c in chunks)
            }
            for fp, chunks in by_file.items()
        ]

        return {
            "total_files": len(file_paths),
            "processed_files": len(by_file),
            "total_chunks": len(chunk_results),
            "failed_chunks": failed_chunks,
            "total_lines": total_lines,
            "total_errors": total_errors,
            "total_warnings": total_warnings,
            "level_counts": dict(all_level_counts),
            "top_errors": all_error_messages.most_common(10),
            "file_stats": file_stats,
            "events": all_events,
        }