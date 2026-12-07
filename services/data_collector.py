from __future__ import annotations

import asyncio
import aiohttp
import aiofiles
import json
import logging
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from pathlib import Path

from config import config, ServiceConfig

logger = logging.getLogger(__name__)


class DataCollector:

    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None
        self.semaphore = asyncio.Semaphore(config.max_concurrent_requests)
        self.results: Dict[str, Any] = {}
        self.errors: List[Dict[str, str]] = []

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=config.request_timeout)
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()

    async def fetch_service_data(
        self,
        service: ServiceConfig,
        retry_count: int = 0
    ) -> Dict[str, Any]:
        async with self.semaphore:
            url = f"{service.url}{service.endpoint}"

            try:
                logger.info(f"Loading {service.name}: {url}")

                async with self.session.get(url) as response:
                    if response.status == 200:
                        data = await response.json()
                        return {
                            "service": service.name,
                            "status": "success",
                            "data": data,
                            "timestamp": datetime.now(timezone.utc).isoformat()
                        }
                    else:
                        error_text = await response.text()
                        error_msg = f"HTTP {response.status}: {error_text[:100]}"

            except asyncio.TimeoutError:
                error_msg = f"Timeout after {service.timeout}s"

            except aiohttp.ClientError as e:
                error_msg = f"Client error: {str(e)}"

            except Exception as e:
                error_msg = f"Unexpected error: {str(e)}"

            if retry_count < config.retry_attempts:
                wait_time = 2 ** retry_count
                await asyncio.sleep(wait_time)
                return await self.fetch_service_data(service, retry_count + 1)

            return {
                "service": service.name,
                "status": "error",
                "error": error_msg,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

    async def collect_all_services(
        self,
        services: Optional[List[ServiceConfig]] = None
    ) -> Dict[str, Any]:
        if services is None:
            services = config.services

        tasks = [self.fetch_service_data(service) for service in services]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        collected_data = {}
        errors = []

        for result in results:
            if isinstance(result, dict):
                service_name = result.get("service", "unknown")
                if result.get("status") == "success":
                    collected_data[service_name] = result.get("data")
                else:
                    errors.append({
                        "service": service_name,
                        "error": result.get("error", "Unknown error")
                    })
            elif isinstance(result, Exception):
                errors.append({"service": "unknown", "error": str(result)})

        self.results = collected_data
        self.errors = errors

        return {
            "collected_data": collected_data,
            "errors": errors,
            "total_services": len(services),
            "success_count": len(collected_data),
            "error_count": len(errors),
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

    @staticmethod
    async def save_to_file(data: Dict[str, Any], filename: str = "collected_data.json"):
        filepath = Path(f"data/{filename}")
        filepath.parent.mkdir(exist_ok=True)

        async with aiofiles.open(filepath, 'w', encoding='utf-8') as f:
            await f.write(json.dumps(data, indent=2, default=str))

        return str(filepath)

    async def collect_100_files(
        self,
        base_url: str,
        file_ids: List[str],
        folder: str = "logs"
    ) -> Dict[str, Any]:
        tasks = [
            self.download_file(f"{base_url}/{fid}", fid, folder)
            for fid in file_ids
        ]

        file_results = await asyncio.gather(*tasks, return_exceptions=True)

        results = {}
        errors = []

        for result in file_results:
            if isinstance(result, dict):
                file_id = result.get("file_id")
                if result.get("status") == "success":
                    results[file_id] = result.get("file_path")
                else:
                    errors.append({"file_id": file_id, "error": result.get("error")})
            elif isinstance(result, Exception):
                errors.append({"file_id": "unknown", "error": str(result)})

        return {
            "downloaded": results,
            "errors": errors,
            "total": len(file_ids),
            "success_count": len(results),
            "error_count": len(errors)
        }

    async def download_file(
        self,
        url: str,
        file_id: str,
        folder: str = "logs"
    ) -> Dict[str, Any]:
        async with self.semaphore:
            try:
                filepath = Path(f"data/{folder}/{file_id}.log")
                filepath.parent.mkdir(exist_ok=True)

                async with self.session.get(url) as response:
                    if response.status == 200:
                        content = await response.text()
                        async with aiofiles.open(filepath, 'w', encoding='utf-8') as f:
                            await f.write(content)
                        return {
                            "file_id": file_id,
                            "status": "success",
                            "file_path": str(filepath),
                            "size_bytes": len(content)
                        }
                    else:
                        return {
                            "file_id": file_id,
                            "status": "error",
                            "error": f"HTTP {response.status}"
                        }
            except Exception as e:
                return {"file_id": file_id, "status": "error", "error": str(e)}