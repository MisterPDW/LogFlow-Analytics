from typing import List
from dataclasses import dataclass, field


@dataclass
class ServiceConfig:
    name: str
    url: str
    endpoint: str
    timeout: int = 30


@dataclass
class AppConfig:
    services: List[ServiceConfig] = field(default_factory=lambda: [
        ServiceConfig(
            name="auth_service",
            url="https://api.auth-service.com",
            endpoint="/logs/2026-09-15",
            timeout=20
        ),
        ServiceConfig(
            name="payment_service",
            url="https://api.payment-service.com",
            endpoint="/transactions/2026-09",
            timeout=30
        ),
        ServiceConfig(
            name="user_service",
            url="https://api.user-service.com",
            endpoint="/users/active",
            timeout=15
        ),
        ServiceConfig(
            name="analytics_service",
            url="https://api.analytics-service.com",
            endpoint="/metrics/daily",
            timeout=25
        ),
        ServiceConfig(
            name="notification_service",
            url="https://api.notification-service.com",
            endpoint="/logs/sent",
            timeout=20
        ),
    ])

    max_concurrent_requests: int = 10
    request_timeout: int = 30
    retry_attempts: int = 3

    processing_workers: int = 4
    processing_chunk_size: int = 1000
    processing_max_memory_mb: int = 100

    database_url: str = "sqlite+aiosqlite:///data/analytics.db"
    db_echo: bool = False
    db_pool_size: int = 5
    db_max_overflow: int = 10
    db_pool_timeout: int = 30

    db_batch_size: int = 500
    db_retention_days: int = 30
    db_cleanup_enabled: bool = True
    db_cleanup_interval_hours: int = 24

    data_dir: str = "data"
    log_level: str = "INFO"


config = AppConfig()