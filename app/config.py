from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None and raw.strip() != "" else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw is not None and raw.strip() != "" else default


@dataclass(frozen=True)
class Settings:
    app_name: str = "background-job-system"
    environment: str = "development"
    log_level: str = "INFO"
    queue_backend: str = "local"  # "local" or "celery"
    database_url: str = "sqlite:///./data/jobs.db"
    storage_dir: Path = Path("./storage")
    max_upload_bytes: int = 10 * 1024 * 1024  # 10 MB
    worker_concurrency: int = 2
    worker_poll_interval_seconds: float = 0.05
    default_max_attempts: int = 3
    retry_base_delay_seconds: float = 0.2
    retry_max_delay_seconds: float = 10.0
    redis_url: str = "redis://redis:6379/0"
    celery_broker_url: str = "redis://redis:6379/0"
    celery_result_backend: str = "redis://redis:6379/1"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            app_name=os.getenv("APP_NAME", cls.app_name),
            environment=os.getenv("ENVIRONMENT", cls.environment),
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
            queue_backend=os.getenv("QUEUE_BACKEND", cls.queue_backend).lower().strip(),
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            storage_dir=Path(os.getenv("STORAGE_DIR", str(cls.storage_dir))).resolve(),
            max_upload_bytes=_env_int("MAX_UPLOAD_BYTES", cls.max_upload_bytes),
            worker_concurrency=max(1, _env_int("WORKER_CONCURRENCY", cls.worker_concurrency)),
            worker_poll_interval_seconds=max(
                0.01,
                _env_float("WORKER_POLL_INTERVAL_SECONDS", cls.worker_poll_interval_seconds),
            ),
            default_max_attempts=max(1, _env_int("DEFAULT_MAX_ATTEMPTS", cls.default_max_attempts)),
            retry_base_delay_seconds=max(
                0.0, _env_float("RETRY_BASE_DELAY_SECONDS", cls.retry_base_delay_seconds)
            ),
            retry_max_delay_seconds=max(
                0.0, _env_float("RETRY_MAX_DELAY_SECONDS", cls.retry_max_delay_seconds)
            ),
            redis_url=os.getenv("REDIS_URL", cls.redis_url),
            celery_broker_url=os.getenv("CELERY_BROKER_URL", cls.celery_broker_url),
            celery_result_backend=os.getenv("CELERY_RESULT_BACKEND", cls.celery_result_backend),
        )

    @property
    def inputs_dir(self) -> Path:
        return self.storage_dir / "inputs"

    @property
    def outputs_dir(self) -> Path:
        return self.storage_dir / "outputs"

    def ensure_dirs(self) -> None:
        self.inputs_dir.mkdir(parents=True, exist_ok=True)
        self.outputs_dir.mkdir(parents=True, exist_ok=True)
        if self.database_url.startswith("sqlite:///") and not self.database_url.endswith(":memory:"):
            raw_path = self.database_url.removeprefix("sqlite:///")
            Path(raw_path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
