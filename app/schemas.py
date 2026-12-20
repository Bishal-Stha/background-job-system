from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models import Job, JobStatus


class HealthResponse(BaseModel):
    status: str
    queue_backend: str
    database: str


class JobRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    type: str
    status: str
    idempotency_key: str | None = None
    progress: int = Field(ge=0, le=100)
    attempts: int
    max_attempts: int
    error: str | None = None
    result_url: str | None = None
    worker_id: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    updated_at: datetime
    replayed: bool = False

    @classmethod
    def from_orm_job(cls, job: Job, *, replayed: bool = False) -> JobRead:
        result_url = f"/jobs/{job.id}/result" if job.status == JobStatus.SUCCEEDED.value else None
        return cls(
            id=job.id,
            type=job.type,
            status=job.status,
            idempotency_key=job.idempotency_key,
            progress=job.progress,
            attempts=job.attempts,
            max_attempts=job.max_attempts,
            error=job.error,
            result_url=result_url,
            worker_id=job.worker_id,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            updated_at=job.updated_at,
            replayed=replayed,
        )


class JobListResponse(BaseModel):
    items: list[JobRead]
    total: int
    limit: int
    offset: int


class JobJsonRequest(BaseModel):
    job_type: str
    max_attempts: int | None = Field(default=None, ge=1, le=10)
    options: dict[str, Any] = Field(default_factory=dict)
