from __future__ import annotations

import os
import socket

from app.celery_app import celery_app
from app.config import Settings
from app.db import create_db_engine, create_session_factory, init_db
from app.models import JobStatus
from app.queue_backend import claim_specific_job_id, execute_claimed_job
from app.retries import RetryPolicy

_settings = Settings.from_env()
_engine = None
_session_factory = None


def _get_session_factory():
    global _engine, _session_factory
    if _session_factory is None:
        _engine = create_db_engine(_settings.database_url)
        init_db(_engine)
        _session_factory = create_session_factory(_engine)
    return _session_factory


def run_job_for_celery(job_id: str, task_self=None) -> dict:
    """Shared Celery task entry point executing the DB-backed job runner."""
    settings = Settings.from_env()
    settings.ensure_dirs()
    session_factory = _get_session_factory()
    worker_id = f"celery-{socket.gethostname()}-{os.getpid()}"
    if not claim_specific_job_id(session_factory, job_id, worker_id):
        return {"job_id": job_id, "status": "skipped_already_claimed"}

    retry_policy = RetryPolicy(
        base_delay_seconds=settings.retry_base_delay_seconds,
        max_delay_seconds=settings.retry_max_delay_seconds,
    )
    status, retry_delay = execute_claimed_job(
        session_factory,
        job_id,
        outputs_dir=settings.outputs_dir,
        retry_policy=retry_policy,
    )
    if status == JobStatus.QUEUED.value and retry_delay is not None and task_self is not None:
        raise task_self.retry(countdown=max(0.05, retry_delay))
    return {"job_id": job_id, "status": status}


if celery_app is not None:  # pragma: no cover - celery is installed in Docker/prod

    @celery_app.task(bind=True, name="jobs.process_job")
    def process_job_task(self, job_id: str) -> dict:
        return run_job_for_celery(job_id, task_self=self)
else:

    def process_job_task(job_id: str) -> dict:  # type: ignore[misc]
        raise RuntimeError(
            "Celery is not installed. Use QUEUE_BACKEND=local or install requirements-prod.txt."
        )
