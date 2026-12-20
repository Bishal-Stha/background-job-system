from __future__ import annotations

import json
import logging
import multiprocessing
import os
import signal
import socket
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session, sessionmaker

from app.config import Settings
from app.db import create_db_engine, create_session_factory, init_db
from app.jobs import JOB_HANDLERS, JobContext
from app.models import Job, JobStatus, utcnow
from app.retries import PermanentJobError, RetryPolicy, should_retry

logger = logging.getLogger(__name__)


def _default_worker_id(slot: int) -> str:
    return f"{socket.gethostname()}-{os.getpid()}-w{slot}"


def claim_next_job_id(session_factory: sessionmaker[Session], worker_id: str) -> str | None:
    """Atomically claim the oldest eligible queued job and mark it running.

    Uses SQLAlchemy ``UPDATE ... RETURNING`` with SQLite's serialized write lock
    or PostgreSQL ``FOR UPDATE SKIP LOCKED`` so concurrent worker processes never
    double-claim or drop a job.
    """
    now = utcnow()
    with session_factory() as db:
        dialect = db.bind.dialect.name if db.bind is not None else ""
        candidate_query = (
            select(Job.id)
            .where(Job.status == JobStatus.QUEUED.value, Job.next_run_at <= now)
            .order_by(Job.next_run_at.asc(), Job.created_at.asc())
            .limit(1)
        )
        if dialect == "postgresql":
            candidate_query = candidate_query.with_for_update(skip_locked=True)

        stmt = (
            update(Job)
            .where(Job.id == candidate_query.scalar_subquery())
            .values(
                status=JobStatus.RUNNING.value,
                worker_id=worker_id,
                attempts=Job.attempts + 1,
                started_at=func.coalesce(Job.started_at, now),
                updated_at=now,
            )
            .returning(Job.id)
        )
        row = db.execute(stmt).fetchone()
        db.commit()
        return str(row[0]) if row else None


def claim_specific_job_id(
    session_factory: sessionmaker[Session], job_id: str, worker_id: str
) -> bool:
    """Atomically claim a specific job by ID (used by Celery workers)."""
    now = utcnow()
    with session_factory() as db:
        stmt = (
            update(Job)
            .where(Job.id == job_id, Job.status == JobStatus.QUEUED.value)
            .values(
                status=JobStatus.RUNNING.value,
                worker_id=worker_id,
                attempts=Job.attempts + 1,
                started_at=func.coalesce(Job.started_at, now),
                updated_at=now,
            )
            .returning(Job.id)
        )
        row = db.execute(stmt).fetchone()
        db.commit()
        return row is not None


def _update_progress(
    session_factory: sessionmaker[Session], job_id: str, progress: int
) -> None:
    clamped = max(0, min(100, int(progress)))
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is not None and job.status == JobStatus.RUNNING.value:
            job.progress = clamped
            job.updated_at = utcnow()
            db.commit()


def execute_claimed_job(
    session_factory: sessionmaker[Session],
    job_id: str,
    *,
    outputs_dir: Path,
    retry_policy: RetryPolicy,
) -> tuple[str, float | None]:
    """Run an already-claimed job, updating status, progress, result, or retry schedule.

    Returns ``(final_status, retry_delay_seconds)``.
    """
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is None:
            return "missing", None
        job_type = job.type
        attempt = job.attempts
        max_attempts = job.max_attempts
        input_ref = job.input_ref
        payload = json.loads(job.payload_json) if job.payload_json else {}

    handler = JOB_HANDLERS.get(job_type)
    if handler is None:
        _mark_failed(session_factory, job_id, f"Unknown job type: {job_type}")
        return JobStatus.FAILED.value, None

    ctx = JobContext(
        job_id=job_id,
        job_type=job_type,
        attempt=attempt,
        max_attempts=max_attempts,
        input_ref=input_ref,
        payload=payload,
        outputs_dir=outputs_dir,
        report_progress=lambda pct: _update_progress(session_factory, job_id, pct),
    )

    try:
        result_ref = handler(ctx)
    except Exception as exc:
        if should_retry(exc, attempt, max_attempts):
            delay = retry_policy.compute_delay(attempt)
            next_run = retry_policy.next_retry_at(attempt)
            _schedule_retry(session_factory, job_id, str(exc), next_run)
            logger.warning(
                "Job %s (%s) transient failure on attempt %d/%d; retrying in %.3fs: %s",
                job_id,
                job_type,
                attempt,
                max_attempts,
                delay,
                exc,
            )
            return JobStatus.QUEUED.value, delay

        prefix = "" if isinstance(exc, PermanentJobError) else f"{type(exc).__name__}: "
        _mark_failed(session_factory, job_id, f"{prefix}{exc}")
        logger.error(
            "Job %s (%s) failed permanently on attempt %d/%d: %s",
            job_id,
            job_type,
            attempt,
            max_attempts,
            exc,
        )
        return JobStatus.FAILED.value, None

    _mark_succeeded(session_factory, job_id, result_ref)
    logger.info("Job %s (%s) succeeded on attempt %d/%d", job_id, job_type, attempt, max_attempts)
    return JobStatus.SUCCEEDED.value, None


def _schedule_retry(
    session_factory: sessionmaker[Session],
    job_id: str,
    error_message: str,
    next_run_at: datetime,
) -> None:
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is None:
            return
        job.status = JobStatus.QUEUED.value
        job.worker_id = None
        job.error = error_message[:2000]
        job.next_run_at = next_run_at
        job.updated_at = utcnow()
        db.commit()


def _mark_succeeded(session_factory: sessionmaker[Session], job_id: str, result_ref: str) -> None:
    now = utcnow()
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is None:
            return
        job.status = JobStatus.SUCCEEDED.value
        job.progress = 100
        job.result_ref = result_ref
        job.error = None
        job.finished_at = now
        job.updated_at = now
        db.commit()


def _mark_failed(session_factory: sessionmaker[Session], job_id: str, error_message: str) -> None:
    now = utcnow()
    with session_factory() as db:
        job = db.get(Job, job_id)
        if job is None:
            return
        job.status = JobStatus.FAILED.value
        job.error = error_message[:2000]
        job.finished_at = now
        job.updated_at = now
        db.commit()


class QueueBackend(ABC):
    name: str

    @abstractmethod
    def enqueue(self, job_id: str) -> None:
        """Notify the queue that a persisted job is ready to execute."""


class LocalSQLiteQueueBackend(QueueBackend):
    """Queue backend backed by the jobs table itself.

    Enqueueing is a no-op because the API commits the row as ``queued`` before
    returning 202 Accepted, avoiding dual-write inconsistency with local workers.
    """

    name = "local"

    def enqueue(self, job_id: str) -> None:
        return None


class CeleryQueueBackend(QueueBackend):
    """Production queue backend dispatching jobs to Redis/Celery workers."""

    name = "celery"

    def enqueue(self, job_id: str) -> None:
        from app.tasks import process_job_task

        process_job_task.delay(job_id)


def build_queue_backend(settings: Settings) -> QueueBackend:
    if settings.queue_backend == "celery":
        return CeleryQueueBackend()
    if settings.queue_backend == "local":
        return LocalSQLiteQueueBackend()
    raise ValueError(f"Unsupported QUEUE_BACKEND: {settings.queue_backend}")


def _worker_loop(
    session_factory: sessionmaker[Session],
    *,
    worker_id: str,
    outputs_dir: Path,
    retry_policy: RetryPolicy,
    poll_interval: float,
    stop_event,
) -> int:
    processed = 0
    while not stop_event.is_set():
        job_id = claim_next_job_id(session_factory, worker_id)
        if job_id is None:
            time.sleep(poll_interval)
            continue
        execute_claimed_job(
            session_factory,
            job_id,
            outputs_dir=outputs_dir,
            retry_policy=retry_policy,
        )
        processed += 1
    return processed


def _process_worker_entry(
    slot: int,
    database_url: str,
    outputs_dir_str: str,
    retry_base_delay: float,
    retry_max_delay: float,
    poll_interval: float,
    stop_event,
) -> None:
    # Ignore SIGINT in child processes; parent coordinates clean shutdown.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    engine = create_db_engine(database_url)
    init_db(engine)
    session_factory = create_session_factory(engine)
    retry_policy = RetryPolicy(
        base_delay_seconds=retry_base_delay,
        max_delay_seconds=retry_max_delay,
    )
    worker_id = _default_worker_id(slot)
    try:
        _worker_loop(
            session_factory,
            worker_id=worker_id,
            outputs_dir=Path(outputs_dir_str),
            retry_policy=retry_policy,
            poll_interval=poll_interval,
            stop_event=stop_event,
        )
    finally:
        engine.dispose()


@dataclass
class LocalWorkerPool:
    """Manages local worker processes or threads polling the database queue."""

    database_url: str
    outputs_dir: Path
    retry_policy: RetryPolicy
    workers: int = 1
    mode: str = "process"  # "process" or "thread"
    poll_interval: float = 0.05
    _session_factory: sessionmaker[Session] | None = None

    def __post_init__(self) -> None:
        if self.mode not in ("process", "thread"):
            raise ValueError("mode must be 'process' or 'thread'")
        if self.workers < 1:
            raise ValueError("workers must be >= 1")
        self._mp_stop = multiprocessing.Event() if self.mode == "process" else None
        self._th_stop = threading.Event() if self.mode == "thread" else None
        self._procs: list[multiprocessing.Process] = []
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        self.outputs_dir.mkdir(parents=True, exist_ok=True)
        if self.mode == "process":
            assert self._mp_stop is not None
            self._mp_stop.clear()
            for slot in range(1, self.workers + 1):
                proc = multiprocessing.Process(
                    target=_process_worker_entry,
                    args=(
                        slot,
                        self.database_url,
                        str(self.outputs_dir),
                        self.retry_policy.base_delay_seconds,
                        self.retry_policy.max_delay_seconds,
                        self.poll_interval,
                        self._mp_stop,
                    ),
                    name=f"job-worker-{slot}",
                    daemon=True,
                )
                proc.start()
                self._procs.append(proc)
        else:
            assert self._th_stop is not None
            if self._session_factory is None:
                engine = create_db_engine(self.database_url)
                init_db(engine)
                self._session_factory = create_session_factory(engine)
            self._th_stop.clear()
            for slot in range(1, self.workers + 1):
                t = threading.Thread(
                    target=_worker_loop,
                    kwargs={
                        "session_factory": self._session_factory,
                        "worker_id": _default_worker_id(slot),
                        "outputs_dir": self.outputs_dir,
                        "retry_policy": self.retry_policy,
                        "poll_interval": self.poll_interval,
                        "stop_event": self._th_stop,
                    },
                    name=f"job-worker-thread-{slot}",
                    daemon=True,
                )
                t.start()
                self._threads.append(t)

    def stop(self, timeout: float = 10.0) -> None:
        if self.mode == "process":
            if self._mp_stop is not None:
                self._mp_stop.set()
            for proc in self._procs:
                proc.join(timeout=timeout)
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=2.0)
            self._procs.clear()
        else:
            if self._th_stop is not None:
                self._th_stop.set()
            for t in self._threads:
                t.join(timeout=timeout)
            self._threads.clear()

    def is_running(self) -> bool:
        if self.mode == "process":
            return any(p.is_alive() for p in self._procs)
        return any(t.is_alive() for t in self._threads)
