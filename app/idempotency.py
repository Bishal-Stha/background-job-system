from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Job, JobStatus, utcnow


def normalize_idempotency_key(raw_key: str | None) -> str | None:
    if raw_key is None:
        return None
    key = raw_key.strip()
    if not key:
        return None
    if len(key) > 128:
        raise ValueError("Idempotency-Key must be at most 128 characters.")
    return key


def compute_request_hash(job_type: str, payload: dict[str, Any] | None, file_bytes: bytes | None = None) -> str:
    hasher = hashlib.sha256()
    hasher.update(job_type.encode("utf-8"))
    hasher.update(b"\x00")
    canonical_payload = json.dumps(payload or {}, sort_keys=True, separators=(",", ":"))
    hasher.update(canonical_payload.encode("utf-8"))
    if file_bytes is not None:
        hasher.update(b"\x00")
        hasher.update(file_bytes)
    return hasher.hexdigest()


def find_job_by_idempotency_key(db: Session, idempotency_key: str) -> Job | None:
    stmt = select(Job).where(Job.idempotency_key == idempotency_key)
    return db.execute(stmt).scalar_one_or_none()


def create_job_idempotent(
    db: Session,
    *,
    job_type: str,
    input_ref: str | None,
    payload: dict[str, Any] | None,
    max_attempts: int,
    idempotency_key: str | None,
    request_hash: str | None = None,
) -> tuple[Job, bool]:
    """Create a queued job or return the existing one for the same idempotency key.

    Returns ``(job, created)`` where ``created`` is ``False`` on idempotent replay.
    Handles concurrent duplicate submissions via the unique index + IntegrityError catch.
    """
    normalized_key = normalize_idempotency_key(idempotency_key)
    if normalized_key is not None:
        existing = find_job_by_idempotency_key(db, normalized_key)
        if existing is not None:
            return existing, False

    now = utcnow()
    job = Job(
        type=job_type,
        status=JobStatus.QUEUED.value,
        idempotency_key=normalized_key,
        request_hash=request_hash,
        progress=0,
        input_ref=input_ref,
        payload_json=json.dumps(payload or {}, sort_keys=True),
        attempts=0,
        max_attempts=max_attempts,
        next_run_at=now,
        created_at=now,
        updated_at=now,
    )
    db.add(job)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        if normalized_key is not None:
            existing = find_job_by_idempotency_key(db, normalized_key)
            if existing is not None:
                return existing, False
        raise
    db.refresh(job)
    return job, True
