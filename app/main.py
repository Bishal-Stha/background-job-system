from __future__ import annotations

import json
import logging
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import FileResponse, JSONResponse
from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from app.config import Settings
from app.db import create_db_engine, create_session_factory, init_db
from app.idempotency import (
    compute_request_hash,
    create_job_idempotent,
    find_job_by_idempotency_key,
    normalize_idempotency_key,
)
from app.jobs import SUPPORTED_JOB_TYPES, validate_upload_extension
from app.models import Job, JobStatus
from app.queue_backend import QueueBackend, build_queue_backend
from app.schemas import HealthResponse, JobJsonRequest, JobListResponse, JobRead

logger = logging.getLogger(__name__)


def _parse_max_attempts(raw: Any, default: int) -> int:
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="max_attempts must be an integer between 1 and 10.",
        ) from exc
    if not 1 <= value <= 10:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="max_attempts must be between 1 and 10.",
        )
    return value


def _parse_options_json(raw: Any) -> dict[str, Any]:
    if raw is None or raw == "":
        return {}
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="options must be a JSON object.",
        )
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"options is not valid JSON: {exc.msg}",
        ) from exc
    if not isinstance(parsed, dict):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="options must be a JSON object.",
        )
    return parsed


def create_app(
    settings: Settings | None = None,
    *,
    queue_backend: QueueBackend | None = None,
) -> FastAPI:
    app_settings = settings or Settings.from_env()
    app_settings.ensure_dirs()

    engine = create_db_engine(app_settings.database_url)
    init_db(engine)
    session_factory = create_session_factory(engine)
    backend = queue_backend or build_queue_backend(app_settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        app_settings.ensure_dirs()
        init_db(engine)
        yield
        engine.dispose()

    application = FastAPI(
        title="Background Job System API",
        version="0.1.0",
        description="Asynchronous job queue API with idempotency, retries, and pluggable workers.",
        lifespan=lifespan,
    )
    application.state.settings = app_settings
    application.state.engine = engine
    application.state.session_factory = session_factory
    application.state.queue_backend = backend

    def get_db():
        db = session_factory()
        try:
            yield db
        finally:
            db.close()

    @application.get("/health", response_model=HealthResponse, tags=["system"])
    def health(db: Session = Depends(get_db)) -> HealthResponse:
        db.execute(text("SELECT 1"))
        return HealthResponse(
            status="ok",
            queue_backend=backend.name,
            database="ok",
        )

    @application.post("/jobs", response_model=JobRead, status_code=status.HTTP_202_ACCEPTED, tags=["jobs"])
    async def submit_job(
        request: Request,
        response: Response,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        db: Session = Depends(get_db),
    ) -> JobRead:
        try:
            normalized_key = normalize_idempotency_key(idempotency_key)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
            ) from exc

        if normalized_key is not None:
            existing = find_job_by_idempotency_key(db, normalized_key)
            if existing is not None:
                response.status_code = status.HTTP_200_OK
                response.headers["X-Idempotent-Replay"] = "true"
                return JobRead.from_orm_job(existing, replayed=True)

        content_type = request.headers.get("content-type", "").lower()
        file_bytes: bytes | None = None
        original_filename: str | None = None
        saved_input_path: Path | None = None

        if "multipart/form-data" in content_type:
            form = await request.form()
            job_type = str(form.get("job_type", "")).strip()
            max_attempts = _parse_max_attempts(
                form.get("max_attempts"), app_settings.default_max_attempts
            )
            options = _parse_options_json(form.get("options"))
            upload = form.get("file")

            if job_type not in SUPPORTED_JOB_TYPES:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Unsupported job_type '{job_type}'. Allowed: {list(SUPPORTED_JOB_TYPES)}",
                )

            if upload is not None and hasattr(upload, "read"):
                original_filename = Path(upload.filename or "upload").name
                try:
                    ext = validate_upload_extension(job_type, original_filename)
                except ValueError as exc:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
                    ) from exc

                # Read at most max_upload_bytes + 1 to reject oversized payloads early.
                raw = await upload.read(app_settings.max_upload_bytes + 1)
                if len(raw) == 0:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail="Uploaded file is empty.",
                    )
                if len(raw) > app_settings.max_upload_bytes:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail=(
                            f"Uploaded file exceeds maximum allowed size of "
                            f"{app_settings.max_upload_bytes} bytes."
                        ),
                    )
                file_bytes = raw
                app_settings.inputs_dir.mkdir(parents=True, exist_ok=True)
                saved_input_path = app_settings.inputs_dir / f"{uuid.uuid4()}{ext}"
                saved_input_path.write_bytes(file_bytes)
                options["original_filename"] = original_filename
            elif job_type in ("thumbnail", "csv_summary"):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"job_type '{job_type}' requires an uploaded file.",
                )
        else:
            try:
                body = await request.json()
                parsed = JobJsonRequest.model_validate(body)
            except (json.JSONDecodeError, ValidationError) as exc:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Invalid request body: {exc}",
                ) from exc

            job_type = parsed.job_type.strip()
            if job_type not in SUPPORTED_JOB_TYPES:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Unsupported job_type '{job_type}'. Allowed: {list(SUPPORTED_JOB_TYPES)}",
                )
            if job_type in ("thumbnail", "csv_summary"):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"job_type '{job_type}' must be submitted as multipart/form-data with a file.",
                )
            max_attempts = parsed.max_attempts or app_settings.default_max_attempts
            options = dict(parsed.options)

        req_hash = compute_request_hash(job_type, options, file_bytes)
        job, created = create_job_idempotent(
            db,
            job_type=job_type,
            input_ref=str(saved_input_path) if saved_input_path is not None else None,
            payload=options,
            max_attempts=max_attempts,
            idempotency_key=normalized_key,
            request_hash=req_hash,
        )

        if not created:
            if saved_input_path is not None and saved_input_path.exists():
                saved_input_path.unlink(missing_ok=True)
            response.status_code = status.HTTP_200_OK
            response.headers["X-Idempotent-Replay"] = "true"
            return JobRead.from_orm_job(job, replayed=True)

        try:
            backend.enqueue(job.id)
        except Exception as exc:
            logger.exception("Failed to enqueue job %s on backend %s", job.id, backend.name)
            job.status = JobStatus.FAILED.value
            job.error = f"Enqueue failed: {exc}"
            db.commit()
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Failed to enqueue job onto worker backend.",
            ) from exc

        response.status_code = status.HTTP_202_ACCEPTED
        return JobRead.from_orm_job(job, replayed=False)

    @application.get("/jobs", response_model=JobListResponse, tags=["jobs"])
    def list_jobs(
        job_status: str | None = Query(default=None, alias="status"),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        db: Session = Depends(get_db),
    ) -> JobListResponse:
        filters = []
        if job_status is not None:
            valid_statuses = {s.value for s in JobStatus}
            if job_status not in valid_statuses:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Invalid status '{job_status}'. Allowed: {sorted(valid_statuses)}",
                )
            filters.append(Job.status == job_status)

        total_stmt = select(func.count()).select_from(Job).where(*filters)
        total = int(db.execute(total_stmt).scalar_one())

        items_stmt = (
            select(Job)
            .where(*filters)
            .order_by(Job.created_at.desc())
            .offset(offset)
            .limit(limit)
        )
        rows = db.execute(items_stmt).scalars().all()
        return JobListResponse(
            items=[JobRead.from_orm_job(row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @application.get("/jobs/{job_id}", response_model=JobRead, tags=["jobs"])
    def get_job(job_id: str, db: Session = Depends(get_db)) -> JobRead:
        job = db.get(Job, job_id)
        if job is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found.")
        return JobRead.from_orm_job(job)

    @application.get("/jobs/{job_id}/result", tags=["jobs"])
    def get_job_result(job_id: str, db: Session = Depends(get_db)) -> JSONResponse:
        job = db.get(Job, job_id)
        if job is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found.")
        if job.status != JobStatus.SUCCEEDED.value:
            return JSONResponse(
                status_code=status.HTTP_409_CONFLICT,
                content={
                    "id": job.id,
                    "status": job.status,
                    "error": job.error,
                    "detail": f"Job result is not available while status is '{job.status}'.",
                },
            )
        if not job.result_ref:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Job result file reference is missing."
            )
        result_path = Path(job.result_ref)
        if not result_path.is_file():
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="Job result file not found on disk."
            )
        return JSONResponse(content=json.loads(result_path.read_text(encoding="utf-8")))

    @application.get("/jobs/{job_id}/artifacts/{filename}", tags=["jobs"])
    def download_artifact(job_id: str, filename: str, db: Session = Depends(get_db)) -> FileResponse:
        job = db.get(Job, job_id)
        if job is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found.")
        if "/" in filename or "\\" in filename or ".." in filename:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid filename.")

        job_dir = (app_settings.outputs_dir / job_id).resolve()
        artifact_path = (job_dir / filename).resolve()
        if artifact_path.parent != job_dir or not artifact_path.is_file():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Artifact not found.")
        return FileResponse(path=artifact_path, filename=artifact_path.name)

    return application


app = create_app()
