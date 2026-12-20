from __future__ import annotations

from app.config import Settings

settings = Settings.from_env()

try:
    from celery import Celery
except ImportError as exc:  # pragma: no cover - celery is installed in Docker/prod
    celery_app = None
    _CELERY_IMPORT_ERROR = exc
else:
    _CELERY_IMPORT_ERROR = None
    celery_app = Celery(
        "background_job_system",
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
        include=["app.tasks"],
    )
    celery_app.conf.update(
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        task_acks_late=True,
        worker_prefetch_multiplier=1,
        task_track_started=True,
        broker_connection_retry_on_startup=True,
        timezone="UTC",
        enable_utc=True,
    )


def require_celery_app():
    if celery_app is None:
        raise RuntimeError(
            "Celery is not installed in this environment. Install requirements-prod.txt "
            "or run with QUEUE_BACKEND=local."
        ) from _CELERY_IMPORT_ERROR
    return celery_app
