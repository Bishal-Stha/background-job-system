# background-job-system

Asynchronous background job processing API with idempotent submissions, exponential backoff retries, pluggable queue backends, and worker scaling benchmarks.

## Job Types

- **`thumbnail`**: Resizes an uploaded image into 128px, 256px, and 512px PNG/JPEG thumbnails using Pillow and writes metadata JSON.
- **`csv_summary`**: Validates an uploaded CSV with pandas and writes row counts, duplicate counts, null counts, and numeric min/max/mean/median/std statistics.
- **`flaky_demo`**: Configurable fault-injection job used to verify transient retries with backoff and immediate permanent failures.

## Pluggable Queue Backends

- **Local (`QUEUE_BACKEND=local`)**: SQLite-backed atomic `UPDATE ... RETURNING` claiming with a multi-process or multi-thread worker pool (`python -m app.worker --workers 2`). Used for local tests and benchmarks.
- **Production (`QUEUE_BACKEND=celery`)**: Celery + Redis broker (`app/celery_app.py`, `app/tasks.py`) wired with PostgreSQL in `docker-compose.yml`. Both backends share the exact same job runner and retry logic.

## Job Lifecycle & Reliability

`queued` → `running` → `succeeded` | `failed`

- **Idempotency**: `Idempotency-Key` header prevents duplicate job creation via a unique DB constraint and `IntegrityError` replay recovery.
- **Retries**: `TransientJobError` retries with exponential backoff and jitter up to `max_attempts`. `PermanentJobError` and unexpected errors land directly in `failed`.
