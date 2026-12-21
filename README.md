# background-job-system

Asynchronous job queue API built with FastAPI and SQLAlchemy. Clients upload work, get a `202 Accepted` response with a job ID right away, and poll for progress and results while background workers handle the heavy processing.

## Architecture

```
Client ──POST /jobs──► FastAPI API ──► Database (jobs table)
                           │                  ▲
                           │ (202 Accepted)   │ (status, progress, retries)
                           ▼                  │
                     Queue Backend ─────► Worker Pool
                  (local SQLite pool       (thumbnail, csv_summary,
                   or Redis + Celery)       flaky_demo)
```

Both queue backends call the exact same job runner and retry logic:

- **Local (`QUEUE_BACKEND=local`)**: SQLite (WAL mode) with atomic `UPDATE ... RETURNING` claiming and a multi-process/thread worker pool (`app/worker.py`). Used for local integration tests and benchmarks.
- **Docker Compose (`QUEUE_BACKEND=celery`)**: Celery + Redis broker (`app/celery_app.py`, `app/tasks.py`) paired with PostgreSQL (`FOR UPDATE SKIP LOCKED` claim query and `task_acks_late=True`).

## Job Lifecycle

```
queued ──► running ──► succeeded
   ▲          │
   └──────────┴── transient error (exponential backoff + jitter, up to max_attempts)
              └── permanent error or attempts exhausted ──► failed
```

- **Idempotency**: Passing an `Idempotency-Key` header prevents duplicate work. A unique database index and `IntegrityError` replay recovery ensure even concurrent duplicate submissions return the same job ID (`200 OK` with `X-Idempotent-Replay: true`).
- **Retries**: `TransientJobError` reschedules the job with `next_run_at` using exponential backoff with equal jitter (capped at `RETRY_MAX_DELAY_SECONDS`). `PermanentJobError` and unexpected errors stop immediately in `failed` with the error message saved.

## Job Types

- **`thumbnail`**: Resizes an uploaded image into 128px, 256px, and 512px PNG or JPEG thumbnails using Pillow and writes dimensions/file-size metadata JSON.
- **`csv_summary`**: Parses and validates an uploaded CSV with pandas, counts nulls and duplicates, and computes numeric `min`, `max`, `mean`, `median`, and `std`.
- **`flaky_demo`**: Fault-injection demo job for testing transient retry recovery and permanent failure paths.

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Checks API, database connectivity, and active queue backend |
| `POST` | `/jobs` | Submits a job (`multipart/form-data` for files, JSON for `flaky_demo`); returns `202 Accepted` |
| `GET` | `/jobs` | Lists recent jobs with optional `status` filter and `limit`/`offset` pagination |
| `GET` | `/jobs/{id}` | Returns status, progress, attempts, timestamps, and error or `result_url` |
| `GET` | `/jobs/{id}/result` | Returns result JSON once `succeeded` (`409` while queued/running/failed) |
| `GET` | `/jobs/{id}/artifacts/{filename}` | Downloads a generated thumbnail file |

Invalid job types, missing/empty/oversized uploads, unsupported file extensions, and bad options return `422`. Unknown job IDs return `404`.

## Worker Scaling Benchmark (50 Mixed Jobs)

Measured with `scripts/benchmark.py --jobs 50 --worker-counts 1 2` against a live local `uvicorn` HTTP server with 25 `thumbnail` jobs (`1600x1200` PNG → 128/256/512 PNG) and 25 `csv_summary` jobs (`25,000`-row CSV with nulls):

| Workers | Jobs | Succeeded | Lost | Submit p50 (ms) | Submit p95 (ms) | Total Wall (s) | Throughput (jobs/s) | Speedup |
|---------|------|-----------|------|-----------------|-----------------|----------------|---------------------|---------|
| 1 | 50 | 50 | 0 | 5.32 | 7.74 | 15.90 | 3.14 | 1.00x |
| 2 | 50 | 50 | 0 | 6.18 | 8.88 | 8.64 | 5.79 | 1.84x |

Both runs completed all 50 jobs with zero failures and zero lost jobs, and async `POST /jobs` stayed under 9 ms at p95.

> **Note on execution backend**: Local tests and the benchmark above ran on the built-in SQLite (WAL) + multi-process worker pool because `redis-server` was not installed natively on the development machine. `docker-compose.yml` wires the full Celery + Redis + PostgreSQL stack and passes `docker compose config --quiet`, though the Compose images were not pulled/executed locally during development.

## Quick Start

### Local mode (no Redis/Postgres needed)

```bash
pip install -r requirements.txt
export QUEUE_BACKEND=local
export DATABASE_URL=sqlite:///./data/jobs.db

# Terminal 1: API
uvicorn app.main:app --reload

# Terminal 2: Worker pool
python -m app.worker --workers 2
```

### Submit a job

```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Idempotency-Key: thumb-001" \
  -F "job_type=thumbnail" \
  -F "file=@sample.png"
```

### Docker Compose (Celery + Redis + PostgreSQL)

```bash
cp .env.example .env
docker compose up --build
```

Services: `postgres`, `redis`, `api` (port `8000`), and `worker` (Celery concurrency 2), all with healthchecks and a shared volume for uploaded inputs and generated outputs.

## Deploy to Render or Railway

- **Render (`render.yaml`)**: Connect the repository as a Render Blueprint to provision the FastAPI web service (`uvicorn app.main:app --host 0.0.0.0 --port $PORT`, healthcheck `/health`), Celery worker (`celery -A app.celery_app.celery_app worker --loglevel=info`), managed PostgreSQL, and Render Key Value (Redis) wired via `DATABASE_URL`, `CELERY_BROKER_URL`, and `CELERY_RESULT_BACKEND`.
- **Railway (`railway.toml`)**: Deploy from the repository using the included `Dockerfile`, starting the API with `uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}` and healthcheck `/health`. Attach Railway PostgreSQL and Redis services (plus a separate worker service running `celery -A app.celery_app.celery_app worker --loglevel=info` if using `QUEUE_BACKEND=celery`).

## Tests & Benchmark

```bash
pytest -v --cov=app --cov-report=term-missing
python scripts/benchmark.py --jobs 50 --worker-counts 1 2
```

## Current Limitations

- Uploaded inputs and generated artifacts are stored on local disk (or a shared Docker volume). Multi-host deployments would swap this for object storage such as S3/GCS.
- There is no dead-letter queue replay endpoint or stale-worker lease reaper yet if a worker process is killed mid-job with `SIGKILL`.
- No authentication or per-tenant rate limiting is included.
