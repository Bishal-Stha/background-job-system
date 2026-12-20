# background-job-system

Asynchronous background job processing API with idempotent submissions, exponential backoff retries, pluggable queue backends, and worker scaling benchmarks.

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

## API Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| `GET` | `/health` | Check API, database, and active queue backend |
| `POST` | `/jobs` | Enqueue a job immediately (`202 Accepted`, or `200 OK` replay with `Idempotency-Key`) |
| `GET` | `/jobs` | List recent jobs with optional `status` filter and `limit`/`offset` pagination |
| `GET` | `/jobs/{id}` | Poll job status, progress, attempts, timestamps, and error/result URL |
| `GET` | `/jobs/{id}/result` | Fetch result JSON once `succeeded` (`409` while running/failed) |
| `GET` | `/jobs/{id}/artifacts/{filename}` | Download generated thumbnail files |

## Job Types

- **`thumbnail`**: Resizes an uploaded image into 128px, 256px, and 512px PNG/JPEG thumbnails using Pillow and writes metadata JSON.
- **`csv_summary`**: Validates an uploaded CSV with pandas and writes row counts, duplicate counts, null counts, and numeric min/max/mean/median/std statistics.
- **`flaky_demo`**: Configurable fault-injection job used to verify transient retries with backoff and immediate permanent failures.

## Pluggable Queue Backends

- **Local (`QUEUE_BACKEND=local`)**: SQLite-backed atomic `UPDATE ... RETURNING` claiming with a multi-process or multi-thread worker pool (`python -m app.worker --workers 2`). Used for local tests and benchmarks.
- **Production (`QUEUE_BACKEND=celery`)**: Celery + Redis broker (`app/celery_app.py`, `app/tasks.py`) wired with PostgreSQL in `docker-compose.yml`. Both backends share the exact same job runner and retry logic.

## Running with Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

Services include `postgres`, `redis`, `api` (port `8000`), and `worker` (Celery with concurrency 2), each with healthchecks and a shared volume for uploaded inputs and generated outputs.

## Running Tests

```bash
pytest -v --cov=app --cov-report=term-missing
```

Tests cover happy paths for `thumbnail` and `csv_summary`, artifact downloads, `Idempotency-Key` deduplication and concurrent race handling, transient retry backoff vs. permanent failures, `404`/`409`/`422` responses, path-traversal protection, Celery task duplicate-claim skipping, and a 50-job mixed batch zero-loss check.

## Benchmark Script

```bash
python scripts/benchmark.py --jobs 50 --worker-counts 1 2
```

