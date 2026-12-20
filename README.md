# background-job-system

Asynchronous background job processing API with idempotent submissions, exponential backoff retries, pluggable queue backends, and worker scaling benchmarks.

## Job Lifecycle & Data Model

Jobs are persisted in SQLAlchemy (`jobs` table) and move through four states:

`queued` → `running` → `succeeded` | `failed`

- **Idempotency**: Submitting with an `Idempotency-Key` header returns the existing job without duplicating work, backed by a unique database constraint and conflict recovery for concurrent requests.
- **Retries**: Transient failures (`TransientJobError`) are retried up to `max_attempts` using exponential backoff with jitter (`next_run_at`). Permanent failures (`PermanentJobError`) and unexpected errors move directly to `failed` with the error recorded.
