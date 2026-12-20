from __future__ import annotations

import time
from collections.abc import Generator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.queue_backend import LocalWorkerPool
from app.retries import RetryPolicy


@pytest.fixture()
def app_settings(tmp_path: Path) -> Settings:
    return Settings(
        queue_backend="local",
        database_url=f"sqlite:///{tmp_path / 'test_jobs.db'}",
        storage_dir=tmp_path / "storage",
        max_upload_bytes=2 * 1024 * 1024,  # 2 MB so realistic PNG uploads fit while oversized tests stay fast
        worker_concurrency=2,
        worker_poll_interval_seconds=0.01,
        default_max_attempts=3,
        retry_base_delay_seconds=0.02,
        retry_max_delay_seconds=0.1,
    )


@pytest.fixture()
def client(app_settings: Settings) -> Generator[TestClient, None, None]:
    app = create_app(app_settings)
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def running_workers(app_settings: Settings) -> Generator[LocalWorkerPool, None, None]:
    pool = LocalWorkerPool(
        database_url=app_settings.database_url,
        outputs_dir=app_settings.outputs_dir,
        retry_policy=RetryPolicy(
            base_delay_seconds=app_settings.retry_base_delay_seconds,
            max_delay_seconds=app_settings.retry_max_delay_seconds,
        ),
        workers=2,
        mode="thread",
        poll_interval=0.01,
    )
    pool.start()
    try:
        yield pool
    finally:
        pool.stop(timeout=5.0)


def wait_for_terminal(client: TestClient, job_id: str, timeout: float = 15.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(f"/jobs/{job_id}")
        assert resp.status_code == 200
        body = resp.json()
        if body["status"] in ("succeeded", "failed"):
            return body
        time.sleep(0.02)
    raise AssertionError(f"Job {job_id} did not reach terminal state within {timeout}s")
