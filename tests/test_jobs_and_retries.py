from __future__ import annotations

import json
import random

from fastapi.testclient import TestClient

from app.retries import PermanentJobError, RetryPolicy, TransientJobError, should_retry
from tests.conftest import wait_for_terminal


def test_retry_policy_exponential_backoff_and_cap() -> None:
    policy = RetryPolicy(base_delay_seconds=0.5, max_delay_seconds=1.5, jitter_ratio=0.5)
    rng = random.Random(42)

    d1 = policy.compute_delay(1, rng=rng)
    d2 = policy.compute_delay(2, rng=rng)
    d3 = policy.compute_delay(3, rng=rng)
    d10 = policy.compute_delay(10, rng=rng)

    assert 0.25 <= d1 <= 0.5
    assert 0.5 <= d2 <= 1.0
    assert 0.75 <= d3 <= 1.5
    assert 0.75 <= d10 <= 1.5  # capped at max_delay_seconds

    assert should_retry(TransientJobError("temp"), attempts=1, max_attempts=3) is True
    assert should_retry(TransientJobError("temp"), attempts=3, max_attempts=3) is False
    assert should_retry(PermanentJobError("bad"), attempts=1, max_attempts=3) is False
    assert should_retry(RuntimeError("bug"), attempts=1, max_attempts=3) is False


def test_transient_failure_retries_then_succeeds(client: TestClient, running_workers) -> None:
    resp = client.post(
        "/jobs",
        json={
            "job_type": "flaky_demo",
            "max_attempts": 3,
            "options": {"fail_times": 2, "error_message": "temporary blip", "echo": "recovered"},
        },
    )
    assert resp.status_code == 202
    job_id = resp.json()["id"]

    final = wait_for_terminal(client, job_id)
    assert final["status"] == "succeeded"
    assert final["attempts"] == 3
    assert final["error"] is None

    res = client.get(f"/jobs/{job_id}/result").json()
    assert res["succeeded_on_attempt"] == 3
    assert res["echo"] == "recovered"


def test_transient_failure_exhausts_max_attempts(client: TestClient, running_workers) -> None:
    resp = client.post(
        "/jobs",
        json={
            "job_type": "flaky_demo",
            "max_attempts": 2,
            "options": {"fail_times": 5, "error_message": "still down"},
        },
    )
    assert resp.status_code == 202
    job_id = resp.json()["id"]

    final = wait_for_terminal(client, job_id)
    assert final["status"] == "failed"
    assert final["attempts"] == 2
    assert "still down" in (final["error"] or "")

    # Result endpoint should return 409 with error details.
    res = client.get(f"/jobs/{job_id}/result")
    assert res.status_code == 409
    assert res.json()["status"] == "failed"


def test_permanent_failure_stops_immediately(client: TestClient, running_workers) -> None:
    resp = client.post(
        "/jobs",
        json={
            "job_type": "flaky_demo",
            "max_attempts": 5,
            "options": {"permanent": True, "error_message": "invalid schema"},
        },
    )
    assert resp.status_code == 202
    final = wait_for_terminal(client, resp.json()["id"])
    assert final["status"] == "failed"
    assert final["attempts"] == 1
    assert "invalid schema" in (final["error"] or "")


def test_corrupted_image_fails_permanently_without_retry(
    client: TestClient, running_workers
) -> None:
    resp = client.post(
        "/jobs",
        data={"job_type": "thumbnail", "max_attempts": "4"},
        files={"file": ("broken.png", b"not-a-valid-png-payload", "image/png")},
    )
    assert resp.status_code == 202
    final = wait_for_terminal(client, resp.json()["id"])
    assert final["status"] == "failed"
    assert final["attempts"] == 1
    assert "image" in (final["error"] or "").lower()


def test_csv_missing_required_column_fails_permanently(
    client: TestClient, running_workers
) -> None:
    resp = client.post(
        "/jobs",
        data={
            "job_type": "csv_summary",
            "max_attempts": "3",
            "options": json.dumps({"required_columns": ["id", "nonexistent_col"]}),
        },
        files={"file": ("small.csv", b"id,value\n1,10\n2,20\n", "text/csv")},
    )
    assert resp.status_code == 202
    final = wait_for_terminal(client, resp.json()["id"])
    assert final["status"] == "failed"
    assert final["attempts"] == 1
    assert "nonexistent_col" in (final["error"] or "")


def test_celery_runner_executes_and_skips_duplicate_claim(client: TestClient, app_settings, monkeypatch) -> None:
    from app import tasks

    r = client.post("/jobs", json={"job_type": "flaky_demo", "options": {"echo": "via-celery-runner"}})
    assert r.status_code == 202
    job_id = r.json()["id"]

    monkeypatch.setenv("DATABASE_URL", app_settings.database_url)
    monkeypatch.setenv("STORAGE_DIR", str(app_settings.storage_dir))
    monkeypatch.setattr(tasks, "_session_factory", client.app.state.session_factory)

    first = tasks.run_job_for_celery(job_id)
    assert first == {"job_id": job_id, "status": "succeeded"}

    second = tasks.run_job_for_celery(job_id)
    assert second == {"job_id": job_id, "status": "skipped_already_claimed"}

