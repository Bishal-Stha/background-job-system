from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from app.idempotency import create_job_idempotent
from app.jobs import generate_sample_csv_bytes


def test_duplicate_idempotency_key_returns_same_job_without_reenqueue(client: TestClient) -> None:
    headers = {"Idempotency-Key": "order-export-123"}
    first = client.post("/jobs", json={"job_type": "flaky_demo"}, headers=headers)
    second = client.post("/jobs", json={"job_type": "flaky_demo"}, headers=headers)

    assert first.status_code == 202
    assert first.json()["replayed"] is False

    assert second.status_code == 200
    assert second.headers.get("X-Idempotent-Replay") == "true"
    assert second.json()["replayed"] is True
    assert second.json()["id"] == first.json()["id"]

    listed = client.get("/jobs").json()
    assert listed["total"] == 1


def test_duplicate_idempotency_key_with_upload_deduplicates(
    client: TestClient, app_settings
) -> None:
    csv_bytes = generate_sample_csv_bytes(rows=50, seed=5)
    headers = {"Idempotency-Key": "csv-upload-abc"}

    r1 = client.post(
        "/jobs",
        data={"job_type": "csv_summary"},
        files={"file": ("a.csv", csv_bytes, "text/csv")},
        headers=headers,
    )
    r2 = client.post(
        "/jobs",
        data={"job_type": "csv_summary"},
        files={"file": ("a.csv", csv_bytes, "text/csv")},
        headers=headers,
    )
    assert r1.status_code == 202
    assert r2.status_code == 200
    assert r1.json()["id"] == r2.json()["id"]
    assert client.get("/jobs").json()["total"] == 1
    # Only the first upload should remain on disk.
    assert len(list(app_settings.inputs_dir.iterdir())) == 1


def test_overlong_idempotency_key_rejected(client: TestClient) -> None:
    resp = client.post(
        "/jobs",
        json={"job_type": "flaky_demo"},
        headers={"Idempotency-Key": "k" * 129},
    )
    assert resp.status_code == 422


def test_concurrent_idempotent_creation_race(client: TestClient) -> None:
    session_factory = client.app.state.session_factory

    def _create_once() -> tuple[str, bool]:
        with session_factory() as db:
            job, created = create_job_idempotent(
                db,
                job_type="flaky_demo",
                input_ref=None,
                payload={"echo": "race"},
                max_attempts=3,
                idempotency_key="concurrent-race-key",
            )
            return job.id, created

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(lambda _: _create_once(), range(8)))

    job_ids = {jid for jid, _ in outcomes}
    created_flags = [flag for _, flag in outcomes]
    assert len(job_ids) == 1
    assert sum(created_flags) == 1
