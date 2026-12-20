from __future__ import annotations

import io
import json

from fastapi.testclient import TestClient
from PIL import Image

from app.jobs import generate_sample_csv_bytes, generate_sample_image_bytes
from tests.conftest import wait_for_terminal


def test_health_endpoint(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body == {"status": "ok", "queue_backend": "local", "database": "ok"}


def test_thumbnail_happy_path_and_artifact_download(
    client: TestClient, running_workers
) -> None:
    img_bytes = generate_sample_image_bytes(width=800, height=600, seed=7)
    submit = client.post(
        "/jobs",
        data={"job_type": "thumbnail", "options": json.dumps({"format": "PNG"})},
        files={"file": ("sample.png", img_bytes, "image/png")},
    )
    assert submit.status_code == 202
    created = submit.json()
    assert created["status"] == "queued"
    assert created["type"] == "thumbnail"
    assert created["replayed"] is False

    final = wait_for_terminal(client, created["id"])
    assert final["status"] == "succeeded"
    assert final["progress"] == 100
    assert final["attempts"] == 1
    assert final["result_url"] == f"/jobs/{created['id']}/result"
    assert final["started_at"] is not None
    assert final["finished_at"] is not None

    result_resp = client.get(final["result_url"])
    assert result_resp.status_code == 200
    result = result_resp.json()
    assert result["source"]["width"] == 800
    assert result["source"]["height"] == 600
    assert [t["max_dimension"] for t in result["thumbnails"]] == [128, 256, 512]

    for thumb in result["thumbnails"]:
        dl = client.get(thumb["url"])
        assert dl.status_code == 200
        with Image.open(io.BytesIO(dl.content)) as im:
            assert max(im.size) == thumb["max_dimension"]
            assert im.width == thumb["width"]
            assert im.height == thumb["height"]


def test_csv_summary_happy_path(client: TestClient, running_workers) -> None:
    csv_bytes = generate_sample_csv_bytes(rows=500, seed=99)
    submit = client.post(
        "/jobs",
        data={"job_type": "csv_summary"},
        files={"file": ("metrics.csv", csv_bytes, "text/csv")},
    )
    assert submit.status_code == 202
    job_id = submit.json()["id"]

    final = wait_for_terminal(client, job_id)
    assert final["status"] == "succeeded"
    assert final["progress"] == 100

    res = client.get(f"/jobs/{job_id}/result")
    assert res.status_code == 200
    data = res.json()
    assert data["row_count"] == 500
    assert data["column_count"] == 5
    assert "amount" in data["numeric_stats"]
    stats = data["numeric_stats"]["amount"]
    assert stats["min"] <= stats["median"] <= stats["max"]
    assert data["total_nulls"] == sum(data["null_counts"].values())


def test_list_jobs_filtering_and_pagination(client: TestClient, running_workers) -> None:
    ids = []
    for i in range(3):
        r = client.post("/jobs", json={"job_type": "flaky_demo", "options": {"echo": f"job-{i}"}})
        assert r.status_code == 202
        ids.append(r.json()["id"])

    for jid in ids:
        assert wait_for_terminal(client, jid)["status"] == "succeeded"

    r_fail = client.post("/jobs", json={"job_type": "flaky_demo", "options": {"permanent": True}})
    assert r_fail.status_code == 202
    assert wait_for_terminal(client, r_fail.json()["id"])["status"] == "failed"

    all_jobs = client.get("/jobs", params={"limit": 2, "offset": 0})
    assert all_jobs.status_code == 200
    assert all_jobs.json()["total"] == 4
    assert len(all_jobs.json()["items"]) == 2

    only_failed = client.get("/jobs", params={"status": "failed"})
    assert only_failed.status_code == 200
    assert only_failed.json()["total"] == 1
    assert only_failed.json()["items"][0]["status"] == "failed"

    bad_status = client.get("/jobs", params={"status": "bogus"})
    assert bad_status.status_code == 422


def test_unknown_job_returns_404(client: TestClient) -> None:
    assert client.get("/jobs/does-not-exist").status_code == 404
    assert client.get("/jobs/does-not-exist/result").status_code == 404
    assert client.get("/jobs/does-not-exist/artifacts/thumb_128.png").status_code == 404


def test_result_not_ready_returns_409(client: TestClient) -> None:
    # No workers running in this test, so job stays queued.
    r = client.post("/jobs", json={"job_type": "flaky_demo"})
    assert r.status_code == 202
    job_id = r.json()["id"]

    res = client.get(f"/jobs/{job_id}/result")
    assert res.status_code == 409
    assert res.json()["status"] == "queued"


def test_artifact_path_traversal_rejected(client: TestClient, running_workers) -> None:
    r = client.post("/jobs", json={"job_type": "flaky_demo"})
    job_id = r.json()["id"]
    wait_for_terminal(client, job_id)
    bad = client.get(f"/jobs/{job_id}/artifacts/..%5Cresult.json")
    assert bad.status_code in (400, 404)


def test_validation_errors_return_422(client: TestClient, app_settings) -> None:
    # Unknown job type (JSON)
    assert client.post("/jobs", json={"job_type": "video_transcode"}).status_code == 422

    # Unknown job type (multipart)
    assert (
        client.post(
            "/jobs",
            data={"job_type": "unknown"},
            files={"file": ("a.txt", b"hello", "text/plain")},
        ).status_code
        == 422
    )

    # Thumbnail submitted as JSON instead of file upload
    assert client.post("/jobs", json={"job_type": "thumbnail"}).status_code == 422

    # Missing file on multipart
    assert client.post("/jobs", data={"job_type": "csv_summary"}).status_code == 422

    # Wrong extension
    assert (
        client.post(
            "/jobs",
            data={"job_type": "thumbnail"},
            files={"file": ("notes.txt", b"not an image", "text/plain")},
        ).status_code
        == 422
    )

    # Empty file
    assert (
        client.post(
            "/jobs",
            data={"job_type": "csv_summary"},
            files={"file": ("empty.csv", b"", "text/csv")},
        ).status_code
        == 422
    )

    # Oversized upload
    too_big = b"a" * (app_settings.max_upload_bytes + 10)
    assert (
        client.post(
            "/jobs",
            data={"job_type": "csv_summary"},
            files={"file": ("big.csv", too_big, "text/csv")},
        ).status_code
        == 422
    )

    # Invalid options JSON
    assert (
        client.post(
            "/jobs",
            data={"job_type": "flaky_demo", "options": "{not-json"},
            files={"file": ("x.bin", b"123", "application/octet-stream")},
        ).status_code
        == 422
    )

    # Invalid max_attempts
    assert (
        client.post("/jobs", json={"job_type": "flaky_demo", "max_attempts": 99}).status_code == 422
    )
