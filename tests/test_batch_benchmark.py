from __future__ import annotations

import time

from fastapi.testclient import TestClient

from app.jobs import generate_sample_csv_bytes, generate_sample_image_bytes


def test_fifty_job_mixed_batch_zero_lost_jobs(client: TestClient, running_workers) -> None:
    img_bytes = generate_sample_image_bytes(width=400, height=300, seed=13)
    csv_bytes = generate_sample_csv_bytes(rows=300, seed=21)

    submitted_ids: list[str] = []
    for i in range(50):
        if i % 2 == 0:
            resp = client.post(
                "/jobs",
                data={"job_type": "thumbnail"},
                files={"file": (f"img_{i}.png", img_bytes, "image/png")},
            )
        else:
            resp = client.post(
                "/jobs",
                data={"job_type": "csv_summary"},
                files={"file": (f"data_{i}.csv", csv_bytes, "text/csv")},
            )
        assert resp.status_code == 202
        submitted_ids.append(resp.json()["id"])

    assert len(set(submitted_ids)) == 50

    deadline = time.monotonic() + 30.0
    terminal: dict[str, str] = {}
    while len(terminal) < 50 and time.monotonic() < deadline:
        page = client.get("/jobs", params={"limit": 100}).json()
        assert page["total"] == 50
        for item in page["items"]:
            if item["status"] in ("succeeded", "failed"):
                terminal[item["id"]] = item["status"]
        if len(terminal) < 50:
            time.sleep(0.05)

    assert len(terminal) == 50, f"Expected 50 completed jobs, got {len(terminal)}"
    assert all(st == "succeeded" for st in terminal.values()), terminal

    # Spot-check one thumbnail result and one csv_summary result.
    thumb_res = client.get(f"/jobs/{submitted_ids[0]}/result")
    csv_res = client.get(f"/jobs/{submitted_ids[1]}/result")
    assert thumb_res.status_code == 200
    assert len(thumb_res.json()["thumbnails"]) == 3
    assert csv_res.status_code == 200
    assert csv_res.json()["row_count"] == 300
