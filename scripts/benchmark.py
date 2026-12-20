from __future__ import annotations

import argparse
import json
import socket
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import uvicorn

# Allow running directly via `python scripts/benchmark.py`.
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from app.config import Settings
from app.jobs import generate_sample_csv_bytes, generate_sample_image_bytes
from app.main import create_app
from app.queue_backend import LocalWorkerPool
from app.retries import RetryPolicy


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


def _wait_for_server(base_url: str, timeout: float = 10.0) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        try:
            resp = httpx.get(f"{base_url}/health", timeout=1.0)
            if resp.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"Server at {base_url} did not become ready within {timeout}s")


def run_single_benchmark(
    *,
    num_jobs: int,
    workers: int,
    image_payloads: list[bytes],
    csv_payloads: list[bytes],
    poll_interval: float = 0.01,
    timeout_seconds: float = 180.0,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"job-bench-w{workers}-") as tmp:
        tmp_path = Path(tmp)
        db_url = f"sqlite:///{tmp_path / 'bench.db'}"
        storage_dir = tmp_path / "storage"
        settings = Settings(
            queue_backend="local",
            database_url=db_url,
            storage_dir=storage_dir,
            worker_concurrency=workers,
            worker_poll_interval_seconds=poll_interval,
            retry_base_delay_seconds=0.05,
            retry_max_delay_seconds=1.0,
        )
        fastapi_app = create_app(settings)
        port = _find_free_port()
        base_url = f"http://127.0.0.1:{port}"

        config = uvicorn.Config(
            fastapi_app,
            host="127.0.0.1",
            port=port,
            log_level="error",
            access_log=False,
        )
        server = uvicorn.Server(config)
        server_thread = threading.Thread(target=server.run, daemon=True)
        server_thread.start()

        pool = LocalWorkerPool(
            database_url=db_url,
            outputs_dir=settings.outputs_dir,
            retry_policy=RetryPolicy(base_delay_seconds=0.05, max_delay_seconds=1.0),
            workers=workers,
            mode="process",
            poll_interval=poll_interval,
        )

        try:
            _wait_for_server(base_url)
            pool.start()
            # Brief pause so worker processes finish spawning and importing before timing starts.
            time.sleep(0.6)

            submit_latencies_ms: list[float] = []
            submitted_ids: list[str] = []

            overall_start = time.perf_counter()
            with httpx.Client(base_url=base_url, timeout=30.0) as client:
                for i in range(num_jobs):
                    if i % 2 == 0:
                        data = image_payloads[(i // 2) % len(image_payloads)]
                        files = {"file": (f"img_{i}.png", data, "image/png")}
                        form = {"job_type": "thumbnail"}
                    else:
                        data = csv_payloads[(i // 2) % len(csv_payloads)]
                        files = {"file": (f"data_{i}.csv", data, "text/csv")}
                        form = {"job_type": "csv_summary"}

                    t0 = time.perf_counter()
                    resp = client.post("/jobs", data=form, files=files)
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    if resp.status_code != 202:
                        raise RuntimeError(f"Unexpected status {resp.status_code}: {resp.text}")
                    submit_latencies_ms.append(elapsed_ms)
                    submitted_ids.append(resp.json()["id"])

                submit_wall_s = time.perf_counter() - overall_start

                # Poll until all jobs reach terminal state.
                terminal_states: dict[str, str] = {}
                deadline = time.perf_counter() + timeout_seconds
                while len(terminal_states) < len(submitted_ids) and time.perf_counter() < deadline:
                    offset = 0
                    seen_this_pass = 0
                    while True:
                        resp = client.get("/jobs", params={"limit": 100, "offset": offset})
                        resp.raise_for_status()
                        page = resp.json()
                        items = page["items"]
                        if not items:
                            break
                        for item in items:
                            jid = item["id"]
                            if item["status"] in ("succeeded", "failed"):
                                terminal_states[jid] = item["status"]
                        seen_this_pass += len(items)
                        if seen_this_pass >= page["total"]:
                            break
                        offset += len(items)
                    if len(terminal_states) < len(submitted_ids):
                        time.sleep(0.05)

                total_wall_s = time.perf_counter() - overall_start
        finally:
            pool.stop(timeout=10.0)
            server.should_exit = True
            server_thread.join(timeout=5.0)

    succeeded = sum(1 for st in terminal_states.values() if st == "succeeded")
    failed = sum(1 for st in terminal_states.values() if st == "failed")
    lost = num_jobs - len(terminal_states)

    return {
        "workers": workers,
        "jobs": num_jobs,
        "succeeded": succeeded,
        "failed": failed,
        "lost_jobs": lost,
        "submit_wall_s": round(submit_wall_s, 3),
        "submit_p50_ms": round(_percentile(submit_latencies_ms, 50), 2),
        "submit_p95_ms": round(_percentile(submit_latencies_ms, 95), 2),
        "submit_mean_ms": round(statistics.mean(submit_latencies_ms), 2),
        "total_wall_s": round(total_wall_s, 3),
        "jobs_per_sec": round(succeeded / total_wall_s, 2) if total_wall_s > 0 else 0.0,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark 1 vs 2 background workers on a mixed batch.")
    parser.add_argument("--jobs", type=int, default=50, help="Total mixed jobs to submit (default: 50).")
    parser.add_argument(
        "--worker-counts",
        type=int,
        nargs="+",
        default=[1, 2],
        help="Worker counts to compare (default: 1 2).",
    )
    parser.add_argument("--image-width", type=int, default=1600)
    parser.add_argument("--image-height", type=int, default=1200)
    parser.add_argument("--csv-rows", type=int, default=25_000)
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON file path for results.")
    args = parser.parse_args()

    print(
        f"Preparing synthetic payloads ({args.image_width}x{args.image_height} PNG, "
        f"{args.csv_rows:,}-row CSV)..."
    )
    image_payloads = [
        generate_sample_image_bytes(args.image_width, args.image_height, seed=s) for s in (1, 2, 3)
    ]
    csv_payloads = [generate_sample_csv_bytes(args.csv_rows, seed=s) for s in (11, 22, 33)]

    results: list[dict[str, Any]] = []
    for w in args.worker_counts:
        print(f"\nRunning benchmark with {w} worker process(es) on {args.jobs} mixed jobs...")
        res = run_single_benchmark(
            num_jobs=args.jobs,
            workers=w,
            image_payloads=image_payloads,
            csv_payloads=csv_payloads,
        )
        results.append(res)
        print(json.dumps(res, indent=2))

    baseline = results[0]["total_wall_s"] if results else 0.0
    print("\nSummary:")
    print("| Workers | Jobs | Succeeded | Lost | Submit p50 (ms) | Submit p95 (ms) | Total Wall (s) | Throughput (jobs/s) | Speedup |")
    print("|---------|------|-----------|------|-----------------|-----------------|----------------|---------------------|---------|")
    for r in results:
        speedup = (baseline / r["total_wall_s"]) if r["total_wall_s"] > 0 else 0.0
        print(
            f"| {r['workers']} | {r['jobs']} | {r['succeeded']} | {r['lost_jobs']} | "
            f"{r['submit_p50_ms']:.2f} | {r['submit_p95_ms']:.2f} | "
            f"{r['total_wall_s']:.2f} | {r['jobs_per_sec']:.2f} | {speedup:.2f}x |"
        )

    if args.output is not None:
        args.output.write_text(json.dumps(results, indent=2), encoding="utf-8")
        print(f"\nSaved results to {args.output}")


if __name__ == "__main__":
    main()
