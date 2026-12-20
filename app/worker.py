from __future__ import annotations

import argparse
import logging
import signal
import time

from app.config import Settings
from app.db import create_db_engine, init_db
from app.queue_backend import LocalWorkerPool
from app.retries import RetryPolicy

logger = logging.getLogger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the local background job worker pool.")
    parser.add_argument("--workers", type=int, default=None, help="Number of worker slots to run.")
    parser.add_argument(
        "--mode",
        choices=("process", "thread"),
        default="process",
        help="Execution pool type (default: process).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Polling interval in seconds when queue is idle.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = Settings.from_env()
    settings.ensure_dirs()

    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(processName)s %(name)s: %(message)s",
    )

    engine = create_db_engine(settings.database_url)
    init_db(engine)
    engine.dispose()

    workers = args.workers if args.workers is not None else settings.worker_concurrency
    poll_interval = (
        args.poll_interval
        if args.poll_interval is not None
        else settings.worker_poll_interval_seconds
    )
    retry_policy = RetryPolicy(
        base_delay_seconds=settings.retry_base_delay_seconds,
        max_delay_seconds=settings.retry_max_delay_seconds,
    )

    pool = LocalWorkerPool(
        database_url=settings.database_url,
        outputs_dir=settings.outputs_dir,
        retry_policy=retry_policy,
        workers=workers,
        mode=args.mode,
        poll_interval=poll_interval,
    )

    stop_requested = False

    def _handle_stop(signum, _frame) -> None:
        nonlocal stop_requested
        logger.info("Received signal %s; shutting down workers gracefully...", signum)
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    logger.info(
        "Starting local worker pool: workers=%d mode=%s db=%s",
        workers,
        args.mode,
        settings.database_url,
    )
    pool.start()
    try:
        while not stop_requested:
            time.sleep(0.2)
    finally:
        pool.stop(timeout=10.0)
        logger.info("Worker pool stopped.")


if __name__ == "__main__":
    main()
