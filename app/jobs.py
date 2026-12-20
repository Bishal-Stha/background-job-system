from __future__ import annotations

import io
import json
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from PIL import Image, UnidentifiedImageError

from app.retries import PermanentJobError, TransientJobError

SUPPORTED_JOB_TYPES = ("thumbnail", "csv_summary", "flaky_demo")
ALLOWED_IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp", ".bmp"}
ALLOWED_CSV_EXTENSIONS = {".csv"}
DEFAULT_THUMBNAIL_SIZES = (128, 256, 512)

ProgressCallback = Callable[[int], None]


@dataclass(frozen=True)
class JobContext:
    job_id: str
    job_type: str
    attempt: int
    max_attempts: int
    input_ref: str | None
    payload: dict[str, Any]
    outputs_dir: Path
    report_progress: ProgressCallback

    @property
    def job_output_dir(self) -> Path:
        target = self.outputs_dir / self.job_id
        target.mkdir(parents=True, exist_ok=True)
        return target


def _safe_float(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    if math.isnan(f) or math.isinf(f):
        return None
    return round(f, 6)


def _write_result_json(ctx: JobContext, data: dict[str, Any]) -> str:
    result_path = ctx.job_output_dir / "result.json"
    result_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return str(result_path)


def handle_thumbnail(ctx: JobContext) -> str:
    if not ctx.input_ref:
        raise PermanentJobError("thumbnail job requires an input image file.")
    input_path = Path(ctx.input_ref)
    if not input_path.is_file():
        raise PermanentJobError(f"Input image not found: {input_path.name}")

    sizes_raw = ctx.payload.get("sizes") or list(DEFAULT_THUMBNAIL_SIZES)
    if not isinstance(sizes_raw, list) or not all(
        isinstance(s, int) and 16 <= s <= 2048 for s in sizes_raw
    ):
        raise PermanentJobError("thumbnail 'sizes' must be a list of integers between 16 and 2048.")
    sizes = sorted(set(sizes_raw))

    output_format = str(ctx.payload.get("format", "PNG")).upper()
    if output_format not in {"PNG", "JPEG"}:
        raise PermanentJobError("thumbnail 'format' must be 'PNG' or 'JPEG'.")
    ext = "png" if output_format == "PNG" else "jpg"

    ctx.report_progress(10)
    try:
        with Image.open(input_path) as img:
            img.load()
            original_width, original_height = img.size
            original_format = img.format
            original_mode = img.mode
            base_img = img.convert("RGB") if output_format == "JPEG" and img.mode not in ("RGB", "L") else img.copy()
    except (UnidentifiedImageError, OSError) as exc:
        raise PermanentJobError(f"Invalid or unreadable image file: {exc}") from exc

    original_size_bytes = input_path.stat().st_size
    thumbnails: list[dict[str, Any]] = []
    total = len(sizes)

    for idx, max_dim in enumerate(sizes, start=1):
        thumb = base_img.copy()
        thumb.thumbnail((max_dim, max_dim), Image.Resampling.LANCZOS)
        filename = f"thumb_{max_dim}.{ext}"
        out_path = ctx.job_output_dir / filename

        save_kwargs: dict[str, Any] = {}
        if output_format == "JPEG":
            save_kwargs["quality"] = 85
            save_kwargs["optimize"] = True
        else:
            save_kwargs["optimize"] = True

        thumb.save(out_path, format=output_format, **save_kwargs)
        thumbnails.append(
            {
                "max_dimension": max_dim,
                "filename": filename,
                "width": thumb.width,
                "height": thumb.height,
                "format": output_format,
                "size_bytes": out_path.stat().st_size,
                "url": f"/jobs/{ctx.job_id}/artifacts/{filename}",
            }
        )
        progress = 10 + int((idx / total) * 80)
        ctx.report_progress(progress)

    result = {
        "job_id": ctx.job_id,
        "type": "thumbnail",
        "source": {
            "filename": ctx.payload.get("original_filename", input_path.name),
            "width": original_width,
            "height": original_height,
            "format": original_format,
            "mode": original_mode,
            "size_bytes": original_size_bytes,
        },
        "thumbnails": thumbnails,
    }
    return _write_result_json(ctx, result)


def handle_csv_summary(ctx: JobContext) -> str:
    if not ctx.input_ref:
        raise PermanentJobError("csv_summary job requires an input CSV file.")
    input_path = Path(ctx.input_ref)
    if not input_path.is_file():
        raise PermanentJobError(f"Input CSV not found: {input_path.name}")

    ctx.report_progress(15)
    try:
        df = pd.read_csv(input_path)
    except Exception as exc:
        raise PermanentJobError(f"Failed to parse CSV file: {exc}") from exc

    if df.shape[1] == 0:
        raise PermanentJobError("CSV file contains no columns.")

    required_columns = ctx.payload.get("required_columns")
    if required_columns:
        missing = [c for c in required_columns if c not in df.columns]
        if missing:
            raise PermanentJobError(f"CSV is missing required columns: {missing}")

    ctx.report_progress(50)
    null_counts = {str(col): int(count) for col, count in df.isna().sum().to_dict().items()}
    dtypes = {str(col): str(dtype) for col, dtype in df.dtypes.to_dict().items()}

    numeric_stats: dict[str, dict[str, float | int | None]] = {}
    numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    for col in numeric_cols:
        series = df[col].dropna()
        if series.empty:
            numeric_stats[str(col)] = {
                "count": 0,
                "min": None,
                "max": None,
                "mean": None,
                "median": None,
                "std": None,
            }
        else:
            numeric_stats[str(col)] = {
                "count": int(series.count()),
                "min": _safe_float(series.min()),
                "max": _safe_float(series.max()),
                "mean": _safe_float(series.mean()),
                "median": _safe_float(series.median()),
                "std": _safe_float(series.std()) if len(series) > 1 else 0.0,
            }

    ctx.report_progress(85)
    result = {
        "job_id": ctx.job_id,
        "type": "csv_summary",
        "source": {
            "filename": ctx.payload.get("original_filename", input_path.name),
            "size_bytes": input_path.stat().st_size,
        },
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns": [str(c) for c in df.columns.tolist()],
        "dtypes": dtypes,
        "duplicate_rows": int(df.duplicated().sum()),
        "null_counts": null_counts,
        "total_nulls": int(sum(null_counts.values())),
        "numeric_stats": numeric_stats,
    }
    return _write_result_json(ctx, result)


def handle_flaky_demo(ctx: JobContext) -> str:
    """Testable job handler that simulates transient retries or permanent failure."""
    sleep_seconds = float(ctx.payload.get("sleep_seconds", 0.0))
    if sleep_seconds > 0:
        time.sleep(min(sleep_seconds, 2.0))

    ctx.report_progress(40)
    message = str(ctx.payload.get("error_message", "Simulated job failure"))
    if ctx.payload.get("permanent", False):
        raise PermanentJobError(f"Permanent fault: {message}")

    fail_times = int(ctx.payload.get("fail_times", 0))
    if ctx.attempt <= fail_times:
        raise TransientJobError(
            f"Transient fault on attempt {ctx.attempt}/{fail_times}: {message}"
        )

    result = {
        "job_id": ctx.job_id,
        "type": "flaky_demo",
        "succeeded_on_attempt": ctx.attempt,
        "fail_times_configured": fail_times,
        "echo": ctx.payload.get("echo", "ok"),
    }
    return _write_result_json(ctx, result)


JOB_HANDLERS: dict[str, Callable[[JobContext], str]] = {
    "thumbnail": handle_thumbnail,
    "csv_summary": handle_csv_summary,
    "flaky_demo": handle_flaky_demo,
}


def validate_upload_extension(job_type: str, filename: str | None) -> str:
    ext = Path(filename or "").suffix.lower()
    if job_type == "thumbnail":
        if ext not in ALLOWED_IMAGE_EXTENSIONS:
            raise ValueError(
                f"Unsupported image extension '{ext}'. Allowed: {sorted(ALLOWED_IMAGE_EXTENSIONS)}"
            )
        return ext
    if job_type == "csv_summary":
        if ext not in ALLOWED_CSV_EXTENSIONS:
            raise ValueError(
                f"Unsupported CSV extension '{ext}'. Allowed: {sorted(ALLOWED_CSV_EXTENSIONS)}"
            )
        return ext
    return ext or ".bin"


def generate_sample_image_bytes(
    width: int = 1280,
    height: int = 960,
    seed: int = 42,
    fmt: str = "PNG",
) -> bytes:
    """Generate a realistic synthetic RGB image with gradients and noise."""
    rng = np.random.default_rng(seed)
    x = np.linspace(0, 255, width, dtype=np.float32)
    y = np.linspace(0, 255, height, dtype=np.float32)
    xv, yv = np.meshgrid(x, y)
    r = (np.sin(xv * 0.02) * 127 + 128).astype(np.uint8)
    g = (np.cos(yv * 0.02) * 127 + 128).astype(np.uint8)
    b = ((xv + yv) / 2.0 + rng.integers(-15, 16, size=(height, width))).clip(0, 255).astype(np.uint8)
    arr = np.stack([r, g, b], axis=-1)
    img = Image.fromarray(arr, mode="RGB")
    buf = io.BytesIO()
    img.save(buf, format=fmt)
    return buf.getvalue()


def generate_sample_csv_bytes(rows: int = 10_000, seed: int = 42) -> bytes:
    """Generate a realistic synthetic tabular CSV with mixed types and nulls."""
    rng = np.random.default_rng(seed)
    amount = rng.normal(loc=120.0, scale=45.0, size=rows).round(2)
    quantity = rng.integers(1, 20, size=rows).astype(float)
    latency_ms = rng.exponential(scale=80.0, size=rows).round(3)
    category = rng.choice(["alpha", "beta", "gamma", "delta"], size=rows)

    # Inject a small fraction of nulls to exercise null counting.
    null_mask = rng.random(rows) < 0.02
    amount[null_mask] = np.nan
    null_qty = rng.random(rows) < 0.01
    quantity[null_qty] = np.nan

    df = pd.DataFrame(
        {
            "id": np.arange(1, rows + 1),
            "category": category,
            "amount": amount,
            "quantity": quantity,
            "latency_ms": latency_ms,
        }
    )
    return df.to_csv(index=False).encode("utf-8")
