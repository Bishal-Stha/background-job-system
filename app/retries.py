from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from app.models import utcnow


class JobExecutionError(Exception):
    """Base error raised by job handlers."""


class TransientJobError(JobExecutionError):
    """Temporary error eligible for exponential backoff retry."""


class PermanentJobError(JobExecutionError):
    """Non-retryable error; job transitions directly to failed."""


@dataclass(frozen=True)
class RetryPolicy:
    base_delay_seconds: float = 0.2
    max_delay_seconds: float = 10.0
    jitter_ratio: float = 0.5  # Equal jitter: [0.5 * exp, 1.0 * exp]

    def compute_delay(self, attempt: int, rng: random.Random | None = None) -> float:
        """Return exponential backoff delay with jitter for a 1-based failed attempt number."""
        if attempt < 1:
            raise ValueError("attempt must be >= 1")
        if self.base_delay_seconds <= 0 or self.max_delay_seconds <= 0:
            return 0.0

        exp_delay = min(self.max_delay_seconds, self.base_delay_seconds * (2 ** (attempt - 1)))
        generator = rng or random
        low_factor = max(0.0, min(1.0, 1.0 - self.jitter_ratio))
        jittered = exp_delay * generator.uniform(low_factor, 1.0)
        return round(min(self.max_delay_seconds, jittered), 6)

    def next_retry_at(self, attempt: int, now: datetime | None = None) -> datetime:
        base_time = now or utcnow()
        return base_time + timedelta(seconds=self.compute_delay(attempt))


def should_retry(exc: BaseException, attempts: int, max_attempts: int) -> bool:
    """Only transient errors below max_attempts are retried."""
    if isinstance(exc, PermanentJobError):
        return False
    if isinstance(exc, TransientJobError):
        return attempts < max_attempts
    # Unknown exceptions default to permanent so bugs fail loudly instead of looping.
    return False
