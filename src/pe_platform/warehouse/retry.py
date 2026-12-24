"""Common PostgreSQL retry policy. Callers must resolve commit ambiguity first."""
from random import uniform

import psycopg

MAX_ATTEMPTS = 3


class Busy(RuntimeError):
    """A required advisory lock is unavailable."""


def retryable(exc: Busy | psycopg.Error) -> bool:
    if isinstance(exc, Busy):
        return True
    if exc.sqlstate is None:
        return isinstance(exc, psycopg.OperationalError)
    return exc.sqlstate in {
        "55P03", "40001", "40P01",  # lock timeout, serialization failure, deadlock
        "08000", "08001", "08003", "08006", "08007", "40003", "57P01", "57P03",
    }


def backoff(attempt: int) -> float:
    return 2 ** (attempt - 1) + uniform(0, 0.5)
