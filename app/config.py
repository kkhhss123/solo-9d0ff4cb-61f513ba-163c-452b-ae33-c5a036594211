"""Runtime configuration, read once from environment variables at startup."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass

BUCKET_WIDTH_ENV = "HISTOGRAM_BUCKET_WIDTH_MS"
MAX_CHAINS_ENV = "HISTOGRAM_MAX_CHAINS"

# Primary knob for the bounded in-memory first-report index.  The aliases are
# accepted as well so deployments / test harnesses using the shorter name keep
# working; the first set variable wins.
MAX_FIRST_REPORTS_ENV = "HISTOGRAM_MAX_FIRST_REPORTS"
MAX_FIRST_REPORTS_ENV_ALIASES = (
    "HISTOGRAM_MAX_REPORTS",
    "HISTOGRAM_FIRST_REPORT_MEMORY_LIMIT",
)
SQLITE_PATH_ENV = "HISTOGRAM_SQLITE_PATH"

DEFAULT_BUCKET_WIDTH_MS = 100.0
DEFAULT_MAX_CHAINS = 100
DEFAULT_MAX_FIRST_REPORTS = 1000


def _positive_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number, got {raw!r}")
    return value


def _positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return _parse_positive_int(name, raw)


def _parse_positive_int(name: str, raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {raw!r}")
    return value


def _positive_int_from_env_names(names: tuple[str, ...], default: int) -> int:
    """Read a positive int from the first non-empty env var among ``names``."""
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw != "":
            return _parse_positive_int(name, raw)
    return default


def _optional_path(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        # None -> the cold store creates a fresh temporary SQLite file.
        return None
    return raw.strip()


@dataclass(frozen=True, slots=True)
class Settings:
    """Immutable settings shared by the store and the API layer."""

    bucket_width_ms: float = DEFAULT_BUCKET_WIDTH_MS
    max_chains: int = DEFAULT_MAX_CHAINS
    # Maximum number of first-report records kept in the hot in-memory index.
    # Older records are evicted to the temporary SQLite cold tier.
    max_first_reports: int = DEFAULT_MAX_FIRST_REPORTS
    # Optional explicit SQLite path; None means a fresh temp file per process.
    sqlite_path: str | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(self.bucket_width_ms) or self.bucket_width_ms <= 0:
            raise ValueError("bucket_width_ms must be a positive finite number")
        if self.max_chains < 1:
            raise ValueError("max_chains must be >= 1")
        if self.max_first_reports < 1:
            raise ValueError("max_first_reports must be >= 1")
        if self.sqlite_path is not None and not isinstance(self.sqlite_path, str):
            raise ValueError("sqlite_path must be a string or None")

    @property
    def max_reports(self) -> int:
        """Alias for ``max_first_reports`` (the first-report index cap)."""

        return self.max_first_reports

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bucket_width_ms=_positive_float(BUCKET_WIDTH_ENV, DEFAULT_BUCKET_WIDTH_MS),
            max_chains=_positive_int(MAX_CHAINS_ENV, DEFAULT_MAX_CHAINS),
            max_first_reports=_positive_int_from_env_names(
                (MAX_FIRST_REPORTS_ENV, *MAX_FIRST_REPORTS_ENV_ALIASES),
                DEFAULT_MAX_FIRST_REPORTS,
            ),
            sqlite_path=_optional_path(SQLITE_PATH_ENV),
        )
