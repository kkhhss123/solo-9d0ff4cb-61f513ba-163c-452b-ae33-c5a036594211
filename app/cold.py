"""Temporary SQLite cold tier for first-report identity records.

The in-memory first-report index (``HistogramStore._reports``) only keeps the
most recent ``HISTOGRAM_MAX_FIRST_REPORTS`` traces.  First reports evicted
from RAM are not forgotten: their identity fields stay queryable in this
SQLite database, which is what lets a late chain attach to its original
bucket/duration/first-report order and lets a re-report of an old trace ID
return its original bucket.

Lifecycle
---------
* By default each :class:`SqliteColdStore` owns a brand-new temporary file
  created with ``tempfile.mkstemp`` in the system temp directory.  The file
  is deleted on :meth:`close`, so every service process starts from an empty
  state and no first-report state survives a restart.
* An explicit ``path`` may be supplied (tests or an operator that wants a
  fixed file); in that case the caller owns the file's lifecycle.

Concurrency / error model
-------------------------
The store is used only from the single asyncio event-loop thread, and every
caller holds the histogram store's asyncio lock for the duration of a cold
call, so the single sqlite3 connection is serialised.  Every ``sqlite3.Error``
is wrapped in :class:`ColdStoreError`; the report path lets it surface as an
HTTP error while chain attach and snapshot reads treat it as a degradable
miss (the in-memory chain anchor / hot index still serve queries).
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol


class ColdStoreError(RuntimeError):
    """A SQLite cold-store read or write failed."""


@dataclass(frozen=True, slots=True)
class ColdReportRow:
    """The persisted subset of a first report needed for dedup and samples."""

    trace_id: str
    seq: int
    route: str
    duration_ms: float
    bucket_index: int


class ColdReportStore(Protocol):
    """Minimal cold-index contract used by :class:`HistogramStore`."""

    def get_report(self, trace_id: str) -> ColdReportRow | None: ...

    def insert_report(self, row: ColdReportRow) -> None: ...

    def count_reports(self) -> int: ...

    def close(self) -> None: ...


_SCHEMA = """
CREATE TABLE IF NOT EXISTS first_reports (
    trace_id      TEXT PRIMARY KEY,
    seq           INTEGER NOT NULL UNIQUE,
    route         TEXT NOT NULL,
    duration_ms   REAL NOT NULL,
    bucket_index  INTEGER NOT NULL
)
"""


class SqliteColdStore:
    """SQLite-backed cold first-report index."""

    def __init__(self, path: str | os.PathLike[str] | None = None) -> None:
        self._conn: sqlite3.Connection | None = None
        self._owns_path = path is None
        if path is None:
            # Fresh unique temp file per store/process: startup always begins
            # from an empty cold tier even if a previous run left files behind.
            fd, raw_path = tempfile.mkstemp(
                prefix="gateway-hist-cold-", suffix=".sqlite3"
            )
            os.close(fd)
            self._path = Path(raw_path)
        else:
            self._path = Path(path)

        try:
            self._conn = sqlite3.connect(str(self._path), timeout=5.0)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute(_SCHEMA)
            self._conn.commit()
        except sqlite3.Error as exc:
            self._close_quietly()
            if self._owns_path:
                self._unlink_quietly()
            raise ColdStoreError(
                f"cannot open cold SQLite store at {self._path}: {exc}"
            ) from exc

    @property
    def path(self) -> Path:
        """Path of the underlying database file (mostly for diagnostics)."""

        return self._path

    def get_report(self, trace_id: str) -> ColdReportRow | None:
        """Return the cold first report for ``trace_id`` or ``None`` if absent."""
        conn = self._conn
        if conn is None:
            raise ColdStoreError("cold SQLite store is closed")
        try:
            cursor = conn.execute(
                "SELECT trace_id, seq, route, duration_ms, bucket_index "
                "FROM first_reports WHERE trace_id = ?",
                (trace_id,),
            )
            row = cursor.fetchone()
        except sqlite3.Error as exc:
            raise ColdStoreError(
                f"cold read failed for trace {trace_id!r}: {exc}"
            ) from exc
        if row is None:
            return None
        return ColdReportRow(
            trace_id=str(row["trace_id"]),
            seq=int(row["seq"]),
            route=str(row["route"]),
            duration_ms=float(row["duration_ms"]),
            bucket_index=int(row["bucket_index"]),
        )

    def insert_report(self, row: ColdReportRow) -> None:
        """Persist a new first report.  Committed immediately."""
        conn = self._conn
        if conn is None:
            raise ColdStoreError("cold SQLite store is closed")
        try:
            conn.execute(
                "INSERT INTO first_reports "
                "(trace_id, seq, route, duration_ms, bucket_index) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    row.trace_id,
                    row.seq,
                    row.route,
                    row.duration_ms,
                    row.bucket_index,
                ),
            )
            conn.commit()
        except sqlite3.Error as exc:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise ColdStoreError(
                f"cold write failed for trace {row.trace_id!r}: {exc}"
            ) from exc

    def count_reports(self) -> int:
        """Number of rows in the cold table (diagnostics/tests)."""
        conn = self._conn
        if conn is None:
            raise ColdStoreError("cold SQLite store is closed")
        try:
            cursor = conn.execute("SELECT COUNT(*) FROM first_reports")
            return int(cursor.fetchone()[0])
        except sqlite3.Error as exc:
            raise ColdStoreError(f"cold count failed: {exc}") from exc

    def close(self) -> None:
        """Close the connection and remove a temp file this store owns."""
        self._close_quietly()
        if self._owns_path:
            self._unlink_quietly()

    def _close_quietly(self) -> None:
        if self._conn is None:
            return
        try:
            self._conn.close()
        except sqlite3.Error:
            pass
        finally:
            self._conn = None

    def _unlink_quietly(self) -> None:
        for suffix in ("", "-wal", "-shm", "-journal"):
            try:
                Path(str(self._path) + suffix).unlink()
            except OSError:
                pass
