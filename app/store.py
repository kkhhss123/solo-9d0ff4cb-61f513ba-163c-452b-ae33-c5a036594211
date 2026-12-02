"""Histogram store: hot in-memory state plus a temporary SQLite cold tier.

Concurrency model
-----------------
All state lives on the asyncio event loop and is guarded by a single
``asyncio.Lock`` that is never held across an ``await``.  Mutations (report/
chain ingestion and chain eviction) are therefore atomic and cheap; the
synchronous SQLite calls happen inside those same critical sections and are
serialised by the lock.

First-report index (dedup + sample order)
-----------------------------------------
Every trace ID has exactly one first-report record fixing its route, bucket
and report sequence number.  The hot index ``_reports`` is an
``OrderedDict`` bounded by ``settings.max_first_reports``: it keeps the most
recent first reports (insertion order == first-report order).  When the cap
is exceeded the oldest hot record is popped from memory but remains in the
SQLite cold store (write-through on first report).  Lookups therefore go
memory-first and fall back to SQLite:

* a re-report of an old (cold) trace is still recognised as a duplicate and
  answers with the *original* bucket and that bucket's *current* count;
* a chain arriving long after its first report was evicted resolves the
  cold record and still participates in sampling with the original bucket,
  duration and first-report sequence.

Cold-store failures are policy-dependent: report ingestion lets
:class:`ColdStoreError` propagate (the API answers 503 and mutates nothing),
while chain attachment and snapshots degrade to the data they already hold
so queries and memory-hit re-reports keep working during a cold outage.

Chain anchor copies
-------------------
A retained :class:`ChainRecord` carries a frozen copy of the first-report
fields its sample needs (``ChainRecord.report``).  The copy is attached when
the chain is ingested (resolving memory or cold) and when a report arrives
for an already-retained chain (chain-first arrival).  It lives and dies with
the chain: chain eviction drops both payload and copy, so a query never needs
the cold database for an anchored chain.

Query model
-----------
A query is split in two phases:

1. Under the lock, take an immutable snapshot: a copy of the bucket counters
   relevant to the requested routes plus the latest chain-bearing request per
   bucket.  Candidate fields come from the chain anchor, then the hot index,
   then the cold store (a successful cold resolution back-fills the anchor).
2. Outside the lock, build the response.  The event loop is yielded to
   periodically, so reports and chain evictions that arrive while the query is
   slow are processed normally.  Because the snapshot was taken atomically,
   the result still reflects one single instant.

Chain eviction only removes a chain entry (and its anchor copy); bucket
counters are never decremented by it.  A request therefore remains counted
but stops being eligible as a bucket sample once its chain is gone.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any, Iterable

from .cold import ColdReportRow, ColdStoreError, ColdReportStore, SqliteColdStore
from .config import Settings

BucketKey = tuple[str, int]
ChainPayload = dict[str, Any] | list[Any]


@dataclass(frozen=True, slots=True)
class ReportRecord:
    """The fixed identity/order fields of a trace's first report."""

    seq: int
    route: str
    duration_ms: float
    bucket_index: int

    @property
    def bucket_key(self) -> BucketKey:
        return (self.route, self.bucket_index)


@dataclass(frozen=True, slots=True)
class ChainRecord:
    trace_id: str
    payload: ChainPayload
    receipt_seq: int
    # Copy of the first-report fields needed to render this chain as a sample.
    # Present once the linked report is known (memory or cold); evicted with
    # the chain itself.
    report: ReportRecord | None = None


@dataclass(frozen=True, slots=True)
class SampleCandidate:
    trace_id: str
    duration_ms: float
    first_reported_seq: int
    chain: ChainPayload


@dataclass(frozen=True, slots=True)
class Snapshot:
    """State frozen at one instant, safe to render outside the lock."""

    version: int
    bucket_width_ms: float
    counts: dict[BucketKey, int]
    samples: dict[BucketKey, SampleCandidate]


@dataclass(frozen=True, slots=True)
class AddReportResult:
    trace_id: str
    duplicate: bool
    bucket_key: BucketKey | None
    bucket_count: int
    seq: int | None


@dataclass(frozen=True, slots=True)
class AddChainResult:
    trace_id: str
    refreshed: bool
    evicted_trace_id: str | None
    retained: int


@dataclass(frozen=True, slots=True)
class Stats:
    unique_reports: int
    used_buckets: int
    chains_retained: int
    max_chains: int
    bucket_width_ms: float
    version: int
    max_first_reports: int
    first_reports_in_memory: int
    first_reports_cold: int


class HistogramStore:
    def __init__(
        self,
        settings: Settings,
        cold: ColdReportStore | None = None,
    ) -> None:
        self.settings = settings
        self._width = Decimal(str(settings.bucket_width_ms))
        # Guards every structure below.  Held only for synchronous blocks.
        self._lock = asyncio.Lock()

        # Hot first-report index: bounded LRU-ish view (most recent first
        # reports retained), insertion order follows report sequence.
        self._reports: OrderedDict[str, ReportRecord] = OrderedDict()
        self._counts: dict[BucketKey, int] = {}
        self._chains: OrderedDict[str, ChainRecord] = OrderedDict()
        # Monotonic counters: report order (selection) and mutation version
        # (observability).  Both only ever increase.  _report_seq is also the
        # total number of distinct first reports accepted this process,
        # including records since evicted from the hot index.
        self._report_seq = 0
        self._receipt_seq = 0
        self._version = 0

        # Cold tier defaults to a fresh temporary SQLite file per store, so a
        # service process always starts empty.  Tests may inject a fake or a
        # shared/explicit SqliteColdStore.
        self._cold: ColdReportStore = cold or SqliteColdStore(settings.sqlite_path)

    def close(self) -> None:
        """Release cold-store resources; called when the app shuts down."""
        self._cold.close()

    # ------------------------------------------------------------------ ingest

    async def add_report(
        self, route: str, duration_ms: float, trace_id: str
    ) -> AddReportResult:
        """Count one gateway report.

        The first report for a trace ID defines its route, bucket and report
        order.  Re-reports of the same trace ID are never counted again; they
        answer with the original bucket and the bucket's current count.

        The cold write for a genuinely new report happens *before* any
        in-memory mutation, so a database error leaves counts, the dedup
        index and chain retention untouched and the caller may resend.
        """
        bucket_index = self.bucket_index(duration_ms)
        bucket_key = (route, bucket_index)
        async with self._lock:
            existing = self._reports.get(trace_id)
            if existing is not None:
                return AddReportResult(
                    trace_id=trace_id,
                    duplicate=True,
                    bucket_key=existing.bucket_key,
                    bucket_count=self._counts.get(existing.bucket_key, 0),
                    seq=existing.seq,
                )

            # Hot miss: the first report may already have been moved to the
            # cold tier.  A cold read error propagates (HTTP 503); nothing has
            # been mutated yet.
            cold_record = self._cold_get_report(trace_id)
            if cold_record is not None:
                return AddReportResult(
                    trace_id=trace_id,
                    duplicate=True,
                    bucket_key=cold_record.bucket_key,
                    # Current count, not the count at first-report time.
                    bucket_count=self._counts.get(cold_record.bucket_key, 0),
                    seq=cold_record.seq,
                )

            # Genuinely new first report.  Reserve its sequence, persist it,
            # and only then commit the in-memory state.
            seq = self._report_seq + 1
            record = ReportRecord(
                seq=seq,
                route=route,
                duration_ms=duration_ms,
                bucket_index=bucket_index,
            )
            self._cold.insert_report(
                ColdReportRow(
                    trace_id=trace_id,
                    seq=seq,
                    route=route,
                    duration_ms=duration_ms,
                    bucket_index=bucket_index,
                )
            )

            self._report_seq = seq
            self._reports[trace_id] = record
            count = self._counts.get(bucket_key, 0) + 1
            self._counts[bucket_key] = count
            self._version += 1

            # Chain-first arrival: the retained chain is waiting for this
            # report.  Attach the sample fields as a copy on the chain.
            chain = self._chains.get(trace_id)
            if chain is not None and chain.report is None:
                self._chains[trace_id] = replace(chain, report=record)

            # Bound the hot first-report index to the configured entry cap,
            # retaining the most recent first reports.  Evicted rows stay in
            # SQLite and are resolved on demand.
            while len(self._reports) > self.settings.max_first_reports:
                self._reports.popitem(last=False)

            return AddReportResult(
                trace_id=trace_id,
                duplicate=False,
                bucket_key=bucket_key,
                bucket_count=count,
                seq=record.seq,
            )

    async def add_chain(self, trace_id: str, payload: ChainPayload) -> AddChainResult:
        """Keep the chain among the ``max_chains`` most recently received.

        A repeated chain for the same trace refreshes its payload and recency
        rather than consuming a second slot.  Evicting the oldest chain never
        touches bucket counters.  The first-report fields needed for sampling
        are copied onto the chain when resolvable; a cold-store outage at this
        moment does not block chain retention (the snapshot retries later).
        """
        async with self._lock:
            previous = self._chains.get(trace_id)
            refreshed = previous is not None
            anchor: ReportRecord | None = (
                previous.report if previous is not None else None
            )
            if anchor is None:
                anchor = self._find_report_locked(trace_id)

            self._receipt_seq += 1
            record = ChainRecord(
                trace_id=trace_id,
                payload=payload,
                receipt_seq=self._receipt_seq,
                report=anchor,
            )
            if refreshed:
                # Re-delivery refreshes recency: remove then re-append.
                del self._chains[trace_id]
            self._chains[trace_id] = record

            evicted_trace_id: str | None = None
            while len(self._chains) > self.settings.max_chains:
                evicted_trace_id, _ = self._chains.popitem(last=False)
            self._version += 1
            return AddChainResult(
                trace_id=trace_id,
                refreshed=refreshed,
                evicted_trace_id=evicted_trace_id,
                retained=len(self._chains),
            )

    # ------------------------------------------------------------------- query

    async def snapshot(self, routes: Iterable[str] | None = None) -> Snapshot:
        """Freeze state for the routes of interest, atomically.

        ``routes=None`` snapshots every route.  The chain candidates are
        resolved inside the lock so that a report arriving later cannot retro-
        actively attach itself to a chain that was already in the snapshot.
        """
        wanted = set(routes) if routes is not None else None
        async with self._lock:
            counts = {
                key: value
                for key, value in self._counts.items()
                if wanted is None or key[0] in wanted
            }
            samples: dict[BucketKey, SampleCandidate] = {}
            # At most ``max_chains`` entries: only chain-bearing traces can
            # contribute a sample, which is precisely the selection rule.
            for trace_id, chain in self._chains.items():
                report = chain.report
                if report is None:
                    report = self._reports.get(trace_id)
                if report is None:
                    # Hot index missed (first report evicted): consult the
                    # cold tier.  A cold failure must not break the query;
                    # the chain simply has no resolvable candidate now.
                    try:
                        report = self._cold_get_report(trace_id)
                    except ColdStoreError:
                        report = None
                    if report is not None:
                        # Back-fill the anchor copy so later snapshots and
                        # renders are independent of the cold store.
                        self._chains[trace_id] = replace(chain, report=report)
                if report is None:
                    continue
                if wanted is not None and report.route not in wanted:
                    continue
                current = samples.get(report.bucket_key)
                if current is None or report.seq > current.first_reported_seq:
                    samples[report.bucket_key] = SampleCandidate(
                        trace_id=trace_id,
                        duration_ms=report.duration_ms,
                        first_reported_seq=report.seq,
                        chain=chain.payload,
                    )
            return Snapshot(
                version=self._version,
                bucket_width_ms=self.settings.bucket_width_ms,
                counts=counts,
                samples=samples,
            )

    async def query(self, routes: Iterable[str] | None = None) -> Snapshot:
        """Take an atomic snapshot and then yield to the event loop.

        The yield happens after the snapshot is complete and before the caller
        renders it.  Ingestion and eviction that arrive during this window are
        processed normally; they are simply not part of the snapshot, so the
        rendered result still reflects one single instant.
        """
        snap = await self.snapshot(routes)
        await self.after_snapshot()
        return snap

    async def after_snapshot(self) -> None:
        """Extension point between snapshot and render, outside the lock.

        By default it merely yields once; tests override it to hold a query
        open while concurrently ingesting.  It must not touch store state.
        """
        await asyncio.sleep(0)

    async def render_yield_point(self) -> None:
        """Extension point used periodically while rendering many buckets."""
        await asyncio.sleep(0)

    # --------------------------------------------------------------- inspection

    async def stats(self) -> Stats:
        async with self._lock:
            in_memory = len(self._reports)
            return Stats(
                unique_reports=self._report_seq,
                used_buckets=len(self._counts),
                chains_retained=len(self._chains),
                max_chains=self.settings.max_chains,
                bucket_width_ms=self.settings.bucket_width_ms,
                version=self._version,
                max_first_reports=self.settings.max_first_reports,
                first_reports_in_memory=in_memory,
                # Every accepted report was written through to the cold table;
                # the records no longer in the hot index are the cold ones.
                first_reports_cold=max(0, self._report_seq - in_memory),
            )

    # ------------------------------------------------------------- cold helpers

    def _cold_get_report(self, trace_id: str) -> ReportRecord | None:
        """Read one first report from SQLite; raises ColdStoreError on failure."""
        row = self._cold.get_report(trace_id)
        if row is None:
            return None
        return ReportRecord(
            seq=row.seq,
            route=row.route,
            duration_ms=row.duration_ms,
            bucket_index=row.bucket_index,
        )

    def _find_report_locked(self, trace_id: str) -> ReportRecord | None:
        """Resolve a report for chain attachment: hot index then cold.

        Cold errors are swallowed here because chain retention must survive a
        cold outage; the snapshot path retries and back-fills the anchor.
        """
        record = self._reports.get(trace_id)
        if record is not None:
            return record
        try:
            return self._cold_get_report(trace_id)
        except ColdStoreError:
            return None

    # ------------------------------------------------------------------- utils

    def bucket_bounds(self, bucket_index: int) -> tuple[float, float]:
        lower = Decimal(bucket_index) * self._width
        upper = Decimal(bucket_index + 1) * self._width
        return (float(lower), float(upper))

    def bucket_index(self, duration_ms: float) -> int:
        # Decimal arithmetic on the decimal spelling of the value puts exact
        # boundaries (e.g. 0.3 / 0.1) in the intended bucket instead of
        # suffering binary-float rounding (0.3 / 0.1 -> 2.999...).
        return int(Decimal(str(duration_ms)) // self._width)
