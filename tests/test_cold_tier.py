"""Tests for the bounded first-report index and SQLite cold tier.

Covers the late-arriving-chain requirements:

* ``HISTOGRAM_MAX_FIRST_REPORTS`` caps the hot first-report index; the most
  recent first reports stay in memory and older ones spill to a temporary
  SQLite database;
* a re-report of a cold (evicted) trace is still a duplicate and returns the
  *original* bucket plus that bucket's *current* count;
* a chain arriving after its first report left memory resolves the cold
  record and wins sampling by the original bucket/duration/first-report seq;
* the sample fields are copied onto the retained chain and the copy is
  dropped together with the chain on eviction;
* cold-store failure: memory-hit duplicate reports and histogram queries keep
  working, failing report reads/writes return 503 and leave state unchanged,
  and the same report can be resent after recovery;
* the default cold store is a fresh temp file per store (empty start).
"""

from __future__ import annotations

import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.cold import ColdStoreError, ColdReportRow, SqliteColdStore
from app.config import Settings
from app.main import create_app
from app.store import HistogramStore


class FlakyCold:
    """Decorator around a real :class:`SqliteColdStore` with injected faults."""

    def __init__(self, inner: SqliteColdStore) -> None:
        self.inner = inner
        self.broken = False
        self.fail_read = False
        self.fail_write = False

    def get_report(self, trace_id: str):
        if self.broken or self.fail_read:
            raise ColdStoreError("injected cold read failure")
        return self.inner.get_report(trace_id)

    def insert_report(self, row: ColdReportRow) -> None:
        if self.broken or self.fail_write:
            raise ColdStoreError("injected cold write failure")
        self.inner.insert_report(row)

    def count_reports(self) -> int:
        return self.inner.count_reports()

    def close(self) -> None:
        self.inner.close()


@asynccontextmanager
async def http_stack(settings: Settings, cold: Any = None):
    """ASGI client + lifespan for a store with an optional injected cold tier."""
    store = HistogramStore(settings, cold=cold)
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        async with app.router.lifespan_context(app):
            yield client, store


async def post_report(
    client: httpx.AsyncClient, route: str, duration_ms: float, trace_id: str
) -> httpx.Response:
    return await client.post(
        "/reports",
        json={"route": route, "duration_ms": duration_ms, "trace_id": trace_id},
    )


async def post_chain(
    client: httpx.AsyncClient, trace_id: str, service: str
) -> httpx.Response:
    return await client.post(
        "/chains",
        json={
            "trace_id": trace_id,
            "payload": {"trace_id": trace_id, "spans": [{"service": service}]},
        },
    )


def bucket_map(result: dict, route: str) -> dict[int, dict]:
    for entry in result["routes"]:
        if entry["route"] == route:
            return {b["index"]: b for b in entry["buckets"]}
    raise AssertionError(f"route {route!r} missing")


# ------------------------------------------------------- cap + cold re-report


async def test_bounded_index_spills_to_sqlite_and_cold_rereport_uses_current_count():
    settings = Settings(bucket_width_ms=100, max_chains=10, max_first_reports=3)
    async with http_stack(settings) as (client, store):
        for i in range(1, 7):
            resp = await post_report(client, "/cold", 150, f"r{i}")
            assert resp.status_code == 202, resp.text

        stats = (await client.get("/stats")).json()
        assert stats["unique_reports"] == 6
        assert stats["max_first_reports"] == 3
        assert stats["first_reports_in_memory"] == 3
        assert stats["first_reports_cold"] == 3
        # Hot index retains exactly the three most recent first reports.
        assert list(store._reports.keys()) == ["r4", "r5", "r6"]
        # Write-through: the cold table holds every first report, including
        # the ones still hot.
        assert store._cold.count_reports() == 6
        assert store._cold.get_report("r1").seq == 1
        assert store._cold.get_report("r6").seq == 6

        # Re-report the oldest, already-cold trace with a conflicting duration
        # and route: it must stay a duplicate anchored to the original bucket.
        cold_dup = await post_report(client, "/cold", 999, "r1")
        assert cold_dup.status_code == 202, cold_dup.text
        body = cold_dup.json()
        assert body["duplicate"] is True
        assert body["counted"] is False
        assert body["bucket"] == "/cold:[100,200)ms"
        assert body["bucket_count"] == 6  # current bucket count at this moment

        # A re-report of a still-hot trace follows the same contract.
        hot_dup = await post_report(client, "/totally-different", 1, "r4")
        hb = hot_dup.json()
        assert hb["duplicate"] is True
        assert hb["bucket"] == "/cold:[100,200)ms"
        assert hb["bucket_count"] == 6

        # A new report grows the bucket; the next cold re-report sees the
        # updated *current* count rather than the count at first report.
        assert (await post_report(client, "/cold", 160, "r7")).status_code == 202
        r1_again = (await post_report(client, "/cold", 150, "r1")).json()
        assert r1_again["duplicate"] is True
        assert r1_again["bucket_count"] == 7

        result = (await client.get("/viz/buckets", params={"route": "/cold"})).json()
        assert [(b["index"], b["count"]) for b in result["routes"][0]["buckets"]] == [
            (1, 7)
        ]
        # Duplicates never created extra dedup records or counts.
        assert (await client.get("/stats")).json()["unique_reports"] == 7


# ------------------------------------------------------------- late chain


async def test_late_chain_after_eviction_uses_original_bucket_duration_order():
    settings = Settings(bucket_width_ms=100, max_chains=10, max_first_reports=2)
    async with http_stack(settings) as (client, store):
        # Five first reports; with cap=2 the hot index ends with the last
        # two, so late-old and late-new are both cold by chain-arrival time.
        sequence = [
            ("late-old", 110.0),   # seq 1, bucket 1
            ("fill-a", 120.0),    # seq 2, bucket 1
            ("late-new", 190.0),  # seq 3, bucket 1
            ("fill-b", 130.0),    # seq 4, bucket 1
            ("cold-bucket", 250.0),  # seq 5, bucket 2
        ]
        for trace_id, duration in sequence:
            assert (await post_report(client, "/late", duration, trace_id)).status_code == 202

        assert list(store._reports.keys()) == ["fill-b", "cold-bucket"]

        # Tracer chains arrive much later and in non-report order.
        for trace_id, service in [
            ("late-old", "old-svc"),
            ("late-new", "new-svc"),
            ("cold-bucket", "bucket2-svc"),
        ]:
            resp = await post_chain(client, trace_id, service)
            assert resp.status_code == 202, resp.text

        # The sample fields were copied onto the retained chains from the
        # original first-report records (cold lookup for the evicted ones).
        assert store._chains["late-new"].report is not None
        assert store._chains["late-new"].report.seq == 3
        assert store._chains["late-new"].report.duration_ms == 190.0
        assert store._chains["late-new"].report.bucket_index == 1
        assert store._chains["late-old"].report.seq == 1
        assert store._chains["cold-bucket"].report.bucket_index == 2

        result = (await client.get("/viz/buckets", params={"route": "/late"})).json()
        buckets = bucket_map(result, "/late")

        assert buckets[1]["count"] == 4
        sample = buckets[1]["sample"]
        assert sample is not None
        # Selection follows first-report order (seq 3 beats seq 1), not chain
        # receipt order (late-old's chain was received first).
        assert sample["trace_id"] == "late-new"
        assert sample["duration_ms"] == 190.0
        assert sample["first_reported_seq"] == 3
        assert [span["service"] for span in sample["chain"]["spans"]] == ["new-svc"]

        assert buckets[2]["count"] == 1
        sample2 = buckets[2]["sample"]
        assert sample2 is not None
        assert sample2["trace_id"] == "cold-bucket"
        assert sample2["duration_ms"] == 250.0
        assert sample2["first_reported_seq"] == 5
        assert [span["service"] for span in sample2["chain"]["spans"]] == [
            "bucket2-svc"
        ]


async def test_chain_first_report_later_attaches_anchor_to_existing_chain():
    settings = Settings(bucket_width_ms=100, max_chains=5, max_first_reports=2)
    async with http_stack(settings) as (client, store):
        assert (await post_chain(client, "early-chain", "tracer")).status_code == 202
        # Report arrives after the chain and immediately attaches the copy.
        resp = await post_report(client, "/order", 240, "early-chain")
        assert resp.status_code == 202
        assert store._chains["early-chain"].report is not None
        assert store._chains["early-chain"].report.bucket_index == 2

        result = (await client.get("/viz/buckets", params={"route": "/order"})).json()
        bucket = bucket_map(result, "/order")[2]
        assert bucket["count"] == 1
        assert bucket["sample"]["trace_id"] == "early-chain"
        assert bucket["sample"]["duration_ms"] == 240.0


async def test_anchor_copy_is_evicted_together_with_its_chain():
    settings = Settings(max_chains=2, max_first_reports=10)
    async with http_stack(settings) as (client, store):
        assert (await post_report(client, "/x", 150, "keep")).status_code == 202
        assert (await post_chain(client, "keep", "keep-svc")).status_code == 202
        assert (await post_chain(client, "x1", "x1")).status_code == 202
        evicted = await post_chain(client, "x2", "x2")
        assert evicted.json()["evicted_trace_id"] == "keep"

        # Chain record and its first-report copy are gone together...
        assert "keep" not in store._chains
        # ...while the counted first report remains (hot index here).
        assert "keep" in store._reports

        result = (await client.get("/viz/buckets", params={"route": "/x"})).json()
        bucket = bucket_map(result, "/x")[1]
        assert bucket["count"] == 1
        assert bucket["sample"] is None


# ------------------------------------------------------- cold-store failure


async def test_cold_outage_keeps_hot_duplicates_and_queries_working():
    settings = Settings(bucket_width_ms=100, max_chains=6, max_first_reports=2)
    flaky = FlakyCold(SqliteColdStore())
    async with http_stack(settings, cold=flaky) as (client, store):
        for trace_id in ["hot-1", "hot-2", "warm-3", "hot-4"]:
            assert (await post_report(client, "/fail", 150, trace_id)).status_code == 202
        for trace_id, service in [
            ("hot-1", "c1"),  # already cold at chain time -> anchor via SQLite
            ("warm-3", "c3"),
            ("hot-4", "c4"),
        ]:
            assert (await post_chain(client, trace_id, service)).status_code == 202

        healthy = (await client.get("/viz/buckets", params={"route": "/fail"})).json()
        hb = bucket_map(healthy, "/fail")[1]
        assert hb["count"] == 4
        assert hb["sample"]["trace_id"] == "hot-4"

        # Inject a full cold-store outage (reads and writes fail).
        flaky.broken = True

        # Memory-hit re-reports keep working and return the current count.
        for trace_id in ("hot-4", "warm-3"):
            resp = await post_report(client, "/fail", 999, trace_id)
            assert resp.status_code == 202, resp.text
            body = resp.json()
            assert body["duplicate"] is True
            assert body["bucket"] == "/fail:[100,200)ms"
            assert body["bucket_count"] == 4

        # Histogram query stays 200 and serves the anchor-backed sample with
        # no SQLite access.
        query = await client.get("/viz/buckets", params={"route": "/fail"})
        assert query.status_code == 200
        b = bucket_map(query.json(), "/fail")[1]
        assert b["count"] == 4
        assert b["sample"]["trace_id"] == "hot-4"
        assert b["sample"]["chain"]["spans"][0]["service"] == "c4"

        # A duplicate whose record only exists in the cold tier needs a read:
        # it now errors instead of being silently miscounted.
        cold_dup = await post_report(client, "/fail", 150, "hot-1")
        assert cold_dup.status_code == 503
        assert cold_dup.json()["error"] == "cold_store_unavailable"

        # A brand-new report fails at the cold read and must leave no trace.
        new_during_outage = await post_report(
            client, "/fail", 150, "new-outage"
        )
        assert new_during_outage.status_code == 503
        stats = (await client.get("/stats")).json()
        assert stats["unique_reports"] == 4
        assert stats["first_reports_in_memory"] == 2
        assert store._report_seq == 4
        assert "new-outage" not in store._reports
        q = (await client.get("/viz/buckets", params={"route": "/fail"})).json()
        assert bucket_map(q, "/fail")[1]["count"] == 4

        # Write-only failure: reads work, the INSERT fails -> 503, state same.
        flaky.broken = False
        flaky.fail_write = True
        write_failed = await post_report(client, "/fail", 150, "write-fail")
        assert write_failed.status_code == 503
        assert (await client.get("/stats")).json()["unique_reports"] == 4
        assert flaky.inner.get_report("write-fail") is None

        # Recovery: the failed report is resent and counted exactly once.
        flaky.fail_write = False
        resent = await post_report(client, "/fail", 150, "write-fail")
        assert resent.status_code == 202, resent.text
        rb = resent.json()
        assert rb["duplicate"] is False
        assert rb["counted"] is True
        assert rb["bucket_count"] == 5
        again = await post_report(client, "/fail", 150, "write-fail")
        assert again.status_code == 202
        assert again.json()["duplicate"] is True
        assert again.json()["bucket_count"] == 5
        final = (await client.get("/viz/buckets", params={"route": "/fail"})).json()
        assert bucket_map(final, "/fail")[1]["count"] == 5


async def test_real_sqlite_driver_failure_returns_503_and_hot_path_lives():
    """Close the real connection (genuine sqlite3 failure, no wrapper)."""
    settings = Settings(bucket_width_ms=100, max_chains=5, max_first_reports=5)
    cold = SqliteColdStore()
    store = HistogramStore(settings, cold=cold)
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        async with app.router.lifespan_context(app):
            ok = await post_report(client, "/r", 1, "ok1")
            assert ok.status_code == 202

            # Simulate the cold database dying at the driver level.
            cold.close()

            dead = await post_report(client, "/r", 2, "dead1")
            assert dead.status_code == 503
            assert dead.json()["error"] == "cold_store_unavailable"
            assert (await client.get("/stats")).json()["unique_reports"] == 1

            # Hot memory duplicate and histogram query remain available.
            dup = await post_report(client, "/r", 999, "ok1")
            assert dup.status_code == 202
            assert dup.json()["duplicate"] is True
            query = await client.get("/viz/buckets", params={"route": "/r"})
            assert query.status_code == 200
            assert bucket_map(query.json(), "/r")[0]["count"] == 1


# ------------------------------------------------------------- temp lifecycle


def test_default_cold_store_is_fresh_temp_file_and_removed_on_close():
    cold = SqliteColdStore()
    path = cold.path
    try:
        assert path.exists()
        assert path.parent == Path(tempfile.gettempdir())
        assert path.name.startswith("gateway-hist-cold-")
        cold.insert_report(ColdReportRow("t1", 1, "/r", 1.0, 0))
        assert cold.count_reports() == 1
        assert cold.get_report("t1") is not None
    finally:
        cold.close()
    assert not path.exists()

    a = SqliteColdStore()
    b = SqliteColdStore()
    try:
        a.insert_report(ColdReportRow("only-a", 1, "/r", 1.0, 0))
        assert a.get_report("only-a") is not None
        # Each store starts from its own empty temporary database.
        assert b.get_report("only-a") is None
    finally:
        a.close()
        b.close()


def test_new_cap_config_env_and_aliases(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HISTOGRAM_MAX_FIRST_REPORTS", "12")
    settings = Settings.from_env()
    assert settings.max_first_reports == 12
    assert settings.max_reports == 12

    monkeypatch.delenv("HISTOGRAM_MAX_FIRST_REPORTS", raising=False)
    monkeypatch.setenv("HISTOGRAM_MAX_REPORTS", "7")
    aliased = Settings.from_env()
    assert aliased.max_first_reports == 7
    assert aliased.max_reports == 7

    monkeypatch.setenv("HISTOGRAM_SQLITE_PATH", "/tmp/hist-cold-test.db")
    assert Settings.from_env().sqlite_path == "/tmp/hist-cold-test.db"

    monkeypatch.setenv("HISTOGRAM_MAX_FIRST_REPORTS", "0")
    with pytest.raises(ValueError):
        Settings.from_env()

    with pytest.raises(ValueError):
        Settings(max_first_reports=0)
