#!/usr/bin/env python3
"""Standalone verification of the cold-tier first-report feature.

Drives the real FastAPI app (ASGI transport, full routing/pydantic/exception
handling) through the three scenarios called out in the task:

  1. 超限后重报  — first-report index cap exceeded; a re-report of an evicted
                  trace returns the original bucket and the current count;
  2. 迟到链路    — a chain arriving long after its first report left memory
                  still samples with the original bucket/duration/order;
  3. 冷库故障    — injected SQLite outage: memory-hit re-reports and histogram
                  queries stay available, failing reports return 503 with no
                  state change, and the report is accepted after recovery.

Usage:  python scripts/verify_cold_tier.py
Exit code is 0 only when every check passes.  Requires httpx (dev deps).
"""

from __future__ import annotations

import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

# Allow running straight from a checkout without installing the package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from app.cold import ColdStoreError, ColdReportRow, SqliteColdStore  # noqa: E402
from app.config import Settings  # noqa: E402
from app.main import create_app  # noqa: E402
from app.store import HistogramStore  # noqa: E402

CHECKS = 0
FAILURES: list[str] = []


def check(label: str, condition: bool, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    mark = "PASS" if condition else "FAIL"
    print(f"    [{mark}] {label}" + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        FAILURES.append(f"{label} {detail}".strip())


class FlakyCold:
    """Real SQLite cold store with injectable read/write failures."""

    def __init__(self) -> None:
        self.inner = SqliteColdStore()
        self.broken = False
        self.fail_write = False

    def get_report(self, trace_id: str):
        if self.broken:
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
async def stack(settings: Settings, cold: Any = None):
    store = HistogramStore(settings, cold=cold)
    app = create_app(settings, store=store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        async with app.router.lifespan_context(app):
            yield client, store


async def report(client: httpx.AsyncClient, route: str, duration: float, trace: str):
    return await client.post(
        "/reports",
        json={"route": route, "duration_ms": duration, "trace_id": trace},
    )


async def chain(client: httpx.AsyncClient, trace: str, service: str):
    return await client.post(
        "/chains",
        json={"trace_id": trace, "payload": {"spans": [{"service": service}]}},
    )


def bucket(result: dict, route: str, index: int) -> dict:
    for entry in result["routes"]:
        if entry["route"] == route:
            for b in entry["buckets"]:
                if b["index"] == index:
                    return b
    raise KeyError(f"bucket {route}#{index} missing: {result}")


async def scenario_over_limit_rereport() -> None:
    print("\n== 场景 1：首报索引超限后，旧 trace 重报仍返回原桶 + 当前计数 ==")
    settings = Settings(bucket_width_ms=100, max_chains=10, max_first_reports=3)
    async with stack(settings) as (client, store):
        for i in range(1, 7):
            r = await report(client, "/cold", 150, f"r{i}")
            check(f"report r{i} accepted", r.status_code == 202, r.text)

        stats = (await client.get("/stats")).json()
        check("cap=3 -> 3 hot records", stats["first_reports_in_memory"] == 3, str(stats))
        check("3 records cold", stats["first_reports_cold"] == 3, str(stats))
        check("unique total stays 6", stats["unique_reports"] == 6, str(stats))
        check(
            "hot index keeps newest r4-r6",
            list(store._reports.keys()) == ["r4", "r5", "r6"],
            str(list(store._reports.keys())),
        )

        r = await report(client, "/cold", 999, "r1")  # conflicting bucket claim
        body = r.json()
        check("cold r1 re-report is 202", r.status_code == 202, r.text)
        check("cold r1 flagged duplicate", body["duplicate"] is True, str(body))
        check("cold r1 keeps original bucket label", body["bucket"] == "/cold:[100,200)ms", str(body))
        check("cold r1 returns current count 6", body["bucket_count"] == 6, str(body))

        await report(client, "/cold", 160, "r7")
        body2 = (await report(client, "/cold", 150, "r1")).json()
        check("after r7 count=7, cold re-report sees current 7", body2["bucket_count"] == 7, str(body2))

        q = (await client.get("/viz/buckets", params={"route": "/cold"})).json()
        b = bucket(q, "/cold", 1)
        check("histogram bucket count is 7 (duplicates never counted)", b["count"] == 7, str(b))


async def scenario_late_chain() -> None:
    print("\n== 场景 2：首报早已移出内存，迟到链路按原桶/耗时/首报顺序选样 ==")
    settings = Settings(bucket_width_ms=100, max_chains=10, max_first_reports=2)
    async with stack(settings) as (client, store):
        for tid, dur in [
            ("late-old", 110.0),  # seq1 bucket1
            ("fill-a", 120.0),    # seq2
            ("late-new", 190.0),  # seq3 bucket1
            ("fill-b", 130.0),    # seq4
            ("cold-bucket", 250.0),  # seq5 bucket2
        ]:
            await report(client, "/late", dur, tid)
        check(
            "cap=2 -> only fill-b/cold-bucket hot",
            list(store._reports.keys()) == ["fill-b", "cold-bucket"],
            str(list(store._reports.keys())),
        )

        for tid, svc in [("late-old", "old-svc"), ("late-new", "new-svc"), ("cold-bucket", "b2")]:
            r = await chain(client, tid, svc)
            check(f"late chain {tid} accepted", r.status_code == 202, r.text)

        anchor = store._chains["late-new"].report
        check("anchor copy carried on chain with original seq", anchor is not None and anchor.seq == 3, str(anchor))
        check("anchor preserves original duration", anchor.duration_ms == 190.0, str(anchor))
        check("anchor preserves original bucket index", anchor.bucket_index == 1, str(anchor))

        q = (await client.get("/viz/buckets", params={"route": "/late"})).json()
        b1 = bucket(q, "/late", 1)
        s1 = b1["sample"]
        check("bucket1 count = 4", b1["count"] == 4, str(b1))
        check("bucket1 sample = late-new (latest first report seq3)", s1 and s1["trace_id"] == "late-new", str(s1))
        check("sample keeps original duration 190", s1 and s1["duration_ms"] == 190.0, str(s1))
        check("sample keeps first_reported_seq=3", s1 and s1["first_reported_seq"] == 3, str(s1))
        check(
            "sample chain payload is the late chain",
            s1 and [x["service"] for x in s1["chain"]["spans"]] == ["new-svc"],
            str(s1),
        )
        b2 = bucket(q, "/late", 2)
        s2 = b2["sample"]
        check("bucket2 (original bucket) sample = cold-bucket", s2 and s2["trace_id"] == "cold-bucket", str(s2))
        check("bucket2 sample duration 250", s2 and s2["duration_ms"] == 250.0, str(s2))


async def scenario_cold_failure() -> None:
    print("\n== 场景 3：冷库故障 —— 内存重报/查询可用，报错上报可重发 ==")
    settings = Settings(bucket_width_ms=100, max_chains=6, max_first_reports=2)
    flaky = FlakyCold()
    async with stack(settings, cold=flaky) as (client, store):
        for tid in ["hot-1", "hot-2", "warm-3", "hot-4"]:
            r = await report(client, "/fail", 150, tid)
            check(f"setup report {tid}", r.status_code == 202, r.text)
        for tid, svc in [("hot-1", "c1"), ("warm-3", "c3"), ("hot-4", "c4")]:
            await chain(client, tid, svc)

        q0 = (await client.get("/viz/buckets", params={"route": "/fail"})).json()
        check("healthy baseline sample hot-4", bucket(q0, "/fail", 1)["sample"]["trace_id"] == "hot-4")

        flaky.broken = True
        print("    -- injected cold-store outage (read+write raise) --")

        for tid in ("hot-4", "warm-3"):
            r = await report(client, "/fail", 999, tid)
            body = r.json()
            check(f"memory-hit re-report {tid} still 202 duplicate", r.status_code == 202 and body["duplicate"] is True, r.text)
            check(f"memory-hit re-report {tid} current count=4", body.get("bucket_count") == 4, str(body))

        q = await client.get("/viz/buckets", params={"route": "/fail"})
        check("histogram query still HTTP 200", q.status_code == 200, q.text)
        b = bucket(q.json(), "/fail", 1)
        check("query count unchanged 4", b["count"] == 4, str(b))
        check("anchor-backed sample hot-4 still served", b["sample"]["trace_id"] == "hot-4", str(b["sample"]))

        r_cold_dup = await report(client, "/fail", 150, "hot-1")
        check("cold-only re-report errors 503", r_cold_dup.status_code == 503, r_cold_dup.text)
        check("error body names cold_store_unavailable", r_cold_dup.json().get("error") == "cold_store_unavailable", r_cold_dup.text)

        r_new = await report(client, "/fail", 150, "new-outage")
        check("new report during outage errors 503", r_new.status_code == 503, r_new.text)
        stats = (await client.get("/stats")).json()
        check("state unchanged: unique_reports=4", stats["unique_reports"] == 4, str(stats))
        check("state unchanged: hot index still 2", stats["first_reports_in_memory"] == 2, str(stats))
        check("failed trace not in memory index", "new-outage" not in store._reports)
        q2 = (await client.get("/viz/buckets", params={"route": "/fail"})).json()
        check("bucket count still 4 after failed report", bucket(q2, "/fail", 1)["count"] == 4)

        flaky.broken = False
        flaky.fail_write = True
        r_wf = await report(client, "/fail", 150, "write-fail")
        check("write failure returns 503", r_wf.status_code == 503, r_wf.text)
        check("write failure did not count", (await client.get("/stats")).json()["unique_reports"] == 4)

        flaky.fail_write = False
        print("    -- cold store recovered; resending the failed report --")
        r_ok = await report(client, "/fail", 150, "write-fail")
        body = r_ok.json()
        check("resent report accepted 202", r_ok.status_code == 202, r_ok.text)
        check("resent report counted as first report", body["duplicate"] is False and body["counted"] is True, str(body))
        check("resent report bucket_count=5", body["bucket_count"] == 5, str(body))
        r_again = await report(client, "/fail", 150, "write-fail")
        check("repeat of resent trace is duplicate at count 5", r_again.json()["duplicate"] is True and r_again.json()["bucket_count"] == 5)


async def main() -> int:
    print("Gateway histogram cold-tier verification (ASGI, temp SQLite)")
    await scenario_over_limit_rereport()
    await scenario_late_chain()
    await scenario_cold_failure()
    print(f"\n{'='*60}")
    print(f"checks={CHECKS} passed={CHECKS - len(FAILURES)} failed={len(FAILURES)}")
    if FAILURES:
        print("FAILURES:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("ALL SCENARIOS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
