# Gateway latency histogram with chain samples

FastAPI service that ingests gateway latency reports and tracer call chains in
**any arrival order** and serves a bucketed latency histogram where every
bucket carries the **full chain of its latest chain-bearing request**.

## Run

```bash
docker compose up --build      # http://localhost:8000/docs
```

To see the cold tier trigger quickly, lower the first-report cap (the Compose
file interpolates the host environment):

```bash
HISTOGRAM_MAX_FIRST_REPORTS=5 HISTOGRAM_MAX_CHAINS=10 docker compose up --build
```

Configuration (environment):

| variable | default | meaning |
|---|---|---|
| `HISTOGRAM_BUCKET_WIDTH_MS` | `100` | bucket width in milliseconds |
| `HISTOGRAM_MAX_CHAINS` | `100` | how many chains to retain (most recent) |
| `HISTOGRAM_MAX_FIRST_REPORTS` | `1000` | max first-report records kept in the hot in-memory index; older ones spill to the SQLite cold tier |
| `HISTOGRAM_SQLITE_PATH` | unset | explicit SQLite file for the cold tier; unset uses a fresh temporary file per process (removed on shutdown) |
| `HOST_PORT` | `8000` | host port mapped by Compose |

`HISTOGRAM_MAX_REPORTS` and `HISTOGRAM_FIRST_REPORT_MEMORY_LIMIT` are accepted
as aliases for `HISTOGRAM_MAX_FIRST_REPORTS` (the first set variable wins).

Without Docker: `pip install -r requirements.txt` then
`uvicorn app.main:app --port 8000`.

## API

| method | path | purpose |
|---|---|---|
| POST | `/reports` | one gateway report: `{route, duration_ms, trace_id}` |
| POST | `/chains` | one full chain: `{trace_id, payload}` (payload is opaque JSON) |
| GET | `/viz/buckets?route=/a&route=/b` | histogram for one or many routes (omit `route` for all) |
| POST | `/viz/query` | same, routes in a JSON body `{routes: [...]}` |
| GET | `/stats` | report/bucket/chain counters |
| GET | `/healthz` | liveness + configuration |

`/docs` has all schemas, and the two query endpoints can be run from there.

## Semantics

* **Bucketing** — `bucket index = floor(duration_ms / width)` using `Decimal`,
  so exact boundaries (100ms → bucket 1) and sub-ms widths are not distorted by
  binary floating point.
* **Dedup** — the first report for a `trace_id` fixes its route, bucket and
  report order; later reports for the same trace are acked with
  `duplicate=true` and never counted. A re-report of a trace whose first
  report has left the hot index is resolved from the SQLite cold tier and
  still returns the **original bucket** and that bucket's **current count**.
* **Bounded first-report index + SQLite cold tier** — the hot first-report
  index is an ordered map capped by `HISTOGRAM_MAX_FIRST_REPORTS`; it keeps
  the most recent first reports. Every first report is write-through to a
  temporary SQLite database (`app/cold.py`); records evicted from RAM stay
  queryable there. The default database is a unique temp file per process and
  is deleted on shutdown, so **every start begins from empty state** (bucket
  counts are in-memory too). `HISTOGRAM_SQLITE_PATH` pins a file for tests or
  special deployments.
* **Late chains** — a tracer chain can arrive long after its gateway report.
  When the chain is ingested the store resolves the first-report fields from
  memory or SQLite and copies them onto the retained chain (`ChainRecord.report`).
  The late chain therefore participates in sample selection with the
  **original bucket, duration and first-report sequence**, even if the first
  report was evicted from memory. The copy lives and dies with the chain:
  chain eviction drops payload and copy together. A successful cold lookup
  during a query also back-fills the copy.
* **Chain retention** — only the `HISTOGRAM_MAX_CHAINS` most recently received
  chains are kept (LRU by receipt order). Re-delivering a trace refreshes its payload
  and recency instead of consuming a second slot. Eviction only drops chains;
  **bucket counts are never decremented**.
* **Sample selection** — per bucket, among requests whose chain is *still
  retained*, the one with the latest **first report** wins; ties cannot occur
  because report sequence numbers are unique. Buckets with no surviving
  chain-bearing request return `sample: null` while keeping their count.
* **Cold-store failure behaviour** — SQLite errors are wrapped as
  `ColdStoreError`. Report ingestion persists the new row *before* touching
  in-memory state, so a failing read/write makes `POST /reports` return
  `503 {"error":"cold_store_unavailable"}` with **counts, dedup records and
  chain retention unchanged**; after recovery the same report can be resent
  and is counted exactly once. During an outage, duplicate re-reports that
  hit the hot index and histogram queries served from chain anchor copies
  (and hot records) keep working normally; chain ingestion still retains the
  payload and retries resolution later.
* **Atomic multi-route queries** — a query takes one snapshot (counters +
  per-bucket sample candidates) under the store lock, then renders outside it.
  Reports and evictions arriving mid-query are processed normally; the response
  reflects the instant of the snapshot. Snapshot capture is bounded by
  `max_chains` + bucket/cold lookups, so the lock is never held for long.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Covers both arrival orders, duplicate reports, sample selection by first-report
order, eviction (including buckets losing their sample), multi-route atomicity,
and a gated-slow-query test proving ingest/eviction continue during a query.

`tests/test_cold_tier.py` covers the cold-tier feature end to end over the ASGI
API: cap spill to SQLite and `r4-r6` hot retention, cold re-report returning
the original bucket and the current count, a late chain after eviction winning
on the original sequence/duration/bucket, anchor-copy lifecycle with chain
eviction, injected SQLite outages (memory duplicates + queries survive;
failing reports return 503 with no state change; resend after recovery), a
real closed-connection driver failure, and fresh temp-file-per-store startup.

`scripts/verify_cold_tier.py` is a dependency-free (httpx only) transcript
runner for the same three mandated self-tests — over-limit re-report, late
chain, cold-store failure/recovery — with 55 explicit checks:

```bash
python scripts/verify_cold_tier.py
```

`scripts/demo.py` drives a running service through the two arrival orders and
eviction and prints the resulting histogram:

```bash
python scripts/demo.py http://127.0.0.1:8000
```

## Notes / limits

* State is in one process (single-process, no cross-worker sharing); the
  container runs one uvicorn worker. Bucket counts and chain payloads live in
  memory; the SQLite file only holds first-report identity/order records and
  is a per-process temporary file. Horizontal scaling would need a shared store
  and a shared/persistent cold database.
* The hot first-report index is bounded by `HISTOGRAM_MAX_FIRST_REPORTS`;
  memory for first-report records is therefore capped, while the cold SQLite
  table grows with the number of distinct traces seen during the process
  lifetime (temp file, recreated on each start). Chain payload memory is
  still bounded by `HISTOGRAM_MAX_CHAINS`.
* Reports for traces whose chain is evicted stay counted, but those requests
  are no longer eligible as bucket samples (the anchor copy is evicted with
  the chain).
* During a cold-store outage a chain that has no anchor yet and whose report
  was evicted cannot be resolved until the store recovers; queries remain
  available and every anchored/hot sample keeps rendering.
* The chain payload is stored verbatim; its size is bounded only by the HTTP
  request body limit of the server in front of it.
