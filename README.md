# PulseGrid — a mini enterprise data fabric for financial-institution data

**Streaming ingestion → medallion lakehouse → SCD-2 mastering → data-quality
gates → serving API, in pure Python (standard library only, zero installs).**

PulseGrid simulates the data lifecycle behind a financial data platform —
acquisition and ingestion, cleansing, mastering, and distribution — at a
scale you can run on a laptop and read end-to-end in an afternoon. It is
built around the failure modes real feeds actually have: exact duplicates,
out-of-order and late-arriving events, contract violations, schema
evolution, and reference-data changes that must be historised, not
overwritten.

> **All data is synthetic.** Institutions, instruments, ticks and filings are
> generated deterministically from a seed (`pulsegrid/sources.py`) and are
> labelled synthetic in the data itself. No real market data is used.

## Quickstart

```bash
python3 -m pulsegrid run                 # 120k synthetic ticks through the full pipeline
python3 -m pulsegrid run --incremental   # follow-up batch: new + late-arriving ticks
python3 -m pulsegrid report              # lineage, quality scorecard, quarantine
python3 -m pulsegrid quality-report      # compact row counts and latest-run quality
python3 -m pulsegrid serve               # REST API on http://127.0.0.1:8000
```

To open the one-minute gold windows in a spreadsheet, run
`python3 -m pulsegrid export-gold --output windows.csv`. For another database,
put `--db path/to/store.db` before `export-gold`. Each UTF-8 row contains
the symbol, window start (Unix seconds), open, high, low, close, volume and
tick count, sorted by symbol then time. An empty table gives just the header.
Choose a new filename each time to avoid overwriting previous exports.

Requires Python 3.10+. No dependencies. Or with Docker:

```bash
docker compose up --build   # runs the pipeline, then serves the API on :8000
```

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source simulators (synthetic, seeded)"]
        A[Market ticks<br/>duplicates · late · invalid]
        B[Institution CDC<br/>rating / AUM changes]
        C[Security master]
        D[Corporate filings]
    end
    subgraph Bronze["🥉 Bronze — append-only landing"]
        E[(bronze_events<br/>content-hash keyed<br/>replayable)]
    end
    subgraph Silver["🥈 Silver — cleansed & conformed"]
        F[silver_ticks<br/>dedup · watermark]
        G[dim_institution<br/>SCD Type 2]
        H[silver_instruments]
        N[silver_filings]
        Q[(quarantine<br/>dead-letter + reason)]
    end
    subgraph Gold["🥇 Gold — marts"]
        I[gold_ohlcv_1m<br/>1-min OHLCV]
        J[gold_institution_exposure]
        K[gold_quality_scorecard]
    end
    A & B & C & D --> E
    E --> F & G & H & N
    E -->|rejected ticks or stale CDC| Q
    F --> I
    F & G & H --> J
    F & G & H --> R[(quality_results)]
    R --> K
    I & J & K --> L[REST API<br/>/api/v1/*]
    P[run_batch] -.->|counts and checks| M[(runs<br/>run manifest)]
    M -->|lineage| L
    Q -->|reasons and counts| L
```

### Follow one batch in the code

1. Start in [cli.py](pulsegrid/cli.py). The `run` command asks
   [sources.py](pulsegrid/sources.py) for an initial or incremental batch.
2. Follow `PulseGrid.run_batch` in [pipeline.py](pulsegrid/pipeline.py).
   Trace a tick from `_land_bronze` through `_load_ticks` to `_build_gold`.
   If it arrives too late, look for `too_late_beyond_watermark` in quarantine.
   For an institution rating change, follow `_apply_institution_cdc` instead.
3. Check [api.py](pulsegrid/api.py) to see how `/api/v1/lineage` exposes
   the run manifest and `/api/v1/quarantine` groups rejected records by reason.

### Medallion layers

| Layer | What happens | Key guarantee |
|---|---|---|
| **Bronze** | Every delivered record lands append-only with source, batch, ingest timestamp and a SHA-256 content hash as primary key. Schema-on-read: payload stored as JSON, so new upstream fields never break ingestion. | Re-delivery is a no-op → **idempotent, replayable** |
| **Silver** | Type casting, contract validation, dedup, watermark-based late-data handling, SCD-2 mastering of institutions from CDC events. Only unprocessed bronze rows are touched. | **Incremental**: cost is O(new records) |
| **Gold** | 1-minute OHLCV per instrument, institution exposure mart, data-quality scorecard. Rebuilt deterministically from silver each run. | Late data inside the lateness window **corrects published aggregates** |
| **Quarantine** | Records breaking a contract (or arriving beyond the watermark, or in a gate-failed batch) land in a dead-letter table with the exact reason. | Nothing is silently dropped or silently loaded |

### Data contracts & quality gates

Declarative per-record contracts (`pulsegrid/pipeline.py:TICK_CONTRACT`):
not-null, price > 0, volume ≥ 0, known symbol (referential integrity),
sane event timestamp. A batch-level gate quarantines the **entire batch**
if its violation rate exceeds 5% (configurable). Every run also records
cross-table checks — tick uniqueness, referential integrity, exactly one
current SCD-2 version per institution, watermark freshness — into a
queryable quality scorecard.

### Mastering (SCD Type 2)

Institution reference data arrives as CDC-style events. A rating or AUM
change closes the current dimension row (`effective_to`, `is_current=0`)
and opens a new version; unchanged re-deliveries are no-ops; stale
out-of-order CDC events are quarantined for steward review instead of
corrupting the master. Full history is served at
`/api/v1/institutions/{id}/history`.

### Lineage & audit

Every run writes a manifest: run id, batch, status, duration, input
summary, per-layer row counts, duplicates skipped, quarantine counts and
every quality-check result — exposed at `/api/v1/lineage` and via
`python3 -m pulsegrid report`.

For a compact data-quality summary (or machine-readable output), run:

```bash
python3 -m pulsegrid quality-report
python3 -m pulsegrid quality-report --json
```

Both formats show current stored row counts, grouped into bronze, silver
(including all SCD-2 dimension versions) and gold (including the quality
scorecard), with a breakdown by table. Layer totals sum table rows, not
unique source records. They also show the latest run's ID, batch and
status, exact duplicate deliveries skipped at bronze across all entities,
new quarantine records from that run (including stale CDC and gate
failures), and the cumulative quarantine total. On an empty database or
after a rolled-back run, per-run counters are unavailable (`n/a` in the
terminal, `null` in JSON); stored row totals are still reported. The
original `report` command remains available for detailed lineage.

## Results dashboard

![PulseGrid pipeline results dashboard](docs/assets/dashboard.svg)

Generated from the actual pipeline database — KPI totals, 1-minute OHLCV
candlesticks with volume for the most-traded instrument, the medallion
funnel, quarantine breakdown by contract rule, and the gold exposure mart.
Regenerate after any run (standard library only):

```bash
python3 -m pulsegrid.visualize   # writes docs/assets/dashboard.svg
```

## Measured demo run

Real output from this repository (seed 42, Python 3.12.3, Linux x86_64,
4-vCPU shared VM; pipeline time excludes synthetic-data generation):

| Run | Deliveries | Duplicates skipped | Quarantined | Loaded to silver | OHLCV windows | Pipeline time |
|---|---:|---:|---:|---:|---:|---:|
| Initial batch (`run --ticks 120000`) | 123,360 | 2,400 | 960 | 120,000 | 9,032 | 13.6 s |
| **Same batch re-run** (idempotency proof) | 123,360 | 123,360 | 0 | **0** | 9,032 (unchanged) | 4.6 s |
| Incremental batch (`run --incremental`) | 20,760 | 400 | 160 | 20,200 (incl. 200 late) | 11,303 | 4.2 s |

After the three runs: 141,532 bronze events, 140,200 silver ticks, 75
instruments, 100 filings, 37 institution dimension versions (25 current +
12 historised), 1,120 quarantined records with reasons. Injected defects
were exactly accounted for: 2,400 duplicates deduplicated, 960 invalid
records quarantined (across the demo: 374 negative-price, 373 null-price,
373 unknown-symbol), 200 late ticks accepted
inside the 5-minute allowed-lateness window and flagged `is_late`.

## Serving API

```bash
curl localhost:8000/health
# {"status": "ok", "silver_ticks": 140200, "ohlcv_windows": 11303, "quarantined": 1120}

curl 'localhost:8000/api/v1/ohlcv?symbol=SYN0001&limit=2'
# {"data": [{"symbol": "SYN0001", "window_start": 1767605400, "open": 147.9394,
#            "high": 148.5356, "low": 147.5231, "close": 148.5356,
#            "volume": 26992, "tick_count": 12}, ...], "count": 2}

curl localhost:8000/api/v1/institutions/INST-001/history   # SCD-2 versions
curl 'localhost:8000/api/v1/exposure?limit=5'              # exposure mart
curl localhost:8000/api/v1/quality                         # quality scorecard
curl localhost:8000/api/v1/quarantine                      # dead-letter summary
curl localhost:8000/api/v1/lineage                         # run manifests
```

All list endpoints support `limit` (1–500) / `offset` pagination and return
proper status codes (400 invalid pagination, 404 unknown
institution/route, 405 wrong method).

## Tests

```bash
python3 -m unittest discover -s tests -v   # no dependencies
```

Covered: idempotent re-run (counts unchanged), incremental-only processing,
contract quarantine with reasons, whole-batch gate failure, schema
evolution tolerance, watermark late/too-late handling, SCD-2 transitions /
no-op / stale-CDC quarantine, hand-computed OHLCV fixture, API endpoints /
pagination / error codes, run-manifest lineage, and data-quality CLI summaries.
CI runs the suite on
Python 3.10–3.12 (`.github/workflows/ci.yml`).

## Design decisions & trade-offs

- **Content-hash bronze keys** instead of surrogate ingest ids: dedup and
  replay safety fall out of the primary key, at the cost of hashing every
  record (~9k deliveries/sec end-to-end here — fine at this scale).
- **SQLite as the lakehouse**: one file, real SQL, transactions per batch
  (all-or-nothing), zero setup. The layer boundaries and contracts are the
  point; the storage engine is deliberately boring.
- **Gold rebuilt from silver each run** rather than incrementally merged:
  simpler and self-correcting for late data; the rebuild is the first thing
  that would become incremental windowed aggregation at scale.
- **Quarantine over drop-or-load**: bad data is preserved with its reason
  for replay after an upstream fix, and the batch gate stops a broken feed
  from poisoning silver.
- **Standard library only**: `sqlite3`, `hashlib`, `http.server`,
  `unittest`. Anyone can clone and run it; nothing to install, nothing to
  break.

## What this maps to at enterprise scale (roadmap, not claimed experience)

| PulseGrid component | Enterprise equivalent |
|---|---|
| Source simulators + bronze landing | Kafka / Kinesis ingestion into S3/ADLS bronze (Delta/Iceberg) |
| Silver contracts + quarantine | dbt tests / Great Expectations + dead-letter topics |
| SCD-2 mastering from CDC | Debezium CDC into a mastered dimension (dbt snapshots) |
| Gold marts | Snowflake/BigQuery/Databricks marts, incremental models |
| Run manifest + scorecard | Airflow/Dagster lineage, OpenLineage, data-observability tooling |
| REST serving layer | API gateway over the warehouse / feature & data-product APIs |

## Project layout

```
pulsegrid/
  sources.py    deterministic synthetic feeds (duplicates, late, invalid, CDC)
  pipeline.py   bronze/silver/gold, contracts, gates, SCD-2, lineage
  api.py        REST serving layer (stdlib http.server)
  cli.py        run | serve | report | quality-report | reset
tests/          unittest suite
examples/       sample API session
Dockerfile, docker-compose.yml, Makefile, pyproject.toml
```

## License

MIT — see [LICENSE](LICENSE). Built by
[Talha Rehman](https://github.com/sultanofficial717).
