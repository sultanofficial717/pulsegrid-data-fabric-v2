"""Medallion pipeline: bronze -> silver -> gold, with SCD-2 mastering,
data contracts, quality gates, quarantine, watermarks and lineage.

Design invariants
-----------------
* Bronze is append-only and content-addressed (SHA-256 of the canonical
  payload). Re-delivering the same record is a no-op, which is what makes
  the whole pipeline idempotent and replayable.
* Silver only ever processes bronze rows it has not seen (``processed``
  flag), so incremental batches cost O(new records), not O(history).
* A record that breaks its data contract is quarantined with a reason --
  never silently dropped, never silently loaded.
* If a batch's contract-violation rate breaches the quality gate, the
  whole batch is quarantined and the gate failure is recorded.
* Gold marts are rebuilt deterministically from silver each run, so late
  data inside the allowed-lateness window corrects published aggregates.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from dataclasses import dataclass, field

from .sources import SourceBatch

SCHEMA = """
CREATE TABLE IF NOT EXISTS bronze_events (
    record_hash TEXT PRIMARY KEY,
    entity TEXT NOT NULL,
    source TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    ingest_ts INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    processed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_bronze_unprocessed
    ON bronze_events(entity, processed);

CREATE TABLE IF NOT EXISTS silver_instruments (
    symbol TEXT PRIMARY KEY,
    institution_id TEXT NOT NULL,
    asset_class TEXT,
    currency TEXT
);
CREATE TABLE IF NOT EXISTS silver_ticks (
    tick_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    event_ts INTEGER NOT NULL,
    price REAL NOT NULL,
    volume INTEGER NOT NULL,
    source TEXT,
    venue_mic TEXT,
    is_late INTEGER NOT NULL DEFAULT 0,
    record_hash TEXT NOT NULL,
    batch_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticks_symbol_ts ON silver_ticks(symbol, event_ts);
CREATE TABLE IF NOT EXISTS silver_filings (
    filing_id TEXT PRIMARY KEY,
    institution_id TEXT NOT NULL,
    filing_type TEXT,
    period TEXT,
    revenue_usd_m REAL,
    net_income_usd_m REAL
);

-- SCD Type 2 master dimension for institutions.
CREATE TABLE IF NOT EXISTS dim_institution (
    institution_id TEXT NOT NULL,
    name TEXT, sector TEXT, country TEXT, rating TEXT, aum_usd_m REAL,
    effective_from INTEGER NOT NULL,
    effective_to INTEGER,
    is_current INTEGER NOT NULL DEFAULT 1,
    record_hash TEXT NOT NULL,
    PRIMARY KEY (institution_id, effective_from)
);

CREATE TABLE IF NOT EXISTS quarantine (
    record_hash TEXT PRIMARY KEY,
    entity TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    quarantined_ts INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_ohlcv_1m (
    symbol TEXT NOT NULL,
    window_start INTEGER NOT NULL,
    open REAL, high REAL, low REAL, close REAL,
    volume INTEGER, tick_count INTEGER,
    PRIMARY KEY (symbol, window_start)
);
CREATE TABLE IF NOT EXISTS gold_institution_exposure (
    institution_id TEXT PRIMARY KEY,
    name TEXT, sector TEXT, rating TEXT,
    instrument_count INTEGER,
    tick_count INTEGER,
    traded_value REAL
);
CREATE TABLE IF NOT EXISTS gold_quality_scorecard (
    check_name TEXT PRIMARY KEY,
    runs INTEGER, passes INTEGER, pass_rate REAL, last_observed TEXT
);

CREATE TABLE IF NOT EXISTS pipeline_state (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    batch_id TEXT, started_ts INTEGER, finished_ts INTEGER,
    status TEXT, duration_ms INTEGER,
    inputs_json TEXT, counts_json TEXT, checks_json TEXT
);
CREATE TABLE IF NOT EXISTS quality_results (
    run_id TEXT, check_name TEXT, entity TEXT,
    passed INTEGER, observed TEXT, threshold TEXT, details TEXT
);
"""

# Declarative data contracts, evaluated per record before silver load.
TICK_CONTRACT = [
    ("tick_id_not_null", lambda t, ctx: bool(t.get("tick_id"))),
    ("symbol_not_null", lambda t, ctx: bool(t.get("symbol"))),
    ("price_not_null", lambda t, ctx: t.get("price") is not None),
    ("price_positive", lambda t, ctx: isinstance(t.get("price"), (int, float))
     and t["price"] > 0),
    ("volume_non_negative", lambda t, ctx: isinstance(t.get("volume"), int)
     and t["volume"] >= 0),
    ("symbol_known", lambda t, ctx: t.get("symbol") in ctx["symbols"]),
    ("event_ts_sane", lambda t, ctx: isinstance(t.get("event_ts"), int)
     and 0 < t["event_ts"] < 4102444800),  # before 2100-01-01
]


def record_hash(entity: str, payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                           default=str)
    return hashlib.sha256(f"{entity}:{canonical}".encode()).hexdigest()


@dataclass
class RunResult:
    run_id: str
    batch_id: str
    status: str
    duration_ms: int
    counts: dict = field(default_factory=dict)
    checks: list = field(default_factory=list)


class PulseGrid:
    def __init__(self, db_path: str = "pulsegrid.db",
                 allowed_lateness_seconds: int = 300,
                 max_violation_rate: float = 0.05):
        self.db_path = db_path
        self.allowed_lateness = allowed_lateness_seconds
        self.max_violation_rate = max_violation_rate
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self):
        self.conn.close()

    # -- state helpers -----------------------------------------------------
    def _get_state(self, key, default=None):
        row = self.conn.execute(
            "SELECT value FROM pipeline_state WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def _set_state(self, key, value):
        self.conn.execute(
            "INSERT INTO pipeline_state(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)))

    def watermark(self) -> int:
        return int(self._get_state("tick_watermark", 0))

    # -- bronze ------------------------------------------------------------
    def _land_bronze(self, entity: str, rows: list[dict], batch_id: str,
                     source: str) -> tuple[int, int]:
        """Append to bronze. Returns (landed, duplicates_skipped)."""
        now = int(time.time())
        payload = [
            (record_hash(entity, r), entity, source, batch_id, now,
             json.dumps(r, sort_keys=True, default=str))
            for r in rows
        ]
        before = self.conn.total_changes
        self.conn.executemany(
            "INSERT OR IGNORE INTO bronze_events"
            "(record_hash,entity,source,batch_id,ingest_ts,payload_json) "
            "VALUES(?,?,?,?,?,?)", payload)
        landed = self.conn.total_changes - before
        return landed, len(rows) - landed

    def _unprocessed(self, entity: str) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM bronze_events WHERE entity=? AND processed=0",
            (entity,)).fetchall()

    def _mark_processed(self, entity: str):
        # Every unprocessed row of the entity was just handled (loaded or
        # quarantined), so one set-based update replaces N row updates.
        self.conn.execute(
            "UPDATE bronze_events SET processed=1 "
            "WHERE entity=? AND processed=0", (entity,))

    def _quarantine(self, entity, batch_id, reason, payload, h):
        self.conn.execute(
            "INSERT OR IGNORE INTO quarantine"
            "(record_hash,entity,batch_id,reason,payload_json,quarantined_ts) "
            "VALUES(?,?,?,?,?,?)",
            (h, entity, batch_id, reason,
             json.dumps(payload, sort_keys=True, default=str), int(time.time())))

    # -- silver ------------------------------------------------------------
    def _load_instruments(self) -> int:
        rows = self._unprocessed("instrument")
        data = [json.loads(r["payload_json"]) for r in rows]
        self.conn.executemany(
            "INSERT INTO silver_instruments VALUES(?,?,?,?) "
            "ON CONFLICT(symbol) DO UPDATE SET institution_id=excluded.institution_id,"
            "asset_class=excluded.asset_class,currency=excluded.currency",
            [(d["symbol"], d["institution_id"], d.get("asset_class"),
              d.get("currency")) for d in data])
        self._mark_processed("instrument")
        return len(rows)

    def _apply_institution_cdc(self, batch_id: str) -> dict:
        """SCD Type 2 mastering driven by CDC-style change events."""
        rows = self._unprocessed("institution_cdc")
        events = sorted(
            ((json.loads(r["payload_json"]), r["record_hash"]) for r in rows),
            key=lambda x: (x[0]["institution_id"], x[0]["effective_ts"]))
        inserted = updated = noop = 0
        for ev, h in events:
            current = self.conn.execute(
                "SELECT * FROM dim_institution WHERE institution_id=? "
                "AND is_current=1", (ev["institution_id"],)).fetchone()
            attrs = (ev.get("name"), ev.get("sector"), ev.get("country"),
                     ev.get("rating"), ev.get("aum_usd_m"))
            if current is None:
                self.conn.execute(
                    "INSERT OR IGNORE INTO dim_institution VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (ev["institution_id"], *attrs, ev["effective_ts"], None, 1, h))
                inserted += 1
                continue
            current_attrs = (current["name"], current["sector"],
                             current["country"], current["rating"],
                             current["aum_usd_m"])
            if current_attrs == attrs:
                noop += 1
                continue
            if ev["effective_ts"] <= current["effective_from"]:
                # Out-of-order CDC older than the current version: keep the
                # master stable and quarantine for steward review.
                self._quarantine("institution_cdc", batch_id,
                                 "stale_cdc_event", ev, h)
                continue
            self.conn.execute(
                "UPDATE dim_institution SET effective_to=?, is_current=0 "
                "WHERE institution_id=? AND is_current=1",
                (ev["effective_ts"], ev["institution_id"]))
            self.conn.execute(
                "INSERT OR IGNORE INTO dim_institution VALUES(?,?,?,?,?,?,?,?,?,?)",
                (ev["institution_id"], *attrs, ev["effective_ts"], None, 1, h))
            updated += 1
        self._mark_processed("institution_cdc")
        return {"scd2_inserted": inserted, "scd2_new_versions": updated,
                "scd2_noop": noop}

    def _load_filings(self) -> int:
        rows = self._unprocessed("filing")
        data = [json.loads(r["payload_json"]) for r in rows]
        self.conn.executemany(
            "INSERT OR REPLACE INTO silver_filings VALUES(?,?,?,?,?,?)",
            [(d["filing_id"], d["institution_id"], d.get("filing_type"),
              d.get("period"), d.get("revenue_usd_m"),
              d.get("net_income_usd_m")) for d in data])
        self._mark_processed("filing")
        return len(rows)

    def _load_ticks(self, batch_id: str, checks: list) -> dict:
        rows = self._unprocessed("tick")
        symbols = {r["symbol"] for r in self.conn.execute(
            "SELECT symbol FROM silver_instruments")}
        ctx = {"symbols": symbols}
        watermark = self.watermark()
        valid, quarantined, late, too_late = [], 0, 0, 0
        violations: dict[str, int] = {}
        parsed = [(json.loads(r["payload_json"]), r["record_hash"]) for r in rows]

        for tick, h in parsed:
            failed = [name for name, fn in TICK_CONTRACT if not fn(tick, ctx)]
            if failed:
                for name in failed:
                    violations[name] = violations.get(name, 0) + 1
                self._quarantine("tick", batch_id,
                                 "contract:" + ",".join(failed), tick, h)
                quarantined += 1
                continue
            if watermark and tick["event_ts"] < watermark - self.allowed_lateness:
                self._quarantine("tick", batch_id, "too_late_beyond_watermark",
                                 tick, h)
                quarantined += 1
                too_late += 1
                continue
            is_late = 1 if watermark and tick["event_ts"] < watermark else 0
            late += is_late
            valid.append((tick, h, is_late))

        total = len(parsed)
        violation_rate = (quarantined / total) if total else 0.0
        gate_passed = violation_rate <= self.max_violation_rate
        checks.append({
            "check_name": "batch_violation_rate_gate", "entity": "tick",
            "passed": gate_passed,
            "observed": f"{violation_rate:.4f}",
            "threshold": f"<= {self.max_violation_rate}",
            "details": f"{quarantined}/{total} records quarantined",
        })
        for name, count in sorted(violations.items()):
            checks.append({
                "check_name": f"contract:{name}", "entity": "tick",
                "passed": False, "observed": str(count),
                "threshold": "0", "details": "records quarantined",
            })

        loaded = 0
        if gate_passed:
            before = self.conn.total_changes
            self.conn.executemany(
                "INSERT OR IGNORE INTO silver_ticks VALUES(?,?,?,?,?,?,?,?,?,?)",
                [(t["tick_id"], t["symbol"], t["event_ts"], t["price"],
                  t["volume"], t.get("source"), t.get("venue_mic"), is_late,
                  h, batch_id) for t, h, is_late in valid])
            loaded = self.conn.total_changes - before
            if valid:
                new_watermark = max(watermark,
                                    max(t["event_ts"] for t, _, _ in valid))
                self._set_state("tick_watermark", new_watermark)
        else:
            # Quality gate tripped: quarantine the entire batch, load nothing.
            for tick, h, _ in valid:
                self._quarantine("tick", batch_id, "batch_gate_failed", tick, h)
            quarantined += len(valid)
            valid = []

        self._mark_processed("tick")
        return {"ticks_seen": total, "ticks_loaded": loaded,
                "ticks_quarantined": quarantined, "ticks_late_accepted": late,
                "ticks_too_late": too_late, "gate_passed": gate_passed,
                "violation_rate": round(violation_rate, 4)}

    # -- gold --------------------------------------------------------------
    def _build_gold(self) -> dict:
        self.conn.execute("DELETE FROM gold_ohlcv_1m")
        rows = self.conn.execute(
            "SELECT symbol, event_ts, price, volume FROM silver_ticks "
            "ORDER BY symbol, event_ts, tick_id").fetchall()
        windows: dict[tuple, dict] = {}
        for r in rows:
            window = (r["event_ts"] // 60) * 60
            key = (r["symbol"], window)
            w = windows.get(key)
            if w is None:
                windows[key] = {"open": r["price"], "high": r["price"],
                                "low": r["price"], "close": r["price"],
                                "volume": r["volume"], "count": 1}
            else:
                w["high"] = max(w["high"], r["price"])
                w["low"] = min(w["low"], r["price"])
                w["close"] = r["price"]  # rows are time-ordered
                w["volume"] += r["volume"]
                w["count"] += 1
        self.conn.executemany(
            "INSERT INTO gold_ohlcv_1m VALUES(?,?,?,?,?,?,?,?)",
            [(sym, win, w["open"], w["high"], w["low"], w["close"],
              w["volume"], w["count"]) for (sym, win), w in windows.items()])

        self.conn.execute("DELETE FROM gold_institution_exposure")
        self.conn.execute("""
            INSERT INTO gold_institution_exposure
            SELECT d.institution_id, d.name, d.sector, d.rating,
                   COUNT(DISTINCT i.symbol), COUNT(t.tick_id),
                   COALESCE(SUM(t.price * t.volume), 0)
            FROM dim_institution d
            LEFT JOIN silver_instruments i
                   ON i.institution_id = d.institution_id
            LEFT JOIN silver_ticks t ON t.symbol = i.symbol
            WHERE d.is_current = 1
            GROUP BY d.institution_id
        """)
        return {"gold_ohlcv_windows": len(windows)}

    def _quality_checks(self, counts: dict, checks: list):
        """Cross-table checks recorded on every run (freshness, integrity,
        uniqueness, row-count sanity)."""
        dup = self.conn.execute(
            "SELECT COUNT(*) c FROM (SELECT tick_id FROM silver_ticks "
            "GROUP BY tick_id HAVING COUNT(*) > 1)").fetchone()["c"]
        checks.append({"check_name": "silver_tick_uniqueness", "entity": "tick",
                       "passed": dup == 0, "observed": str(dup),
                       "threshold": "0", "details": "duplicate tick_ids"})
        orphans = self.conn.execute(
            "SELECT COUNT(*) c FROM silver_ticks t LEFT JOIN "
            "silver_instruments i ON i.symbol = t.symbol "
            "WHERE i.symbol IS NULL").fetchone()["c"]
        checks.append({"check_name": "tick_referential_integrity",
                       "entity": "tick", "passed": orphans == 0,
                       "observed": str(orphans), "threshold": "0",
                       "details": "ticks with unknown symbol"})
        current = self.conn.execute(
            "SELECT COUNT(*) c FROM dim_institution WHERE is_current=1"
        ).fetchone()["c"]
        multi = self.conn.execute(
            "SELECT COUNT(*) c FROM (SELECT institution_id FROM "
            "dim_institution WHERE is_current=1 GROUP BY institution_id "
            "HAVING COUNT(*) > 1)").fetchone()["c"]
        checks.append({"check_name": "scd2_single_current_version",
                       "entity": "institution", "passed": multi == 0,
                       "observed": f"{current} current, {multi} duplicated",
                       "threshold": "exactly 1 current per institution",
                       "details": ""})
        checks.append({"check_name": "freshness_watermark", "entity": "tick",
                       "passed": self.watermark() > 0,
                       "observed": str(self.watermark()),
                       "threshold": "> 0", "details": "max event_ts loaded"})

    def _record_quality(self, run_id: str, checks: list):
        self.conn.executemany(
            "INSERT INTO quality_results VALUES(?,?,?,?,?,?,?)",
            [(run_id, c["check_name"], c["entity"], int(c["passed"]),
              c["observed"], c["threshold"], c["details"]) for c in checks])
        self.conn.execute("DELETE FROM gold_quality_scorecard")
        self.conn.execute("""
            INSERT INTO gold_quality_scorecard
            SELECT check_name, COUNT(*), SUM(passed),
                   ROUND(AVG(passed), 4),
                   (SELECT observed FROM quality_results q2
                    WHERE q2.check_name = q.check_name
                    ORDER BY rowid DESC LIMIT 1)
            FROM quality_results q GROUP BY check_name
        """)

    # -- orchestration -----------------------------------------------------
    def run_batch(self, batch: SourceBatch) -> RunResult:
        run_id = uuid.uuid4().hex[:12]
        started = time.time()
        counts: dict = {}
        checks: list = []
        try:
            with self.conn:  # single transaction: all-or-nothing per batch
                for entity, rows, source in [
                    ("institution_cdc", batch.institutions_cdc, "crm-cdc"),
                    ("instrument", batch.instruments, "security-master"),
                    ("tick", batch.ticks, "market-feed"),
                    ("filing", batch.filings, "filings-service"),
                ]:
                    landed, dupes = self._land_bronze(entity, rows,
                                                      batch.batch_id, source)
                    counts[f"bronze_{entity}_landed"] = landed
                    counts[f"bronze_{entity}_duplicates_skipped"] = dupes
                counts["instruments_loaded"] = self._load_instruments()
                counts.update(self._apply_institution_cdc(batch.batch_id))
                counts["filings_loaded"] = self._load_filings()
                counts.update(self._load_ticks(batch.batch_id, checks))
                counts.update(self._build_gold())
                self._quality_checks(counts, checks)
                self._record_quality(run_id, checks)
                status = "success" if counts.get("gate_passed", True) \
                    else "gate_failed"
                duration_ms = int((time.time() - started) * 1000)
                counts["silver_ticks_total"] = self.conn.execute(
                    "SELECT COUNT(*) c FROM silver_ticks").fetchone()["c"]
                counts["quarantine_total"] = self.conn.execute(
                    "SELECT COUNT(*) c FROM quarantine").fetchone()["c"]
                self.conn.execute(
                    "INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?)",
                    (run_id, batch.batch_id, int(started), int(time.time()),
                     status, duration_ms,
                     json.dumps({"batch_id": batch.batch_id,
                                 "injected": batch.injected}),
                     json.dumps(counts), json.dumps(checks)))
            return RunResult(run_id, batch.batch_id, status, duration_ms,
                             counts, checks)
        except Exception:
            duration_ms = int((time.time() - started) * 1000)
            with self.conn:
                self.conn.execute(
                    "INSERT INTO runs VALUES(?,?,?,?,?,?,?,?,?)",
                    (run_id, batch.batch_id, int(started), int(time.time()),
                     "failed", duration_ms, json.dumps({"batch_id": batch.batch_id}),
                     json.dumps(counts), json.dumps(checks)))
            raise

    # -- read models for API / report --------------------------------------
    def query(self, sql: str, params=()) -> list[dict]:
        return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def table_counts(self) -> dict:
        tables = ["bronze_events", "silver_ticks", "silver_instruments",
                  "silver_filings", "dim_institution", "quarantine",
                  "gold_ohlcv_1m", "gold_institution_exposure", "runs"]
        return {t: self.conn.execute(f"SELECT COUNT(*) c FROM {t}")
                .fetchone()["c"] for t in tables}

    def quality_report(self) -> dict:
        """Return layer row totals and counters from the latest run manifest."""
        layer_tables = {
            "bronze": ("bronze_events",),
            "silver": ("silver_ticks", "silver_instruments", "silver_filings",
                       "dim_institution"),
            "gold": ("gold_ohlcv_1m", "gold_institution_exposure",
                     "gold_quality_scorecard"),
        }
        # One read snapshot for the row totals and manifests, even if a batch
        # finishes while a separate CLI process is reading the database.
        fields = [f"(SELECT COUNT(*) FROM {table}) AS {table}"
                  for tables in layer_tables.values() for table in tables]
        fields.append("(SELECT COUNT(*) FROM quarantine) AS quarantined_total")
        row = self.query(f"""
            WITH latest AS (SELECT rowid, * FROM runs ORDER BY rowid DESC LIMIT 1)
            SELECT {', '.join(fields)},
                latest.run_id, latest.batch_id, latest.status, latest.counts_json,
                (SELECT counts_json FROM runs
                 WHERE rowid < latest.rowid AND status IN ('success', 'gate_failed')
                 ORDER BY rowid DESC LIMIT 1) AS previous_counts_json
            FROM (SELECT 1) LEFT JOIN latest ON 1 = 1
        """)[0]
        layers = {}
        for layer, tables in layer_tables.items():
            counts = {table: row[table] for table in tables}
            layers[layer] = {"total": sum(counts.values()), "tables": counts}

        latest_run = None
        duplicates = quarantined = None
        if row["run_id"] is not None:
            latest_run = {key: row[key] for key in ("run_id", "batch_id", "status")}
            # Failed transactions roll back their changes; do not present
            # partial counters from their manifests as committed results.
            if row["status"] in ("success", "gate_failed"):
                counts = json.loads(row["counts_json"])
                duplicates = sum(value for key, value in counts.items()
                                 if key.startswith("bronze_")
                                 and key.endswith("_duplicates_skipped"))
                previous = json.loads(row["previous_counts_json"] or "{}")
                quarantined = counts["quarantine_total"] - previous.get("quarantine_total", 0)
        return {"layers": layers, "latest_run": latest_run,
                "duplicates_skipped": duplicates, "quarantined_this_run": quarantined,
                "quarantined_total": row["quarantined_total"]}
