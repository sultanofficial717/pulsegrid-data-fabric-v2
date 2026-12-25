"""PulseGrid test suite -- stdlib unittest, no external dependencies."""
import contextlib
import csv
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pulsegrid.api import PulseGridAPI
from pulsegrid.cli import main as cli_main
from pulsegrid.pipeline import PulseGrid
from pulsegrid.sources import (SESSION_START, SourceBatch, generate_batch,
                               generate_incremental_batch)


def small_batch(ticks, batch_id="test-batch"):
    return SourceBatch(
        batch_id=batch_id,
        institutions_cdc=[{
            "institution_id": "INST-001", "name": "Synthetic Bank",
            "sector": "Banking", "country": "PK", "rating": "A",
            "aum_usd_m": 1000.0, "op": "I",
            "effective_ts": SESSION_START - 86400}],
        instruments=[{"symbol": "SYN0001", "institution_id": "INST-001",
                      "asset_class": "Equity", "currency": "USD",
                      "base_price": 100.0}],
        ticks=ticks,
        filings=[],
    )


def tick(tick_id, ts, price, volume=10, symbol="SYN0001"):
    return {"tick_id": tick_id, "symbol": symbol, "event_ts": ts,
            "price": price, "volume": volume, "source": "test"}


class PulseGridTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "test.db")
        self.grid = PulseGrid(self.db)

    def tearDown(self):
        self.grid.close()
        self.tmp.cleanup()


class TestIdempotency(PulseGridTestCase):
    def test_export_gold_empty_and_populated(self):
        output = os.path.join(self.tmp.name, "minute windows.csv")
        args = ["--db", self.db, "export-gold", "--output", output]
        header = ["symbol", "window_start", "open", "high", "low", "close",
                  "volume", "tick_count"]
        self.assertEqual(cli_main(args), 0)
        with open(output, encoding="utf-8", newline="") as stream:
            self.assertEqual(list(csv.reader(stream)), [header])

        self.grid.run_batch(small_batch([
            tick("T2", SESSION_START + 62, 104.0, volume=7),
            tick("T1", SESSION_START + 5, 101.0, volume=3),
        ]))
        os.remove(output)
        self.assertEqual(cli_main(args), 0)
        with open(output, encoding="utf-8", newline="") as stream:
            rows = list(csv.reader(stream))
        self.assertEqual(rows, [header,
            ["SYN0001", str(SESSION_START), "101.0", "101.0", "101.0", "101.0", "3", "1"],
            ["SYN0001", str(SESSION_START + 60), "104.0", "104.0", "104.0", "104.0", "7", "1"],
        ])
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(cli_main(args), 1)
        self.assertIn("Could not export gold windows", errors.getvalue())
        with open(output, encoding="utf-8", newline="") as stream:
            self.assertEqual(list(csv.reader(stream)), rows)

    def test_rerun_same_batch_is_noop(self):
        batch = generate_batch(seed=7, ticks=2000)
        first = self.grid.run_batch(batch)
        counts_after_first = self.grid.table_counts()
        second = self.grid.run_batch(batch)
        self.assertEqual(second.counts["ticks_seen"], 0)
        self.assertEqual(second.counts["bronze_tick_landed"], 0)
        self.assertGreater(second.counts["bronze_tick_duplicates_skipped"], 0)
        after = self.grid.table_counts()
        for table in ("silver_ticks", "quarantine", "gold_ohlcv_1m",
                      "dim_institution"):
            self.assertEqual(after[table], counts_after_first[table], table)
        self.assertEqual(first.status, "success")

    def test_incremental_batch_only_processes_new_records(self):
        self.grid.run_batch(generate_batch(seed=42, ticks=3000))
        result = self.grid.run_batch(
            generate_incremental_batch(ticks=1000, late_ticks=50))
        self.assertGreater(result.counts["ticks_loaded"], 900)
        self.assertEqual(result.counts["ticks_late_accepted"], 50)
        self.assertEqual(result.counts["ticks_too_late"], 0)


class TestContractsAndQuarantine(PulseGridTestCase):
    def test_invalid_records_quarantined_with_reasons(self):
        ticks = [tick(f"T{i}", SESSION_START + i, 100.0) for i in range(100)]
        ticks.append(tick("BAD1", SESSION_START, -5.0))            # price <= 0
        ticks.append(tick("BAD2", SESSION_START, 100.0,
                          symbol="NOPE"))                          # unknown symbol
        ticks.append(tick("BAD3", SESSION_START, None))            # null price
        result = self.grid.run_batch(small_batch(ticks))
        self.assertEqual(result.counts["ticks_loaded"], 100)
        self.assertEqual(result.counts["ticks_quarantined"], 3)
        reasons = {r["reason"] for r in self.grid.query(
            "SELECT reason FROM quarantine")}
        self.assertTrue(any("price_positive" in r for r in reasons))
        self.assertTrue(any("symbol_known" in r for r in reasons))
        self.assertTrue(any("price_not_null" in r for r in reasons))

    def test_quality_gate_quarantines_whole_bad_batch(self):
        ticks = [tick(f"T{i}", SESSION_START + i, -1.0) for i in range(50)]
        ticks += [tick(f"G{i}", SESSION_START + i, 100.0) for i in range(10)]
        result = self.grid.run_batch(small_batch(ticks))
        self.assertEqual(result.status, "gate_failed")
        self.assertEqual(result.counts["ticks_loaded"], 0)
        self.assertEqual(self.grid.table_counts()["silver_ticks"], 0)
        reasons = {r["reason"] for r in self.grid.query(
            "SELECT reason FROM quarantine")}
        self.assertIn("batch_gate_failed", reasons)

    def test_schema_evolution_new_field_tolerated(self):
        t = tick("T1", SESSION_START, 100.0)
        t["venue_mic"] = "XKAR"
        t["brand_new_upstream_field"] = {"nested": True}
        result = self.grid.run_batch(small_batch([t]))
        self.assertEqual(result.counts["ticks_loaded"], 1)
        row = self.grid.query("SELECT venue_mic FROM silver_ticks")[0]
        self.assertEqual(row["venue_mic"], "XKAR")


class TestWatermark(PulseGridTestCase):
    def test_too_late_tick_quarantined_late_within_window_accepted(self):
        base = [tick(f"T{i}", SESSION_START + 3600 + i, 100.0)
                for i in range(50)]
        self.grid.run_batch(small_batch(base))
        watermark = self.grid.watermark()
        late_ok = tick("LATE-OK", watermark - 120, 101.0)     # 2 min late
        too_late = tick("TOO-LATE", watermark - 3600, 101.0)  # 1 hour late
        filler = [tick(f"N{i}", watermark + 60 + i, 100.0) for i in range(50)]
        result = self.grid.run_batch(
            small_batch(filler + [late_ok, too_late], "batch-2"))
        self.assertEqual(result.counts["ticks_late_accepted"], 1)
        self.assertEqual(result.counts["ticks_too_late"], 1)
        ids = {r["tick_id"] for r in self.grid.query(
            "SELECT tick_id FROM silver_ticks")}
        self.assertIn("LATE-OK", ids)
        self.assertNotIn("TOO-LATE", ids)


class TestSCD2(PulseGridTestCase):
    def test_rating_change_creates_new_version(self):
        batch = small_batch([tick("T1", SESSION_START, 100.0)])
        batch.institutions_cdc.append({
            "institution_id": "INST-001", "name": "Synthetic Bank",
            "sector": "Banking", "country": "PK", "rating": "BBB",
            "aum_usd_m": 900.0, "op": "U", "effective_ts": SESSION_START})
        self.grid.run_batch(batch)
        history = self.grid.query(
            "SELECT rating, effective_from, effective_to, is_current "
            "FROM dim_institution ORDER BY effective_from")
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0]["rating"], "A")
        self.assertEqual(history[0]["effective_to"], SESSION_START)
        self.assertEqual(history[0]["is_current"], 0)
        self.assertEqual(history[1]["rating"], "BBB")
        self.assertIsNone(history[1]["effective_to"])
        self.assertEqual(history[1]["is_current"], 1)

    def test_unchanged_cdc_is_noop_and_stale_event_quarantined(self):
        batch = small_batch([tick("T1", SESSION_START, 100.0)])
        self.grid.run_batch(batch)
        again = small_batch([], "batch-2")
        again.institutions_cdc = [{
            "institution_id": "INST-001", "name": "Synthetic Bank",
            "sector": "Banking", "country": "PK", "rating": "A",
            "aum_usd_m": 1000.0, "op": "U",
            "effective_ts": SESSION_START + 100}]  # same attrs -> noop
        result = self.grid.run_batch(again)
        self.assertEqual(result.counts["scd2_noop"], 1)
        stale = small_batch([], "batch-3")
        stale.institutions_cdc = [{
            "institution_id": "INST-001", "name": "Synthetic Bank",
            "sector": "Banking", "country": "PK", "rating": "CCC",
            "aum_usd_m": 1.0, "op": "U",
            "effective_ts": SESSION_START - 90000}]  # older than current
        self.grid.run_batch(stale)
        reasons = {r["reason"] for r in self.grid.query(
            "SELECT reason FROM quarantine")}
        self.assertIn("stale_cdc_event", reasons)
        current = self.grid.query(
            "SELECT rating FROM dim_institution WHERE is_current=1")
        self.assertEqual(current[0]["rating"], "A")


class TestGoldOHLCV(PulseGridTestCase):
    def test_ohlcv_hand_computed_fixture(self):
        # One minute window, delivered out of order on purpose.
        ticks = [
            tick("T3", SESSION_START + 30, 105.0, volume=3),   # high
            tick("T1", SESSION_START + 5, 100.0, volume=10),   # open
            tick("T4", SESSION_START + 50, 102.0, volume=7),   # close
            tick("T2", SESSION_START + 20, 98.0, volume=5),    # low
            tick("T5", SESSION_START + 65, 103.0, volume=1),   # next window
        ]
        self.grid.run_batch(small_batch(ticks))
        rows = self.grid.query(
            "SELECT * FROM gold_ohlcv_1m ORDER BY window_start")
        self.assertEqual(len(rows), 2)
        w = rows[0]
        self.assertEqual((w["open"], w["high"], w["low"], w["close"]),
                         (100.0, 105.0, 98.0, 102.0))
        self.assertEqual(w["volume"], 25)
        self.assertEqual(w["tick_count"], 4)
        self.assertEqual(rows[1]["open"], 103.0)


class TestAPI(PulseGridTestCase):
    def setUp(self):
        super().setUp()
        self.grid.run_batch(generate_batch(seed=3, ticks=1500))
        self.grid.close()
        self.api = PulseGridAPI(self.db)

    def tearDown(self):
        self.tmp.cleanup()

    def test_health(self):
        status, body = self.api.handle("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "ok")
        self.assertGreater(body["silver_ticks"], 0)

    def test_ohlcv_pagination_and_symbol_filter(self):
        status, body = self.api.handle("GET", "/api/v1/ohlcv?limit=5&offset=0")
        self.assertEqual(status, 200)
        self.assertEqual(body["count"], 5)
        symbol = body["data"][0]["symbol"]
        status, body = self.api.handle(
            "GET", f"/api/v1/ohlcv?symbol={symbol}&limit=500")
        self.assertTrue(all(r["symbol"] == symbol for r in body["data"]))

    def test_institution_history_and_404(self):
        status, body = self.api.handle("GET", "/api/v1/institutions")
        self.assertEqual(status, 200)
        self.assertEqual(body["count"], 25)
        status, _ = self.api.handle(
            "GET", "/api/v1/institutions/INST-999/history")
        self.assertEqual(status, 404)

    def test_quality_lineage_quarantine_endpoints(self):
        for path in ("/api/v1/quality", "/api/v1/lineage",
                     "/api/v1/quarantine", "/api/v1/exposure"):
            status, body = self.api.handle("GET", path)
            self.assertEqual(status, 200, path)
            self.assertGreater(body["count"], 0, path)

    def test_bad_pagination_and_method(self):
        self.assertEqual(self.api.handle("GET", "/api/v1/ohlcv?limit=0")[0],
                         400)
        self.assertEqual(self.api.handle("GET", "/api/v1/ohlcv?limit=x")[0],
                         400)
        self.assertEqual(self.api.handle("POST", "/health")[0], 405)
        self.assertEqual(self.api.handle("GET", "/nope")[0], 404)


class TestLineage(PulseGridTestCase):
    def test_run_manifest_recorded(self):
        result = self.grid.run_batch(generate_batch(seed=5, ticks=1000))
        rows = self.grid.query("SELECT * FROM runs")
        self.assertEqual(len(rows), 1)
        counts = json.loads(rows[0]["counts_json"])
        self.assertEqual(counts["silver_ticks_total"],
                         result.counts["silver_ticks_total"])
        checks = json.loads(rows[0]["checks_json"])
        self.assertTrue(any(c["check_name"] == "batch_violation_rate_gate"
                            for c in checks))


class TestQualityReport(PulseGridTestCase):
    def report(self, as_json=True):
        args = ["--db", self.db, "quality-report"]
        if as_json:
            args.append("--json")
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(cli_main(args), 0)
        return json.loads(output.getvalue()) if as_json else output.getvalue()

    def test_empty_database(self):
        report = self.report()
        self.assertIsNone(report["latest_run"])
        self.assertIsNone(report["duplicates_skipped"])
        self.assertIsNone(report["quarantined_this_run"])
        self.assertEqual(report["quarantined_total"], 0)
        for layer in report["layers"].values():
            self.assertEqual(layer["total"], 0)
        self.assertIn("No runs recorded", self.report(as_json=False))

    def test_summary_counts_and_text(self):
        ticks = [tick(f"T{i}", SESSION_START + i, 100.0) for i in range(25)]
        batch = small_batch(ticks + [ticks[0], tick("BAD", SESSION_START, -1.0)])
        result = self.grid.run_batch(batch)
        report = self.report()
        self.assertEqual(report["latest_run"]["run_id"], result.run_id)
        self.assertEqual(report["layers"]["bronze"]["total"], 28)
        self.assertEqual(report["layers"]["silver"]["total"], 27)
        self.assertEqual(report["layers"]["gold"]["tables"], {
            "gold_ohlcv_1m": 1, "gold_institution_exposure": 1,
            "gold_quality_scorecard": 6,
        })
        self.assertEqual(report["layers"]["gold"]["total"], 8)
        self.assertEqual(report["duplicates_skipped"], 1)
        self.assertEqual(report["quarantined_this_run"], 1)
        self.assertEqual(report["quarantined_total"], 1)
        output = self.report(as_json=False)
        for label in ("Bronze: 28", "Silver: 27", "Gold: 8",
                      "Duplicates skipped (latest run): 1",
                      "Quarantined (latest run): 1", "Quarantine total: 1"):
            self.assertIn(label, output)

    def test_replay_same_second_uses_latest_manifest(self):
        ticks = [tick(f"T{i}", SESSION_START + i, 100.0) for i in range(25)]
        batch = small_batch(ticks + [tick("BAD", SESSION_START, -1.0)])
        with patch("pulsegrid.pipeline.time.time", return_value=SESSION_START):
            self.grid.run_batch(batch)
            replay = self.grid.run_batch(batch)
        report = self.report()
        self.assertEqual(report["latest_run"]["run_id"], replay.run_id)
        self.assertEqual(report["duplicates_skipped"], 28)
        self.assertEqual(report["quarantined_this_run"], 0)
        self.assertEqual(report["quarantined_total"], 1)

    def test_gate_failure_and_failed_transaction(self):
        batch = small_batch([tick("BAD", SESSION_START, -1.0),
                             tick("GOOD", SESSION_START, 100.0)])
        result = self.grid.run_batch(batch)
        report = self.report()
        self.assertEqual(report["latest_run"]["status"], "gate_failed")
        self.assertEqual(report["quarantined_this_run"], 2)
        self.assertEqual(report["quarantined_total"], 2)
        self.assertEqual(report["layers"]["silver"]["tables"]["silver_ticks"], 0)

        with patch.object(self.grid, "_build_gold", side_effect=RuntimeError("test")):
            with self.assertRaises(RuntimeError):
                self.grid.run_batch(small_batch([
                    tick("OTHER", SESSION_START, -2.0)], "failed-batch"))
        failed = self.report()
        self.assertNotEqual(failed["latest_run"]["run_id"], result.run_id)
        self.assertEqual(failed["latest_run"]["status"], "failed")
        self.assertIsNone(failed["duplicates_skipped"])
        self.assertIsNone(failed["quarantined_this_run"])
        self.assertEqual(failed["layers"], report["layers"])
        self.assertEqual(failed["quarantined_total"], 2)

        self.grid.run_batch(small_batch([tick("OTHER", SESSION_START, -2.0)],
                                        "next-batch"))
        recovered = self.report()
        self.assertEqual(recovered["quarantined_this_run"], 1)
        self.assertEqual(recovered["quarantined_total"], 3)

    def test_stale_cdc_counts_as_quarantined(self):
        self.grid.run_batch(small_batch([tick("T1", SESSION_START, 100.0)]))
        stale = small_batch([], "batch-2")
        stale.institutions_cdc[0]["effective_ts"] = SESSION_START - 90000
        stale.institutions_cdc[0]["rating"] = "CCC"
        self.grid.run_batch(stale)
        report = self.report()
        self.assertEqual(report["quarantined_this_run"], 1)
        self.assertEqual(report["quarantined_total"], 1)


if __name__ == "__main__":
    unittest.main()
