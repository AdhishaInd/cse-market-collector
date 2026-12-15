"""Offline tests for collect.py's price_history mirroring."""
import base64
import datetime as dt
import gzip
import json
import os
import sqlite3
import unittest
from unittest import mock

import collect


def make_sql_runner(con):
    def run(statements):
        out = []
        for stmt, args in statements:
            cur = con.execute(stmt, args)
            rows = []
            if cur.description:
                for r in cur.fetchall():
                    row = []
                    for v in r:
                        if isinstance(v, bytes):
                            row.append({"type": "blob", "base64": base64.b64encode(v).decode()})
                        else:
                            row.append({"value": v})
                    rows.append(row)
            out.append({"rows": rows, "affected_row_count": cur.rowcount})
        con.commit()
        return out

    return run


def sample_record(day, summary):
    return {
        "date": day,
        "fetched_at": f"{day}T15:00:00+05:30",
        "market_status": "Market Closed",
        "tradeSummary": summary,
        "trades": {},
        "checks": {"stocks": len(summary), "trade_rows": 0, "short_stocks": [], "id_gaps": 0, "requests": 1},
    }


class TestSyncPriceHistory(unittest.TestCase):
    def setUp(self):
        self.con = sqlite3.connect(":memory:")
        self.con.executescript("""
            CREATE TABLE security (security_id INTEGER PRIMARY KEY, symbol TEXT NOT NULL UNIQUE);
            CREATE TABLE price_history (
                symbol TEXT NOT NULL, date TEXT NOT NULL, close REAL NOT NULL CHECK(close > 0),
                high REAL, low REAL, volume REAL, source TEXT NOT NULL, frequency TEXT NOT NULL,
                PRIMARY KEY (symbol, date, source)
            );
            INSERT INTO security VALUES (1, 'COMB.N0000'), (2, 'JKH.N0000'), (3, 'HNB.N0000');
        """)

    def tearDown(self):
        self.con.close()

    def test_store_mirrors_traded_known_securities_and_replaces_preliminary(self):
        rec1 = sample_record("2026-12-08", [
            {"symbol": "COMB.N0000", "price": 211.0, "high": 212.0, "low": 209.0, "sharevolume": 1000, "tradevolume": 12},
            {"symbol": "JKH.N0000", "price": 22.5, "high": 23.0, "low": 22.0, "sharevolume": 500, "tradevolume": None},
            {"symbol": "HNB.N0000", "price": 300.0, "high": 300.0, "low": 300.0, "sharevolume": 0, "tradevolume": 0},
            {"symbol": "UNKNOWN.N0000", "price": 10.0, "high": 10.0, "low": 10.0, "sharevolume": 100, "tradevolume": 1},
        ])
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            collect.store(rec1)

        rows = self.con.execute("SELECT symbol, date, close, high, low, volume, source, frequency FROM price_history ORDER BY symbol").fetchall()
        self.assertEqual(rows, [
            ("COMB.N0000", "2026-12-08", 211.0, 212.0, 209.0, 1000.0, collect.PRICE_HISTORY_SOURCE, "DAILY"),
            ("JKH.N0000", "2026-12-08", 22.5, 23.0, 22.0, 500.0, collect.PRICE_HISTORY_SOURCE, "DAILY"),
        ])

        # Re-archiving after finalization replaces that day's price_history rows cleanly.
        rec2 = sample_record("2026-12-08", [
            {"symbol": "COMB.N0000", "price": 212.5, "high": 213.0, "low": 209.0, "sharevolume": 1500, "tradevolume": 15},
        ])
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            collect.store(rec2)

        rows2 = self.con.execute("SELECT symbol, date, close, volume FROM price_history ORDER BY symbol").fetchall()
        self.assertEqual(rows2, [("COMB.N0000", "2026-12-08", 212.5, 1500.0)])

    def test_does_not_duplicate_existing_daily_source(self):
        self.con.execute(
            "INSERT INTO price_history VALUES ('COMB.N0000', '2026-11-11', 200.0, 201.0, 199.0, 900, 'cse_api:companyChartDataByStock:p5', 'DAILY')"
        )
        rec = sample_record("2026-11-11", [
            {"symbol": "COMB.N0000", "price": 200.0, "high": 201.0, "low": 199.0, "sharevolume": 900, "tradevolume": 10},
            {"symbol": "JKH.N0000", "price": 21.0, "high": 21.5, "low": 20.5, "sharevolume": 400, "tradevolume": 5},
        ])
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            collect.store(rec)

        rows = self.con.execute("SELECT symbol, date, source FROM price_history ORDER BY symbol, source").fetchall()
        self.assertEqual(rows, [
            ("COMB.N0000", "2026-11-11", "cse_api:companyChartDataByStock:p5"),
            ("JKH.N0000", "2026-11-11", collect.PRICE_HISTORY_SOURCE),
        ])

    def test_noops_when_main_tables_absent(self):
        standalone = sqlite3.connect(":memory:")
        rec = sample_record("2026-12-08", [
            {"symbol": "COMB.N0000", "price": 211.0, "high": 212.0, "low": 209.0, "sharevolume": 1000, "tradevolume": 12},
        ])
        try:
            with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
                 mock.patch.object(collect, "sql", side_effect=make_sql_runner(standalone)):
                collect.store(rec)
            self.assertEqual(standalone.execute("SELECT COUNT(*) FROM day_summary").fetchone()[0], 1)
            self.assertEqual(standalone.execute("SELECT COUNT(*) FROM archive_day").fetchone()[0], 1)
        finally:
            standalone.close()


class TestIndexHistoryAndFreshness(unittest.TestCase):
    def setUp(self):
        self.con = sqlite3.connect(":memory:")
        self.con.executescript("""
            CREATE TABLE security (security_id INTEGER PRIMARY KEY, symbol TEXT NOT NULL UNIQUE);
            CREATE TABLE price_history (
                symbol TEXT NOT NULL, date TEXT NOT NULL, close REAL NOT NULL CHECK(close > 0),
                high REAL, low REAL, volume REAL, source TEXT NOT NULL, frequency TEXT NOT NULL,
                PRIMARY KEY (symbol, date, source)
            );
            CREATE TABLE macro_series (
                series_id TEXT PRIMARY KEY, name TEXT, unit TEXT, frequency TEXT, area TEXT,
                source TEXT, source_url TEXT, notes TEXT, is_derived INTEGER,
                first_date TEXT, last_date TEXT, n_values INTEGER
            );
            CREATE TABLE macro_value (
                series_id TEXT NOT NULL, date TEXT NOT NULL, value REAL NOT NULL,
                release_date TEXT, note TEXT,
                PRIMARY KEY (series_id, date)
            );
            INSERT INTO macro_series (series_id, name, frequency, first_date, last_date, n_values)
            VALUES
              ('cse.aspi', 'CSE All Share Price Index (ASPI)', 'daily', '2012-01-02', '2024-12-18', 1),
              ('cse.sp_sl20', 'S&P Sri Lanka 20 index', 'daily', '2013-01-02', '2024-12-18', 1),
              ('fx.usd.spot_daily', 'USD/LKR daily spot', 'daily', '2010-05-07', '2026-11-13', 1);
            INSERT INTO macro_value VALUES
              ('cse.aspi', '2024-12-18', 14614.3, '2024-12-18', NULL),
              ('cse.sp_sl20', '2024-12-18', 4404.13, '2024-12-18', NULL),
              ('fx.usd.spot_daily', '2026-11-13', 332.5, '2026-11-13', NULL);
        """)

    def tearDown(self):
        self.con.close()

    def test_extracts_and_mirrors_real_archive_fixture(self):
        fixture = os.path.join(os.path.dirname(__file__), "data", "2026", "11", "2026-11-20.json.gz")
        with gzip.open(fixture, "rt", encoding="utf-8") as f:
            rec = json.load(f)

        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            collect.store(rec)

        idx_rows = dict(self.con.execute("SELECT index_code, close FROM index_history WHERE date = '2026-11-20'").fetchall())
        self.assertEqual(len(idx_rows), 24)  # ASPI, SP_SL20, ASPI_TRI, SP_SL20_TRI + 20 GICS sectors
        self.assertAlmostEqual(idx_rows["ASPI"], 21369.72, places=2)
        self.assertAlmostEqual(idx_rows["SP_SL20"], 6075.28, places=2)
        self.assertAlmostEqual(idx_rows["ASPI_TRI"], 33757.19, places=2)
        self.assertAlmostEqual(idx_rows["GICS:4010"], 1767.12, places=2)

        # Local-owned macro tables remain untouched by collect.py (single-writer discipline).
        aspi_mv = self.con.execute("SELECT value, note FROM macro_value WHERE series_id = 'cse.aspi' AND date = '2026-11-20'").fetchone()
        self.assertIsNone(aspi_mv)
        meta = self.con.execute("SELECT last_date, n_values FROM macro_series WHERE series_id = 'cse.aspi'").fetchone()
        self.assertEqual(meta, ("2024-12-18", 1))

        # Replay from archive_blob reproduces identical index_history cleanly
        self.con.execute("DELETE FROM index_history")
        self.con.commit()
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            days, count = collect.replay_indices()
        self.assertEqual((days, count), (1, 24))

    def test_refuses_endpoint_mismatch_bad_ohlc_and_extreme_jump(self):
        base = sample_record("2026-12-08", [])
        base["dailyMarketSummery"] = [[{"tradeDate": 1796668200000, "asi": 21500.0, "spp": 6100.0}]]
        base["aspi_high_low"] = {"lastValue": 21505.0, "openValue": 21400.0, "dailyLow": 21390.0, "dailyHigh": 21510.0}
        with self.assertRaises(collect.Fail):
            collect.extract_index_rows(base)

        # Official VWAP close slightly outside intraday range (e.g. SP_SL20 on 2026-11-26) is accepted faithfully.
        vwap_rec = sample_record("2026-11-26", [])
        vwap_rec["dailyMarketSummery"] = [[{"tradeDate": 1795631400000, "asi": 21244.91, "spp": 6050.18}]]
        vwap_rec["snp_high_low"] = {"lastValue": 6050.18, "openValue": 6062.83, "dailyLow": 6056.47, "dailyHigh": 6088.02}
        vwap_rows = {r[1]: r for r in collect.extract_index_rows(vwap_rec)}
        self.assertEqual(vwap_rows["SP_SL20"][6], 6050.18)

        # Inverted intraday range or close >1% outside intraday range still fails closed.
        inverted_hl = sample_record("2026-12-08", [])
        inverted_hl["aspi_high_low"] = {"lastValue": 21450.0, "openValue": 21400.0, "dailyLow": 21500.0, "dailyHigh": 21390.0}
        with self.assertRaises(collect.Fail):
            collect.extract_index_rows(inverted_hl)

        bad_hl = sample_record("2026-12-08", [])
        bad_hl["aspi_high_low"] = {"lastValue": 22000.0, "openValue": 21400.0, "dailyLow": 21390.0, "dailyHigh": 21500.0}
        with self.assertRaises(collect.Fail):
            collect.extract_index_rows(bad_hl)

        # 25% single-day jump guard
        for s in collect.SCHEMA:
            self.con.execute(s)
        self.con.execute(
            "INSERT INTO index_history VALUES ('2026-12-07','ASPI','ASPI',21000,21100,20900,21000,NULL,NULL,?)",
            (collect.INDEX_HISTORY_SOURCE,),
        )
        self.con.commit()
        jump_rec = sample_record("2026-12-08", [])
        jump_rec["aspi_high_low"] = {"lastValue": 30000.0, "openValue": 29000.0, "dailyLow": 29000.0, "dailyHigh": 30100.0}
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            with self.assertRaises(collect.Fail):
                collect.sync_index_history(jump_rec)

    def test_freshness_catches_missing_index_and_stale_fx(self):
        for s in collect.SCHEMA:
            self.con.execute(s)
        self.con.execute("INSERT INTO archive_day VALUES ('2026-12-07', '2026-12-07T15:00:00+05:30', 100, 1000, 0, 1000, 5)")
        self.con.commit()
        with mock.patch.object(collect, "TURSO_URL", "https://turso.test"), \
             mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con)):
            probs = collect.check_freshness(max_fx_lag_days=7)
        self.assertEqual(len(probs), 2)
        self.assertIn("index_history missing ASPI", probs[0])
        self.assertIn("fx.usd.spot_daily lags", probs[1])



D10 = "2026-12-10"
MS = 1796875200000           # 2026-12-10 10:00 Colombo, in ms
DAY_MS = 86_400_000


def trade(i, t=MS):
    return {"id": i, "s": i, "t": t + i, "p": 10.0, "q": 1}


def day_record(day, status, trades_by_sym, summary=None):
    rec = {"date": day, "fetched_at": f"{day}T15:30:00+05:30", "market_status": status,
           "tradeSummary": summary or [{"symbol": s, "id": n, "price": 10.0, "tradevolume": len(r), "sharevolume": len(r)}
                                       for n, (s, r) in enumerate(trades_by_sym.items())],
           "trades": {s: {"id": n, "rows": r} for n, (s, r) in enumerate(trades_by_sym.items())}}
    collect.add_checks(rec, 1)
    return rec


class TestNoTradeLoss(unittest.TestCase):
    """10 Dec 2026 was archived complete while 'Statistics Being Finalized'; the 11 Dec morning run replaced it from a
    partly reset feed (2,324 of 11,691 trades). A later download must only ever add trades."""

    def setUp(self):
        self.con = sqlite3.connect(":memory:")
        self.patches = [mock.patch.object(collect, "TURSO_URL", "https://turso.test"),
                        mock.patch.object(collect, "sql", side_effect=make_sql_runner(self.con))]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        self.con.close()

    def stored_ids(self, day=D10):
        return [r[0] for r in self.con.execute("SELECT trade_id FROM trade WHERE date = ? ORDER BY trade_id", (day,))]

    def test_merge_keeps_stored_trades_and_adds_new_ones(self):
        old = day_record(D10, "Market Close (Statistics Being Finalized)",
                         {"A.N0000": [trade(1), trade(2), trade(3)], "B.N0000": [trade(4)]})
        new = day_record(D10, "Market Closed", {"A.N0000": [trade(2), trade(5), trade(6, MS + DAY_MS)]})
        added = collect.merge_stored(new, old)
        self.assertEqual(added, 1)   # id 5; id 6 is stamped with the next day and ignored
        self.assertEqual([r["id"] for r in new["trades"]["A.N0000"]["rows"]], [1, 2, 3, 5])
        self.assertEqual([r["id"] for r in new["trades"]["B.N0000"]["rows"]], [4])
        self.assertEqual({x["symbol"] for x in new["tradeSummary"]}, {"A.N0000", "B.N0000"})
        self.assertEqual(new["merged"]["stored_trades"], 4)

    def test_store_refuses_to_replace_with_fewer_trades(self):
        collect.store(day_record(D10, "Market Closed", {"A.N0000": [trade(i) for i in range(1, 11)]}))
        with self.assertRaises(collect.Fail):
            collect.store(day_record(D10, "Market Closed", {"A.N0000": [trade(1), trade(2)]}))
        self.assertEqual(len(self.stored_ids()), 10)

    def test_index_failure_does_not_lose_the_day(self):
        rec = day_record(D10, "Market Closed", {"A.N0000": [trade(1)]})
        rec["aspi_high_low"] = {"lastValue": 22000.0, "openValue": 21400.0, "dailyLow": 21390.0, "dailyHigh": 21500.0}
        with self.assertRaises(collect.Fail):
            collect.store(rec)
        self.assertEqual(self.stored_ids(), [1])
        self.assertTrue(collect.archived(dt.date(2026, 12, 10)))

    def run_collect(self, served, today="2026-12-11", status="Market Closed"):
        """collect() against a fake CSE API serving `served` (the trades per symbol of 10 Dec)."""
        ts = [{"id": n, "symbol": s, "tradevolume": 100, "lastTradedTime": MS} for n, s in enumerate(served)]
        by_id = {n: rows for n, rows in enumerate(served.values())}

        def api(ep, params=None, method="POST", tries=4):
            if ep == "marketStatus":
                return {"status": status}
            if ep == "tradeSummary":
                return {"reqTradeSummery": ts}
            if ep == "dailyMarketSummery":
                return [[{"tradeDate": MS, "marketTrades": 11691}]]
            if ep == "companyChartDataByStock":
                return {"chartData": by_id[params["stockId"]]}
            return None

        at = dt.datetime.fromisoformat(f"{today}T08:12:00+05:30")
        with mock.patch.object(collect, "api", side_effect=api), mock.patch.object(collect, "now", return_value=at), \
             mock.patch.object(collect, "save_backup"):
            collect.collect()

    def test_partly_reset_feed_cannot_overwrite_a_provisional_day(self):
        full = {"A.N0000": [trade(i) for i in range(1, 81)], "B.N0000": [trade(i) for i in range(81, 101)]}
        collect.store(day_record(D10, "Market Close (Statistics Being Finalized)", full))
        self.run_collect({"A.N0000": [trade(i) for i in range(1, 11)], "B.N0000": []})
        self.assertEqual(self.stored_ids(), list(range(1, 101)))
        self.assertEqual(collect.stored_status(dt.date(2026, 12, 10)), "Market Closed")

    def test_incomplete_day_is_refetched_and_filled(self):
        part = {"A.N0000": [trade(1)] + [trade(i) for i in range(70, 101)]}
        collect.store(day_record(D10, "Market Closed", part))
        self.assertTrue(collect.incomplete(dt.date(2026, 12, 10)))
        self.run_collect({"A.N0000": [trade(i) for i in range(1, 101)]})
        self.assertEqual(self.stored_ids(), list(range(1, 101)))
        self.assertFalse(collect.incomplete(dt.date(2026, 12, 10)))

    def test_partial_download_is_backed_up(self):
        calls = []

        ts = [{"id": 0, "symbol": "A.N0000", "lastTradedTime": MS}, {"id": 1, "symbol": "B.N0000", "lastTradedTime": MS}]

        def api(ep, params=None, method="POST", tries=4):
            if ep == "companyChartDataByStock":
                if params["stockId"] == 1:
                    raise collect.Fail("companyChartDataByStock: HTTP 403 (blocked or rate limited)")
                return {"chartData": [trade(1)]}
            return {"marketStatus": {"status": "Market Closed"}, "tradeSummary": {"reqTradeSummery": ts},
                    "dailyMarketSummery": [[{"tradeDate": MS, "marketTrades": 2}]]}.get(ep)

        at = dt.datetime.fromisoformat(f"{D10}T15:00:00+05:30")
        with mock.patch.object(collect, "api", side_effect=api), mock.patch.object(collect, "now", return_value=at), \
             mock.patch.object(collect, "save_backup", side_effect=lambda rec, tag="": calls.append((tag, rec))):
            with self.assertRaises(collect.Fail):
                collect.collect()
        self.assertEqual(len(calls), 1)
        tag, rec = calls[0]
        self.assertEqual(tag, "_partial")
        self.assertEqual(rec["trades"]["A.N0000"]["rows"], [trade(1)])

    def test_upload_of_a_backup_merges(self):
        collect.store(day_record(D10, "Market Closed", {"A.N0000": [trade(i) for i in range(1, 51)]}))
        backup = day_record(D10, "Market Closed", {"A.N0000": [trade(i) for i in range(40, 101)]})
        del backup["checks"]   # partial backups have none
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "b.json.gz")
            with gzip.open(path, "wt", encoding="utf-8") as f:
                json.dump(backup, f)
            collect.upload(path)
        self.assertEqual(self.stored_ids(), list(range(1, 101)))


class SqlPipelineTest(unittest.TestCase):
    """sql() against the shape of a real Turso /v2/pipeline response (the other tests replace sql())."""

    def test_results_line_up_with_statements(self):
        ok = lambda result: {"type": "ok", "response": {"type": "execute", "result": result}}
        body = json.dumps({"results": [ok({"rows": []}), ok({"rows": [[{"type": "integer", "value": "7"}]]}),
                                       {"type": "ok", "response": {"type": "close"}}]}).encode()
        resp = mock.MagicMock()
        resp.__enter__.return_value.read.return_value = body
        with mock.patch.object(collect, "TURSO_URL", "https://x"), \
             mock.patch.object(collect.urllib.request, "urlopen", return_value=resp):
            res = collect.sql([("CREATE TABLE IF NOT EXISTS t (a)", []), ("SELECT COUNT(*) FROM t", [])])
        self.assertEqual(len(res), 2)
        self.assertEqual(res[-1]["rows"][0][0]["value"], "7")   # store() reads the last statement's rows


if __name__ == "__main__":
    unittest.main()
