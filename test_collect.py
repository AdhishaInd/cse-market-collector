"""Offline tests for collect.py's price_history mirroring."""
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
                    rows.append([{"value": v} for v in r])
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


if __name__ == "__main__":
    unittest.main()
