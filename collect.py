"""Daily archive of CSE (Colombo Stock Exchange) market data that the cse.lk API only serves for the current day.

  python collect.py collect   save today's data; skips non-trading days, waits if the market is still open
  python collect.py check     verify every recent trading day the API reports is in the archive
  python collect.py upload F  load a saved day file (local output or a run's backup artifact) into Turso, merged
                              with what is stored
Storage: Turso when TURSO_DATABASE_URL and TURSO_AUTH_TOKEN are set (tables archive_day, archive_blob, trade,
day_summary), otherwise local files.

Trading days and hours are not hard-coded: the script asks the API whether the market is open and whether
anything traded today, so holidays, special sessions and changed hours are handled. Exit code 1 = needs attention.
Local output: data/YYYY/MM/YYYY-MM-DD.json.gz. Every download is also written to data/backup/ before it is stored
(the workflow keeps that folder as a run artifact), so a day survives a failed or bad store."""
import base64, datetime as dt, gzip, json, os, random, re, sys, time, urllib.error, urllib.parse, urllib.request, zlib

BASE = "https://www.cse.lk/api/"
HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36",
           "Origin": "https://www.cse.lk", "Referer": "https://www.cse.lk/", "Accept": "application/json"}
TZ = dt.timezone(dt.timedelta(hours=5, minutes=30))
GAP = 2.0                 # seconds between requests (plus jitter)
# GitHub fires the schedules at shifted times (some runs start mid-session), so a run waits through a whole session.
MAX_WAIT_OPEN = 320 * 60  # wait at most this long for the market to close (job timeout: 355 min)
# After the close CSE shows 'Market Close (Statistics Being Finalized)' (over 2 h on 1-2 Dec 2026) before
# 'Market Closed'. Trading is over then, but the day's statistics may still change: wait this long, then archive
# anyway (the data must not be lost) and let a later run replace it once the market shows 'Market Closed'.
MAX_WAIT_FINAL = 60 * 60
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
BACKUP = os.path.join(ROOT, "backup")
_last = 0.0
calls = 0


class Fail(Exception):
    pass


def api(endpoint, params=None, method="POST", tries=4):
    global _last, calls
    params = params or {}
    url, data = BASE + endpoint, None
    if method == "GET":
        url += ("?" + urllib.parse.urlencode(params)) if params else ""
    else:
        data = urllib.parse.urlencode(params).encode()
    err = None
    for attempt in range(tries):
        wait = GAP + random.uniform(0, 0.8) - (time.time() - _last)
        if wait > 0:
            time.sleep(wait)
        h = dict(HEADERS)
        if data is not None:
            h["Content-Type"] = "application/x-www-form-urlencoded"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h, method=method), timeout=60) as r:
                body = r.read()
            _last = time.time(); calls += 1
            return json.loads(body)
        except urllib.error.HTTPError as e:
            _last = time.time(); calls += 1; err = f"HTTP {e.code}"
            if e.code in (403, 429):  # blocked or rate limited: back off hard, then give up
                time.sleep(600 if attempt == 0 else 0)
                if attempt >= 1:
                    raise Fail(f"{endpoint}: {err} (blocked or rate limited)")
            else:
                time.sleep(10 * (attempt + 1))
        except (urllib.error.URLError, TimeoutError, ValueError, ConnectionError) as e:
            _last = time.time(); err = f"{type(e).__name__}: {e}"
            time.sleep(10 * (attempt + 1))
    raise Fail(f"{endpoint}: {err}")


def now():
    return dt.datetime.now(TZ)


def gh_output(key, value):
    """Pass a value to later workflow steps (no-op outside GitHub Actions)."""
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write(f"{key}={value}\n")


# ---------- storage: Turso (libSQL over HTTP) when TURSO_DATABASE_URL is set, else local files ----------
TURSO_URL = os.environ.get("TURSO_DATABASE_URL", "").replace("libsql://", "https://").rstrip("/")
TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "")
PRICE_HISTORY_SOURCE = "turso:cse-market:day_summary"
INDEX_HISTORY_SOURCE = "turso:cse-market:archive"
SCHEMA = [
    """CREATE TABLE IF NOT EXISTS archive_day (date TEXT PRIMARY KEY, fetched_at TEXT, stocks INTEGER,
       trade_rows INTEGER, short_stocks INTEGER, raw_bytes INTEGER, requests INTEGER)""",
    "CREATE TABLE IF NOT EXISTS archive_blob (date TEXT, part INTEGER, data BLOB, PRIMARY KEY (date, part))",
    """CREATE TABLE IF NOT EXISTS trade (trade_id INTEGER PRIMARY KEY, date TEXT, symbol TEXT, t INTEGER,
       price REAL, qty INTEGER)""",
    "CREATE INDEX IF NOT EXISTS trade_sym_date ON trade (symbol, date)",
    """CREATE TABLE IF NOT EXISTS day_summary (date TEXT, symbol TEXT, name TEXT, open REAL, high REAL, low REAL,
       close REAL, prev_close REAL, share_volume INTEGER, trades INTEGER, turnover REAL, market_cap REAL,
       PRIMARY KEY (date, symbol))""",
    """CREATE TABLE IF NOT EXISTS index_history (date TEXT NOT NULL, index_code TEXT NOT NULL, name TEXT,
       open REAL, high REAL, low REAL, close REAL NOT NULL, change REAL, change_pct REAL, source TEXT NOT NULL,
       PRIMARY KEY (date, index_code))""",
    "CREATE INDEX IF NOT EXISTS index_history_code_date ON index_history (index_code, date)",
]


def _arg(v):
    if v is None:
        return {"type": "null"}
    if isinstance(v, bool) or isinstance(v, int):
        return {"type": "integer", "value": str(int(v))}
    if isinstance(v, float):
        return {"type": "float", "value": v}
    if isinstance(v, bytes):
        return {"type": "blob", "base64": base64.b64encode(v).decode()}
    return {"type": "text", "value": str(v)}


def sql(statements):
    """Run [(sql, args), ...] in one Turso pipeline; returns the results. Raises Fail on any error."""
    reqs = [{"type": "execute", "stmt": {"sql": s, "args": [_arg(a) for a in args]}} for s, args in statements]
    body = json.dumps({"requests": reqs + [{"type": "close"}]}).encode()
    err = None
    for attempt in range(4):
        try:
            r = urllib.request.Request(TURSO_URL + "/v2/pipeline", data=body, method="POST", headers={
                "Authorization": f"Bearer {TURSO_TOKEN}", "Content-Type": "application/json"})
            with urllib.request.urlopen(r, timeout=120) as resp:
                out = json.loads(resp.read())
            bad = [x for x in out["results"] if x.get("type") == "error"]
            if bad:
                raise Fail(f"Turso: {bad[0].get('error')}")
            # one result per statement: the trailing "close" request's response (result None) is not one of them
            return [x["response"].get("result") for x in out["results"][:len(reqs)]]
        except Fail:
            raise
        except Exception as e:
            err = e; time.sleep(5 * (attempt + 1))
    raise Fail(f"Turso unreachable: {err}")


def archived(day):
    if TURSO_URL:
        res = sql([(SCHEMA[0], []), ("SELECT 1 FROM archive_day WHERE date = ?", [day.isoformat()])])
        return bool(res[1]["rows"])
    return os.path.exists(path_for(day))


def stored_status(day):
    """Market status recorded when the day was archived: None = not archived, '' = unknown (treated as final).
    Read from the start of the raw blob, so the shared archive_day table keeps its columns."""
    if not archived(day):
        return None
    if not TURSO_URL:
        return ""
    rows = sql([("SELECT data FROM archive_blob WHERE date = ? AND part = 0", [day.isoformat()])])[0]["rows"]
    v = rows[0][0] if rows else {}
    if v.get("type") != "blob":
        return ""
    b64 = v.get("base64", "")
    head = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(base64.b64decode(b64 + "=" * (-len(b64) % 4)), 8192)
    m = re.search(rb'"market_status":"([^"]*)"', head)
    return m.group(1).decode() if m else ""


def is_final(status):
    return status is not None and (status == "" or "closed" in status.lower())


def first_archived():
    if TURSO_URL:
        rows = sql([(SCHEMA[0], []), ("SELECT MIN(date) FROM archive_day", [])])[1]["rows"]
        v = rows[0][0].get("value") if rows and rows[0] else None
        return dt.date.fromisoformat(v) if v else None
    have = sorted(f[:10] for d, _, fs in os.walk(ROOT) if not d.startswith(BACKUP)
                  for f in fs if f.endswith(".json.gz"))
    return dt.date.fromisoformat(have[0]) if have else None


def load_stored(day):
    """The stored raw record of a day, or None."""
    day = day if isinstance(day, str) else day.isoformat()
    if not TURSO_URL:
        target = path_for(dt.date.fromisoformat(day))
        if not os.path.exists(target):
            return None
        with gzip.open(target, "rt", encoding="utf-8") as f:
            return json.load(f)
    parts = sql([("SELECT data FROM archive_blob WHERE date = ? ORDER BY part", [day])])[0]["rows"]
    raw = b"".join(base64.b64decode(p[0]["base64"] + "=" * (-len(p[0]["base64"]) % 4))
                   for p in parts if p and p[0].get("type") == "blob")
    return json.loads(gzip.decompress(raw)) if raw else None


def too_many_gaps(id_gaps, trades):
    """Trade ids missing inside the day's range: normal days miss 0-21, so more than max(50, 1%) means lost trades."""
    return id_gaps > max(50, 0.01 * trades)


def stored_gaps(day):
    """(trade ids missing inside the stored day's range, stored trades)."""
    if not TURSO_URL:
        ck = (load_stored(day) or {}).get("checks") or {}
        return ck.get("id_gaps") or 0, ck.get("trade_rows") or 0
    row = sql([(SCHEMA[2], []), ("SELECT COUNT(*), MAX(trade_id) - MIN(trade_id) + 1 - COUNT(*) FROM trade WHERE date = ?",
                                 [day.isoformat()])])[1]["rows"][0]
    n = int(row[0].get("value") or 0)
    return (int(row[1].get("value") or 0) if n else 0), n


def incomplete(day):
    return archived(day) and too_many_gaps(*stored_gaps(day))


def needs_collect(day):
    """Not archived, archived while CSE was still finalizing, or archived with trades missing."""
    return not is_final(stored_status(day)) or incomplete(day)


def trade_key(r):
    return r.get("id") or r.get("s") or (r.get("t"), r.get("p"), r.get("q"))


def merge_stored(rec, old):
    """Merge a new download of a day into the stored record of that day, in place: trades and per-stock summaries are
    the union of both (by trade id / symbol), everything else is the new download's. Trades do not change after the
    close, so a later download can only add trades an earlier one missed - and one served from a partly reset feed
    (11 Dec 2026: 2,324 of the 11,691 trades of 10 Dec) must never drop trades already stored. New rows not stamped
    with the day are ignored. Returns the number of trades the new download added."""
    day = rec["date"]
    out, before = {}, 0
    for src, new in ((old, False), (rec, True)):
        for sym, v in (src.get("trades") or {}).items():
            slot = out.setdefault(sym, {"id": v.get("id"), "rows": {}})
            for r in v.get("rows") or []:
                if new and not (r.get("t") and day_of(r["t"]).isoformat() == day):
                    continue
                before += not new
                slot["rows"].setdefault(trade_key(r), r)
    rec["trades"] = {sym: {"id": v["id"], "rows": sorted(v["rows"].values(), key=lambda r: (r.get("t") or 0, str(trade_key(r))))}
                     for sym, v in out.items()}
    have = {x["symbol"] for x in rec["tradeSummary"]}
    kept = [x for x in old.get("tradeSummary") or [] if x["symbol"] not in have]
    rec["tradeSummary"] = rec["tradeSummary"] + kept
    added = sum(len(v["rows"]) for v in rec["trades"].values()) - before
    rec["merged"] = {"stored_fetched_at": old.get("fetched_at"), "stored_status": old.get("market_status"),
                     "stored_trades": before, "added_trades": added, "kept_summary_rows": len(kept)}
    return added


def add_checks(rec, requests):
    """Set rec["checks"]; returns the sorted trade ids.
    Completeness is judged by the trade ids, which run in one market-wide sequence: ids missing inside the day's
    range are trades the feed did not give us (normal days: 0-21). tradeSummary's per-stock trade counts are NOT a
    reliable reference: on some days (12, 17, 19 Nov 2026) they exceed the complete, gap-free feed by up to 3%."""
    trades = rec.get("trades") or {}
    short = []
    for x in rec.get("tradeSummary") or []:
        n = len((trades.get(x["symbol"]) or {}).get("rows") or [])
        if n < 0.95 * (x.get("tradevolume") or 0):   # chart can exceed the count (crossings), not fall short
            short.append(f"{x['symbol']} {n}/{x.get('tradevolume')}")
    ids = sorted({r.get("id") or r.get("s") for v in trades.values() for r in v["rows"]} - {None})
    rec["checks"] = {"stocks": len(rec.get("tradeSummary") or []), "trade_rows": sum(len(v["rows"]) for v in trades.values()),
                     "short_stocks": short, "id_gaps": (ids[-1] - ids[0] + 1 - len(ids)) if ids else 0,
                     "requests": requests}
    return ids


def save_backup(rec, tag=""):
    """Write a download to data/backup/ before anything else happens to it. The workflow keeps that folder as a run
    artifact whatever the outcome, so a failed or bad store can be redone with `collect.py upload <file>`."""
    try:
        os.makedirs(BACKUP, exist_ok=True)
        name = f"{rec['date']}_{now():%Y%m%dT%H%M%S}{tag}.json.gz"
        with open(os.path.join(BACKUP, name), "wb") as f:
            f.write(gzip.compress(json.dumps(rec, separators=(",", ":"), ensure_ascii=False).encode(), 6))
        print(f"backup written: data/backup/{name}", flush=True)
    except Exception as e:   # the backup must never be what fails a run
        print(f"::warning::backup not written: {e}", flush=True)


def _num(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def _daily_summary_for(rec):
    day = rec.get("date")
    for block in rec.get("dailyMarketSummery") or []:
        for row in block or []:
            td = row.get("tradeDate")
            if td and day_of(td).isoformat() == day:
                return row
    return None


def extract_index_rows(rec):
    """Extract and cross-check ASPI, S&P SL20, TRI indices, and 20 GICS sector indices from one day's record.

    Returns [] when the record has no index payloads (e.g. minimal fixtures). Raises Fail on cross-endpoint mismatch
    or invalid OHLC bounds so corrupt captures never write into index_history / macro_value.
    """
    day = rec["date"]
    dms = _daily_summary_for(rec)
    aspi_hl = rec.get("aspi_high_low") or {}
    snp_hl = rec.get("snp_high_low") or {}
    mi_blocks = rec.get("marketIndices") or []
    mi_rows = mi_blocks[0] if mi_blocks and isinstance(mi_blocks[0], list) else (mi_blocks if isinstance(mi_blocks, list) else [])

    if dms is None and not aspi_hl and not snp_hl and not mi_rows:
        return []

    out = []

    def add_headline(code, name, dms_val, hl):
        hl_close = _num(hl.get("lastValue"))
        dms_close = _num(dms_val)
        if dms_close is not None and hl_close is not None and abs(dms_close - hl_close) > 0.15:
            raise Fail(f"{day} {code}: dailyMarketSummery ({dms_close}) != high_low ({hl_close})")
        close = dms_close if dms_close is not None else hl_close
        if close is None:
            return
        if close <= 0:
            raise Fail(f"{day} {code}: non-positive close {close}")
        op = _num(hl.get("openValue"))
        hi = _num(hl.get("dailyHigh"))
        lo = _num(hl.get("dailyLow"))
        if lo is not None and hi is not None and lo > hi + 0.05:
            raise Fail(f"{day} {code}: dailyLow {lo} exceeds dailyHigh {hi}")
        # CSE computes official closing index values from post-close VWAP/carried closes, so snp_high_low.lastValue
        # can legitimately sit ~0.01%-0.25% outside intraday [dailyLow, dailyHigh]. Bound at 1% to catch bad prints.
        if hi is not None and close > hi * 1.01:
            raise Fail(f"{day} {code}: close {close} far exceeds dailyHigh {hi}")
        if lo is not None and close < lo * 0.99:
            raise Fail(f"{day} {code}: close {close} far below dailyLow {lo}")
        out.append((day, code, name, op, hi, lo, close, None, None, INDEX_HISTORY_SOURCE))

    add_headline("ASPI", "CSE All Share Price Index (ASPI)", dms.get("asi") if dms else None, aspi_hl)
    add_headline("SP_SL20", "S&P Sri Lanka 20 index", dms.get("spp") if dms else None, snp_hl)

    if dms:
        for code, field, name in (
            ("ASPI_TRI", "triasi", "CSE All Share Total Return Index"),
            ("SP_SL20_TRI", "spt", "S&P Sri Lanka 20 Total Return Index"),
        ):
            val = _num(dms.get(field))
            if val is not None:
                if val <= 0:
                    raise Fail(f"{day} {code}: non-positive close {val}")
                out.append((day, code, name, None, None, None, val, None, None, INDEX_HISTORY_SOURCE))

    seen_sectors = set()
    for s in mi_rows:
        if not isinstance(s, dict):
            continue
        code_raw = str(s.get("indexCode") or "").strip()
        val = _num(s.get("indexValue"))
        if not code_raw or val is None:
            continue
        if val <= 0:
            raise Fail(f"{day} GICS:{code_raw}: non-positive indexValue {val}")
        if code_raw in seen_sectors:
            continue
        seen_sectors.add(code_raw)
        out.append((
            day,
            f"GICS:{code_raw}",
            s.get("name") or s.get("indexName"),
            None,
            None,
            None,
            val,
            _num(s.get("change")),
            _num(s.get("percentage")),
            INDEX_HISTORY_SOURCE,
        ))
    if mi_rows and len(seen_sectors) < 15:
        raise Fail(f"{day}: expected >=15 GICS sector indices in marketIndices, got {len(seen_sectors)}")

    return out


def sync_index_history(rec):
    """Write validated index closes into index_history (ASPI, S&P SL20, TRIs, and GICS sector indices)."""
    day = rec["date"]
    rows = extract_index_rows(rec)
    if not rows:
        return 0

    # Day-over-day jump guard against previous stored index_history row (catches corrupt prints / decimal shifts).
    prev_rows = sql([
        ("""SELECT index_code, close FROM index_history ih
            WHERE date = (SELECT MAX(date) FROM index_history WHERE index_code = ih.index_code AND date < ?)""", [day])
    ])[0]["rows"]
    prev_by_code = {}
    for r in prev_rows:
        code = r[0].get("value")
        val = _num(r[1].get("value"))
        if code and val and val > 0:
            prev_by_code[code] = val
    for row in rows:
        code, close = row[1], row[6]
        prev = prev_by_code.get(code)
        if prev and abs(close - prev) / prev > 0.25:
            raise Fail(f"{day} {code}: single-day jump {prev} -> {close} exceeds 25% sanity bound")

    stmts = [("DELETE FROM index_history WHERE date = ? AND source = ?", [day, INDEX_HISTORY_SOURCE])]
    stmts.append((
        "INSERT OR REPLACE INTO index_history VALUES " + ",".join(["(?,?,?,?,?,?,?,?,?,?)"] * len(rows)),
        [a for row in rows for a in row],
    ))
    sql(stmts)
    return len(rows)


def sync_price_history(day):
    """Mirror this day's traded closes from day_summary into price_history when the main-DB tables exist."""
    tables = sql([("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('price_history', 'security')", [])])[0]["rows"]
    if len(tables) < 2:
        return 0
    res = sql([
        ("DELETE FROM price_history WHERE date = ? AND source = ?", [day, PRICE_HISTORY_SOURCE]),
        ("""INSERT OR REPLACE INTO price_history (symbol, date, close, high, low, volume, source, frequency)
            SELECT d.symbol, d.date, d.close, d.high, d.low, d.share_volume, ?, 'DAILY'
            FROM day_summary d
            JOIN security s ON s.symbol = d.symbol
            WHERE d.date = ?
              AND d.close IS NOT NULL AND d.close > 0
              AND (d.trades > 0 OR (d.trades IS NULL AND d.share_volume > 0))
              AND NOT EXISTS (
                  SELECT 1 FROM price_history p
                  WHERE p.symbol = d.symbol AND p.date = d.date AND p.frequency = 'DAILY' AND p.source != ?
              )""",
         [PRICE_HISTORY_SOURCE, day, PRICE_HISTORY_SOURCE]),
    ])
    return res[1].get("affected_row_count", 0)


def trade_rows(rec):
    """The day's trade table rows: (trade_id, date, symbol, t, price, qty)."""
    return [(r.get("id") or r.get("s"), rec["date"], sym, r["t"], r.get("p"), r.get("q"))
            for sym, v in (rec.get("trades") or {}).items() for r in v["rows"] if r.get("t")]


def store(rec):
    """Save one day, replacing what is stored for it. Turso: raw gzip JSON in 1 MB parts + trade and day_summary rows,
    then archive_day (a day counts as archived only when those are in), then the derived price_history and
    index_history rows. Refuses to replace a stored day with fewer trades: merge with merge_stored() first."""
    day = rec["date"]
    raw = gzip.compress(json.dumps(rec, separators=(",", ":"), ensure_ascii=False).encode(), 9)
    rows = trade_rows(rec)
    if not TURSO_URL:
        stored = len(trade_rows(load_stored(day) or {"date": day, "trades": {}}))
        if stored > len(rows):
            raise Fail(f"refusing to replace {day}: {stored} trades are stored, the new record has {len(rows)}")
        target = path_for(dt.date.fromisoformat(day))
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target + ".part", "wb") as f:
            f.write(raw)
        os.replace(target + ".part", target)
        return len(raw)
    stored = sql([(s, []) for s in SCHEMA] + [("SELECT COUNT(*) FROM trade WHERE date = ?", [day])])[-1]["rows"]
    stored = int(stored[0][0].get("value") or 0) if stored else 0
    if stored > len(rows):   # 11 Dec 2026: a re-download from a partly reset feed overwrote 10 Dec this way
        raise Fail(f"refusing to replace {day}: {stored} trades are stored, the new record has {len(rows)}")
    sql([(f"DELETE FROM {t} WHERE date = ?", [day]) for t in ("archive_day", "archive_blob", "trade", "day_summary")])
    parts = [raw[i:i + 1_000_000] for i in range(0, len(raw), 1_000_000)]
    for i, p in enumerate(parts):
        sql([("INSERT INTO archive_blob (date, part, data) VALUES (?, ?, ?)", [day, i, p])])
    for i in range(0, len(rows), 2000):
        chunk = rows[i:i + 2000]
        stmts = []
        for j in range(0, len(chunk), 400):
            c = chunk[j:j + 400]
            stmts.append(("INSERT OR REPLACE INTO trade (trade_id, date, symbol, t, price, qty) VALUES "
                          + ",".join(["(?,?,?,?,?,?)"] * len(c)), [a for row in c for a in row]))
        sql(stmts)
    summ = [(day, x["symbol"], x.get("name"), x.get("open"), x.get("high"), x.get("low"), x.get("price"),
             x.get("previousClose"), x.get("sharevolume"), x.get("tradevolume"), x.get("turnover"), x.get("marketCap"))
            for x in rec["tradeSummary"]]
    for j in range(0, len(summ), 200):
        c = summ[j:j + 200]
        sql([("INSERT OR REPLACE INTO day_summary VALUES " + ",".join(["(?,?,?,?,?,?,?,?,?,?,?,?)"] * len(c)),
              [a for row in c for a in row])])
    ck = rec["checks"]
    sql([("INSERT INTO archive_day VALUES (?, ?, ?, ?, ?, ?, ?)", [day, rec["fetched_at"], ck["stocks"],
          ck["trade_rows"], len(ck["short_stocks"]), len(raw), ck["requests"]])])
    # Derived from the stored day: a failure here must not cost the trades, which can only be fetched on the day.
    sync_price_history(day)
    try:
        sync_index_history(rec)
    except Fail as e:
        raise Fail(f"{day} saved, but index_history was not updated: {e} (fix, then run replay-indices)")
    return len(raw)


def day_of(ms):
    return dt.datetime.fromtimestamp(ms / 1000, TZ).date()


def path_for(day):
    return os.path.join(ROOT, f"{day:%Y}", f"{day:%m}", f"{day.isoformat()}.json.gz")


def recent_trading_days():
    """Trading days the API itself reports (today and the previous session) from dailyMarketSummery."""
    out = {}
    for block in api("dailyMarketSummery") or []:
        for r in block or []:
            if r.get("tradeDate") and (r.get("marketTrades") or r.get("tradesNo") or 0) > 0:
                out[day_of(r["tradeDate"])] = r
    return out


def wait_for_close():
    """Wait until trading is over (hours are not assumed); returns the market status."""
    t0, fin0 = time.time(), None
    while True:
        status = (api("marketStatus") or {}).get("status", "")
        if "closed" in status.lower():
            return status
        if status.lower().startswith("market close"):   # 'Market Close (Statistics Being Finalized)'
            fin0 = fin0 or time.time()
            if time.time() - fin0 >= MAX_WAIT_FINAL or time.time() - t0 >= MAX_WAIT_OPEN:
                print(f"::warning::archiving while the market shows {status!r} (trading is over, statistics may "
                      f"still change); a later run replaces the day once it shows 'Market Closed'", flush=True)
                return status
        else:
            fin0 = None
            if time.time() - t0 > MAX_WAIT_OPEN:
                raise Fail(f"market still not closed after {MAX_WAIT_OPEN // 60} min (status: {status!r})")
        print(f"market status {status!r}; waiting 5 min", flush=True)
        time.sleep(300)


def collect():
    today = now().date()
    st = stored_status(today)
    if is_final(st):
        if not incomplete(today):
            print(f"{today}: already archived, nothing to do"); return
        print(f"{today}: archived, but {stored_gaps(today)[0]} trade ids are missing - fetching again to fill them",
              flush=True)
    elif st is not None:   # archived while CSE was still finalizing: replace it once the market shows 'Market Closed'
        status = (api("marketStatus") or {}).get("status", "")
        if "closed" not in status.lower():
            print(f"{today}: archived while {st!r}; market still {status!r}, a later run replaces it"); return
        print(f"{today}: archived while {st!r}; market now {status!r} - updating it with the final figures", flush=True)
    # 1. wait for the close
    status = wait_for_close()
    # 2. did anything trade today?
    ts = (api("tradeSummary") or {}).get("reqTradeSummery") or []
    last = max((day_of(x["lastTradedTime"]) for x in ts if x.get("lastTradedTime")), default=None)
    reported = recent_trading_days()
    if last != today and last is not None and last in reported and today not in reported \
            and (first_archived() is None or last >= first_archived()) and needs_collect(last):
        # A run that starts after midnight (GitHub delays schedules by hours on some days) still finds the previous
        # session's data: it is served until the next session opens (CSE resets parts of it before that: merge_stored
        # keeps what is already stored). The check below (trade stamps must be of this day) refuses reset data.
        print(f"{today}: no trading today; the session of {last} is not fully archived and still served - "
              f"archiving it", flush=True)
        today = last
    if last != today:
        if today in reported:
            raise Fail(f"dailyMarketSummery reports trading on {today} but tradeSummary is empty/stale "
                       f"(latest trade {last}); data may already be gone or the API changed")
        print(f"{today}: no trading today (latest trade {last}); nothing to archive"); return
    gh_output("day", today.isoformat())
    # 3. market-wide snapshots
    trades = {}
    rec = {"date": today.isoformat(), "fetched_at": now().isoformat(), "market_status": status, "tradeSummary": ts,
           "trades": trades}
    try:
        download(rec, ts, trades)
    except BaseException:   # keep what was downloaded (a cancelled run raises KeyboardInterrupt)
        save_backup(rec, "_partial"); raise
    save_backup(rec)
    stamps = [r["t"] for v in trades.values() for r in v["rows"] if r.get("t")]
    if not stamps or day_of(max(stamps)) != today:
        raise Fail("per-stock trade lists are empty or not for today (data reset or API change)")
    # 5. merge with what is stored for the day, then store (Turso, or local files when no database is configured)
    old = load_stored(today) if archived(today) else None
    if old is not None:
        added = merge_stored(rec, old)
        print(f"{today}: merged with the stored copy ({rec['merged']['stored_trades']} trades): "
              f"{added} trades added", flush=True)
    ids = add_checks(rec, calls)
    id_gaps, short = rec["checks"]["id_gaps"], rec["checks"]["short_stocks"]
    if old is not None and added == 0 and is_final(old.get("market_status", "")):
        if too_many_gaps(id_gaps, len(ids)):
            raise Fail(f"{today} still has {id_gaps} trade ids missing; the feed served none of them")
        print(f"{today}: nothing new, stored copy kept"); return
    size = store(rec)
    print(f"{today}: archived {len(ts)} stocks, {rec['checks']['trade_rows']} trades, {id_gaps} trade ids missing, "
          f"{size // 1024} KB compressed, {calls} requests")
    if too_many_gaps(id_gaps, len(ids)):
        raise Fail(f"saved, but {id_gaps} trade ids are missing from the feed (range {ids[0]}-{ids[-1]}, "
                   f"{len(ids)} trades); stocks short against tradeSummary: {short[:10]}")
    gh_output("archived", today.isoformat())
    gh_output("resolved", today.isoformat())
    if short:   # the feed is complete, so this is CSE's summary over-counting: report, do not fail
        msg = (f"{today}: trade feed complete ({id_gaps} trade ids missing), but tradeSummary reports "
               f"{sum(x.get('tradevolume') or 0 for x in ts)} trades against {len(ids)} in the feed; "
               f"{len(short)} stocks short (feed/summary): {short[:15]}")
        print(f"::warning::{msg}")
        if len(short) > max(3, 0.05 * len(ts)):   # many stocks: worth an issue (the workflow opens it)
            gh_output("mismatch", msg)


def download(rec, ts, trades):
    """Fill rec with the market-wide snapshots and `trades` with every trade of every stock in `ts`."""
    for name, ep, params, method in [
        ("detailedTrades", "detailedTrades", None, "POST"),
        ("marketSummery", "marketSummery", None, "POST"),
        ("dailyMarketSummery", "dailyMarketSummery", None, "POST"),
        ("marketIndices", "marketIndices", None, "POST"),
        ("GICSSectorSummery", "GICSSectorSummery", None, "POST"),
        ("getContributorsChart", "getContributorsChart", None, "POST"),
        ("getContributors", "getContributors", None, "POST"),
        ("mostActiveVolumes", "mostActiveVolumes", None, "POST"),
        ("list_by_market_cap", "list_by_market_cap", None, "POST"),
        ("aspi_minute", "chartData", {"symbol": "ASI", "chartId": 1, "period": 1}, "POST"),
        ("snp_minute", "chartData", {"symbol": "ASI", "chartId": 40, "period": 1}, "POST"),
        ("aspi_high_low", "sectorHighLow", {"sectorId": 1}, "POST"),
        ("snp_high_low", "sectorHighLow", {"sectorId": 40}, "POST"),
    ]:
        rec[name] = api(ep, params, method)
    # 4. every trade of every stock that traded (only served today)
    for x in ts:
        rows = (api("companyChartDataByStock", {"stockId": x["id"], "period": 1}) or {}).get("chartData") or []
        if len(rows) < 0.95 * (x.get("tradevolume") or 0):   # chart can exceed the count (crossings), not fall short
            rows2 = (api("companyChartDataByStock", {"stockId": x["id"], "period": 1}) or {}).get("chartData") or []
            rows = rows2 if len(rows2) > len(rows) else rows
        trades[x["symbol"]] = {"id": x["id"], "rows": rows}


def check():
    days = recent_trading_days()
    today = now().date()
    start = first_archived() or today   # days before the archive began are not "missing"
    days = sorted(d for d in days if d >= start)
    early = today in days and now().hour < 23 and not archived(today)   # today is only checked from 23:00
    bad = [d for d in days if (not archived(d) or incomplete(d)) and not (d == today and early)]
    status = ((api("marketStatus") or {}).get("status") or "").lower() if bad else ""
    if "closed" in status or status.startswith("market close"):
        # GitHub delays or drops whole days of collect runs; a missing session is still served until the next
        # session opens, and collect() archives it (today's, or the previous session in a run after midnight).
        print("missing or incomplete " + ", ".join(map(str, bad)) + "; market closed - collecting now", flush=True)
        try:
            collect()
        except Fail as e:
            print(f"collect: {e}", flush=True)
    bad = [d for d in bad if not archived(d) or incomplete(d)]
    if bad:
        gh_output("day", bad[0].isoformat())
        missing = [str(d) for d in bad if not archived(d)]
        gapped = [f"{d} ({stored_gaps(d)[0]} trade ids missing)" for d in bad if archived(d)]
        raise Fail("; ".join((["trading days missing from the archive: " + ", ".join(missing)] if missing else [])
                             + (["archived with trades missing: " + ", ".join(gapped)] if gapped else []))
                   + ". Same-day data cannot be fetched after it resets.")
    # Failure issues are closed per day (title "CSE archive failed <day>"): only for the days this check covered.
    if early:   # passed, but today is not covered: must not close a failure issue about today
        print(f"archive complete except today ({today}), which is only checked from 23:00")
        gh_output("resolved", " ".join(str(d) for d in days if d != today))
        return
    print("archive complete for checked trading days:", ", ".join(map(str, days)) or "none")
    gh_output("resolved", " ".join(sorted({str(d) for d in days} | {str(today)})))



def replay_indices():
    """Rebuild index_history (and macro_value mirror) from every gzipped archive_blob already stored in Turso."""
    if not TURSO_URL:
        raise Fail("TURSO_DATABASE_URL is not set")
    sql([(s, []) for s in SCHEMA])
    days = [r[0]["value"] for r in sql([("SELECT DISTINCT date FROM archive_blob ORDER BY date", [])])[0]["rows"]]
    total_rows = 0
    for day in days:
        total_rows += sync_index_history(load_stored(day))
    print(f"replayed {len(days)} archived day(s), {total_rows} index_history rows")
    return len(days), total_rows


def check_freshness(max_fx_lag_days=7):
    """Verify index_history covers every archived trading day and (when macro tables exist) FX is not stale."""
    if not TURSO_URL:
        return []
    problems = []
    missing_idx = sql([
        ("""SELECT a.date FROM archive_day a
            WHERE NOT EXISTS (SELECT 1 FROM index_history i WHERE i.date = a.date AND i.index_code = 'ASPI')
            ORDER BY a.date""", [])
    ])[0]["rows"]
    if missing_idx:
        dates = [r[0]["value"] for r in missing_idx]
        problems.append(f"index_history missing ASPI for {len(dates)} archived day(s): {', '.join(dates[:5])}")

    tables = sql([("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'macro_value'", [])])[0]["rows"]
    if tables:
        res = sql([
            ("SELECT MAX(date) FROM archive_day", []),
            ("SELECT MAX(date) FROM macro_value WHERE series_id = 'fx.usd.spot_daily'", []),
        ])
        max_arch = res[0]["rows"][0][0].get("value") if res[0]["rows"] else None
        max_fx = res[1]["rows"][0][0].get("value") if res[1]["rows"] else None
        if max_arch and max_fx:
            lag = (dt.date.fromisoformat(max_arch) - dt.date.fromisoformat(max_fx)).days
            if lag > max_fx_lag_days:
                problems.append(f"fx.usd.spot_daily lags latest archive_day ({max_arch}) by {lag} days (latest FX {max_fx})")
    return problems


def upload(path):
    """Load a saved day file (data/YYYY/MM/date.json.gz, or a backup from a run's artifact, partial ones included)
    into Turso, merged with what is stored for that day: it can only add trades."""
    if not TURSO_URL:
        raise Fail("TURSO_DATABASE_URL is not set")
    with gzip.open(path, "rt", encoding="utf-8") as f:
        rec = json.load(f)
    rec.setdefault("trades", {})
    old = load_stored(rec["date"])
    added = merge_stored(rec, old) if old else None
    add_checks(rec, (rec.get("checks") or {}).get("requests", 0))
    print(f"{rec['date']}: uploaded, {store(rec) // 1024} KB compressed, {rec['checks']['trade_rows']} trades, "
          f"{rec['checks']['id_gaps']} trade ids missing" + (f", {added} added to the stored copy" if old else ""))


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "collect"
    try:
        if mode == "upload":
            upload(sys.argv[2])
        elif mode == "replay-indices":
            replay_indices()
        elif mode == "check-freshness":
            probs = check_freshness()
            if probs:
                raise Fail("; ".join(probs))
            print("freshness checks passed")
        else:
            {"collect": collect, "check": check}[mode]()
    except Fail as e:
        msg = f"{mode} failed at {now():%Y-%m-%d %H:%M} Colombo: {e}"
        print(msg, file=sys.stderr)
        gh_output("error", msg.replace("\n", " "))
        sys.exit(1)
