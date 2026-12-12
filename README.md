# CSE market collector

Scheduled collector for Colombo Stock Exchange data that the cse.lk website API serves only for the current day:
every trade of every stock, volume at each price, index by minute, and the day's market, sector and foreign-flow
snapshots. Runs on GitHub Actions (`.github/workflows/archive.yml`, script `collect.py`, Python standard library)
and stores into a private Turso (libSQL) database; this repository holds code only.

Also here: the **event calendar** job (dividends, rights issues, AGMs, results dates; `events/`, workflow
`.github/workflows/events.yml`), described in [events/README.md](events/README.md).

## Storage

Set repository secrets `TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN`. Tables:

| Table | Contents |
|---|---|
| `archive_day` | One row per archived trading day (stocks, trade rows, size, fetch time). Written after `archive_blob`, `trade` and `day_summary`: a day counts as archived only when those are stored (the derived `price_history` and `index_history` rows follow; if they fail, `replay-indices` rebuilds them) |
| `trade` | Every trade: `trade_id`, `date`, `symbol`, `t` (ms), `price`, `qty` |
| `day_summary` | Per stock per day: open, high, low, close, previous close, share volume, trades, turnover, market cap |
| `archive_blob` | The complete raw day (gzip JSON, 1 MB parts, ordered by `part`): `tradeSummary`, `trades`, `detailedTrades`, `marketSummery`, `dailyMarketSummery`, `marketIndices`, `GICSSectorSummery`, `getContributorsChart`, `getContributors`, `mostActiveVolumes`, `list_by_market_cap`, `aspi_minute`, `snp_minute`, `aspi_high_low`, `snp_high_low`, `checks` |

Without the secrets, `collect.py` writes `data/YYYY/MM/YYYY-MM-DD.json.gz` locally instead;
`python collect.py upload <file>` loads such a file into Turso.

## Trades are never lost or overwritten

- **Backups.** Every download is written to `data/backup/<day>_<time>.json.gz` before it is stored (a download cut
  short by an error or a cancelled run as `..._partial.json.gz`), and the workflow keeps that folder as the run
  artifact `cse-download-<run id>-<attempt>` for 90 days, whatever the outcome. To restore a day: download the
  artifact from the run page, then `python collect.py upload <file>` with the Turso secrets set.
- **Merge, never replace.** Trades do not change after the close, so a later download of a stored day (the final
  figures after `Statistics Being Finalized`, a retry of an incomplete day, an `upload`) is merged into what is
  stored: trades by trade id and per-stock summaries by symbol are the union of both, everything else comes from
  the new download. `store()` itself refuses to replace a day with fewer trades. Before this, on 11 Dec 2026 a
  run replaced the complete provisional 10 Dec (11,691 trades) with a download from a partly reset feed (2,324).

## Schedule and edge cases

- Runs every day at 14:50, 16:30, 19:00 and 22:00 Colombo time; the first successful run saves the day and the rest
  do nothing. Nothing about trading days or hours is hard-coded:
  - holidays and weekends: nothing traded today, so nothing is saved;
  - extended or late sessions: the run waits (up to 320 min, since GitHub sometimes starts scheduled runs hours
    off time, mid-session) until the API reports the market closed;
  - after the close CSE shows `Market Close (Statistics Being Finalized)` for up to 2+ hours before `Market Closed`.
    Trading is over, so after 60 min of that the run archives the day anyway, and a later run updates it (merged,
    see above) once the market shows `Market Closed` (the status at archive time is the `market_status` field of
    the raw blob);
  - special weekend sessions: picked up, because the runs are daily.
- Checks at 23:15 (today) and 08:00 (previous day) compare the archive with the trading days the API itself
  reports, which catches days when GitHub skipped or delayed every run. A check that finds a session missing while
  the market is closed collects it on the spot (the last session is served until the next one opens). Before
  23:00 a check does not cover today, so it never closes a failure issue about today.
- On any failure an issue labelled `collection-failure` titled `CSE archive failed <day>` is opened (or commented
  on, for the same day), which emails the repo owner. It is closed only by a run that archives that day completely
  or a check that verifies it; success on another day leaves it open, and so does a run that finds nothing to do.
  Rerun by hand from Actions -> CSE daily archive -> Run workflow.
- Completeness is judged by trade ids, which run in one market-wide sequence: a day is flagged when more than
  max(50, 1%) ids are missing inside the day's range (normal days: 0-21). While the day is still served, later runs
  and checks fetch it again and merge in the missing trades; a check fails while a recent day is incomplete. Stocks whose trade list is shorter than
  the per-stock summary count only raise a warning: on some days CSE's summary counts exceed the complete feed.
  When more than max(3, 5%) stocks are short, an issue labelled `count-mismatch` is opened (never auto-closed).
- Requests are sequential, about 2 seconds apart (~300 per day).
