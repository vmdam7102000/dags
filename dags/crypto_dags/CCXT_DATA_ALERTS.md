# CCXT OHLCV data alerts

The three monitors query the database independently of ingest/aggregation status:

| DAG | UTC schedule | Vietnam time | Check ID | Data scanned |
| --- | --- | --- | --- | --- |
| `monitor_ccxt_ohlcv_3m_dag` | `15 * * * *` | Every hour at :15 | `ccxt_ohlcv_recent` | Last 7 days of 3m history |
| `monitor_ccxt_ohlcv_3m_history_dag` | `30 2 * * *` | Daily at 09:30 | `ccxt_ohlcv` | All 3m history |
| `monitor_ccxt_ohlcv_aggregates_dag` | `30 1 * * *` | Daily at 08:30 | `ccxt_ohlcv` | All 15m/1h/2h/4h/8h/1d/7d history |

All three DAGs start paused, have `catchup=False`, permit one active run, and limit a
task to 50 minutes. Each query is limited to 120 seconds and each batch runs in its own
short read transaction. Settings are in `include/config/crypto_configs/ohlcv_alerts.yml`;
table names and bucket widths come from existing ingest/aggregation configs.

## What a missing candle means

The monitored roster is exactly the ingest roster, including its exclusions.
For each symbol/exchange, the baseline is the earliest aligned, closed 3m candle
seen in the database. A successful scan persists this baseline. Backfills can
move it earlier; deleting the first candles does not move it later.

Before this first observed baseline the exchange's listing history is unknown;
the monitor does not claim coverage there. Pairs removed from the ingest roster
become inactive. A completely empty roster is an error, not a healthy result.

The end-exclusive expected interval contains only candles closed for at least
10 minutes (3m) or 20 minutes (aggregates). Aggregates start at the first full
bucket after the raw baseline. A new pair without a full bucket is `pending`;
without a raw baseline the 3m check reports `NO_DATA` and aggregates wait for a
baseline. These pending checks cannot announce recovery.

The database counts missing candles using `LAG(timestamp)` and prefix/tail
checks. It returns only totals and up to five newest missing ranges (`ORDER BY start_ms DESC`)
per pair/timeframe. Off-grid timestamps cannot replace an expected candle. OHLCV values and whether
an aggregate was built from complete raw input are outside this presence check.
Some venues omit candles when there are no trades; those omissions are reported
as gaps under the continuous-candle policy.

Weekly buckets retain the existing Unix-epoch alignment: Thursday 00:00 UTC.
The weekly aggregation DAG now runs Thursday 00:30 UTC, and the `15m`–`1d`
aggregation DAGs are staggered across minutes `:05`–`:10` after bucket close so
`3m` ingest completes first. All seven scheduled aggregation DAGs use
`data_interval_end` with `catchup=False`; manual `since`, `until`/`end`, and
`symbols` remain available. Batches end on bucket boundaries.

## Deployment

1. Run the migration against the data database using a deployment account:

   ```bash
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 \
     -f dags/crypto_dags/sql/20261101_add_data_alert_state.sql
   ```

   Grant the Airflow database role `USAGE` on schema `monitoring` and
   `SELECT`, `INSERT`, `UPDATE` on `monitoring.data_alert_state`. It also needs
   read access to the existing roster and OHLCV tables. DAGs never create tables.

2. Inspect existing OHLCV indexes. Each table should have a B-tree beginning with
   `(symbol, exchange, timestamp)`; the existing primary key normally supplies it:

   ```sql
   SELECT tablename, indexdef FROM pg_indexes
   WHERE schemaname = 'raw_crypto_data' AND tablename LIKE 'ohlcv_%'
   ORDER BY tablename, indexname;
   ```

3. Trigger the three DAGs manually in read-only mode:

   ```bash
   airflow dags trigger monitor_ccxt_ohlcv_3m_dag --conf '{"dry_run": true}'
   airflow dags trigger monitor_ccxt_ohlcv_3m_history_dag --conf '{"dry_run": true}'
   airflow dags trigger monitor_ccxt_ohlcv_aggregates_dag --conf '{"dry_run": true}'
   ```

   Dry runs log proposed Telegram messages, counts, and scan duration. They
   neither send messages nor persist state, and can run before the migration.
   Verify against real database samples and confirm the daily full-history
   scan finishes in less than 50 minutes before enabling the schedules.
   A full scan may be costly for long histories; `batch_size` limits how long
   each read transaction holds table locks, not the total rows scanned.

4. Configure Airflow Variables `telegram_bot_token` and `telegram_chat_id`
   through the secrets backend or Airflow UI. The bot must be allowed to send to
   that chat. Secrets are loaded at task execution only. Enable the three DAGs
   after validating dry-run output and database load.

The first successful scan sends new issues, later scans remind after the
configured cooldown (`11.5h` for 3m recent, `23.5h` for 3m full-history and aggregates)
— or immediately if `missing_count` increases or a newer gap appears — and the
next successful healthy check sends recovery. Aggregates are only reminded after
their daily check; no hourly cached reminders are sent.
Messages contain local timestamps, missing counts/ranges, and the Airflow log
link. Multi-message deliveries pause `inter_message_delay_seconds` (3.1s) between
messages and automatically compact large outbreaks into at most `max_messages_per_run`
(5) messages while still recording receipts for every entity. Missing data is an
alert result, so successful alert delivery completes the DAG normally.
Query/configuration/delivery failures fail the DAG.

Delivery receipts are stored after each successful message. Retrying the same
DAG run skips confirmed messages, including after partial delivery. A process
crash after Telegram accepts a message but before its receipt commits can still
cause a duplicate; the Bot API does not offer an idempotency key. An ambiguous
network timeout has the same limitation.

## Reuse and tests

`plugins/data_alerts/state.py` consumes `CheckResult(check_id, dataset,
entity_key, status, checked_at, details)` and handles persistence/cooldown state;
`formatting.py` builds detailed and compacted digests; `telegram.py` delivers
plain text with bounded retries; `ccxt.py` groups monitor options in `MonitorConfig`.
A different data source can add its own checker and reuse these modules. Call
`store_results` only with a complete successful scan of the specified dataset scope;
do not use absence of a result to mark data healthy.

Unit tests:

```bash
python -m pytest -q tests/test_data_alerts.py tests/test_ohlcv_aggregation_window.py
```

Integration tests require a disposable Postgres database whose name ends in
`_test`. They replace the `ccxt_alert_test` and `monitoring` schemas in that
database. They never discover a production connection automatically.

```bash
CCXT_ALERT_TEST_DSN='dbname=ccxt_alert_test host=/path/to/test/socket' \
  python -m pytest -q tests/test_data_alerts_postgres.py
```
