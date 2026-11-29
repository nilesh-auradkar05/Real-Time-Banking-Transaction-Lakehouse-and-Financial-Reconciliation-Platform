# banking_dbt

dbt project that turns landed Debezium envelopes in `RAW.CDC_EVENTS` into the Czech banking star schema. Modelling rules live in [`../docs/data_model.md`](../docs/data_model.md).

| Layer | Models | Materialization |
|---|---|---|
| Staging | `stg_cdc_events`: one row per Kafka topic, partition and offset | view |
| Silver | `fin_*` current state per source key, deletes kept as `is_deleted`; `fin_{account,client,loan}_history` SCD2 versions | table |
| Gold | Shared dimensions, `fact_transaction`, `fact_account_balance_daily`, `fact_loan`, `bridge_account_client` | table |
| Marts (`MARTS`) | Business-ready tables Power BI reads, each with an enforced contract and a declared grain | table |
| Snapshots (`SNAPSHOTS`) | History of state the warehouse derives itself: customer segment and risk band, replay-run quality | snapshot |

## Conventions

- **Event order** is WAL position, then commit time, then Kafka coordinates (`cdc_order_desc`).
- **SCD2** comes from one macro, `cdc_scd2_history`. Versions run on the source commit clock and each key's first version starts at `1900-01-01`.
- **Origin** is the source value, `czech_original` or `faker_synthetic`. Anything else fails `assert_origin_known`.
- **Conditional keys** `order_key`, `loan_key` and `card_key` are `-1` when not applicable and `-2` when expected but unmatched.
- **Daily balances** chain on the natural `account_id`, because `account_key` changes with every SCD2 version.

## Marts and snapshots

| Table | Grain |
|---|---|
| `fct_account_balance_monthly` | Account × month, first active month to the as-of month; idle months carry the closing balance forward |
| `mart_loan_portfolio_monthly` | Loan × month, grant to the as-of month; repayment progress, arrears, current status |
| `mart_customer_360` | Current client; balance, activity, loans, `segment`, `risk_band` |
| `mart_transaction_daily` | Business date × origin × transaction type × branch region |
| `mart_reconciliation_daily` | Business date; account-day balance checks |
| `mart_replay_run_quality` | Replay run; delivery figures, latency, throughput |

- **Contracts** are enforced for every mart (`models/marts/schema.yml`). Renaming or retyping a column is a breaking change for the Power BI model, declared as an exposure.
- **As-of date** is the latest posted business date, not today: the replayed history ends in 2018.
- **Segment thresholds** are `vars` in `dbt_project.yml` (`segment_premium_balance`, `segment_standard_balance`, `segment_inactive_days`, `risk_payments_behind_medium`).
- **Snapshots** record only derived state. Source-table history comes from CDC through `cdc_scd2_history`; a snapshot would only see the state at each run. `dbt build` runs them in dependency order, and `--full-refresh` does not reset them.

CI covers the first snapshot run only (see `ci/README.md`). Check the MERGE path on Snowflake once:

```bash
uv run dotenv -f snowflake/.env run -- \
  dbt snapshot --project-dir banking_dbt --profiles-dir banking_dbt/profiles   # unchanged data
```
```sql
-- Expect 0: an unchanged re-run must not open a second version.
SELECT COUNT(*) FROM (
  SELECT client_id FROM SNAPSHOTS.SNAP_CUSTOMER_SEGMENT WHERE dbt_valid_to IS NULL
  GROUP BY 1 HAVING COUNT(*) > 1);
```

## Run

```bash
# Snowflake: dbt reads credentials from the environment, never from .env files.
# dotenv loads snowflake/.env literally, as Compose does; `source` would expand a `$` in a password.
# uv runs the project's dbt-core 1.10, the version Airflow and CI use.
uv run dotenv -f snowflake/.env run -- \
  dbt build --project-dir banking_dbt --profiles-dir banking_dbt/profiles

# No credentials: build and check on the fakesnow emulator, as CI does
uv run python ci/run_dbt_emulator.py
```
