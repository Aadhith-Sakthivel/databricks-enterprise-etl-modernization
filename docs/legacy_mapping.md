# From DataStage stages to Databricks

The legacy side is a simulation. No DataStage export was used, and the job names below are invented for this project. The table shows how typical DataStage stages were translated.

| Simulated legacy job | Typical DataStage stages | Migrated to |
|---|---|---|
| `JB_LOAD_CUSTOMER` | Sequential File, Transformer, Change Capture, SCD | `silver.load_customers`, `scd2.merge_customers` |
| `JB_LOAD_ACCOUNT` | Complex Flat File with a copybook, Lookup | `mainframe.decode_records`, `silver.load_accounts` |
| `JB_LOAD_TRANSACTION` | Complex Flat File, Lookup, Transformer, Remove Duplicates, reject link | `silver.load_transactions`, `silver.quarantine` |
| `JB_AGG_BRANCH_DAILY` | Aggregator | `gold.build_summaries` |
| `SEQ_DAILY_LOAD` | Job Sequence | `runner.run_pipeline` |

## Field rules

| Target | Source | Rule |
|---|---|---|
| `silver.transaction.amount` | `TXN-AMT` | COMP-3 `S9(9)V99` to `DECIMAL(11,2)`. Unreadable bytes are rejected. |
| `silver.transaction.txn_ts` | `TXN-DATE`, `TXN-TIME` | Combined. Impossible dates are rejected. |
| `silver.transaction.net_amount_usd` | `TXN-AMT`, `FX_RATE`, `DR-CR-IND` | Amount times rate, **cut** to two decimals, negative for debits. |
| `silver.customer_history.country` | `CUSTOMER.country` | Trimmed and upper-cased before change detection. |
| `gold.fact_transaction.customer_sk` | `TXN` to `ACCT` to `CUST` | The customer version in force at `txn_ts`. |

The legacy job cuts decimals instead of rounding them. The migrated pipeline keeps that behaviour so the parallel run can match to the cent. Set `fx_rounding: half_up` in `conf/pipeline.yml` to see what the more usual rule would change.
