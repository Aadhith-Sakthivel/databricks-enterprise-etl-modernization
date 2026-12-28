# Data dictionary

All schemas are in the `workspace` catalog. All data is synthetic.

| Table | One row per | Notes |
|---|---|---|
| `etlmod_bronze.customer`, `product`, `fx_rate` | source row per batch | Every column is text, as received |
| `etlmod_bronze.acctmast`, `tranfile` | source record per batch | `raw_record` holds the original bytes |
| `etlmod_bronze.control` | source file per batch | Record count and amount total declared by the source |
| `etlmod_silver.customer_history` | customer version | SCD Type 2. `effective_to` is exclusive |
| `etlmod_silver.account` | account | Latest version only |
| `etlmod_silver.product`, `fx_rate` | product; currency and day | |
| `etlmod_silver.transaction` | posted transaction | `source_batch_id` delivered it, `batch_id` accepted it |
| `etlmod_silver.quarantine` | held record | Status is `OPEN`, `DUPLICATE` or `RESOLVED` |
| `etlmod_gold.fact_transaction` | posted transaction | Clustered by `txn_date`, `branch_code` |
| `etlmod_gold.dim_customer` | customer version | View with a masked email |
| `etlmod_gold.dim_account`, `dim_date` | account; day | |
| `etlmod_gold.kpi_branch_daily` | branch and day | Compared with the legacy output |
| `etlmod_gold.kpi_segment_country` | country and segment | |
| `etlmod_ops.reconciliation` | check per batch per run | Expected, actual, difference, status |
| `etlmod_ops.batch_audit` | step per batch per run | Duration, status and error text |

## Quality rules

| Source | Rule | Effect |
|---|---|---|
| Customer | `CUSTOMER_ID_FORMAT`, `NAME_PRESENT`, `COUNTRY_KNOWN`, `UPDATED_AT_VALID` | Reject |
| Customer | `EMAIL_FORMAT` | Keep the row and record a warning |
| Account | `ACCOUNT_NO_FORMAT`, `CUSTOMER_KNOWN`, `BALANCE_READABLE` | Reject |
| Transaction | `TXN_ID_FORMAT`, `DATE_VALID`, `DATE_NOT_IN_FUTURE`, `AMOUNT_READABLE`, `AMOUNT_POSITIVE`, `DIRECTION_KNOWN`, `ACCOUNT_KNOWN`, `FX_RATE_AVAILABLE` | Reject |

A transaction rejected only because its account is unknown is tried again in later batches.
