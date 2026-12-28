-- Run in the Databricks SQL editor after notebook 02.

-- 1. Did the latest run reconcile?
SELECT batch_id, status, count(*) AS checks
FROM workspace.etlmod_ops.reconciliation
WHERE run_id = (SELECT max_by(run_id, checked_at) FROM workspace.etlmod_ops.reconciliation)
GROUP BY batch_id, status
ORDER BY batch_id;

-- 2. Why were records held back?
SELECT source_name, status, array_join(failed_rules, ', ') AS rules, count(*) AS records
FROM workspace.etlmod_silver.quarantine
GROUP BY ALL
ORDER BY records DESC;

-- 3. Net flow by segment, using the segment the customer had on the day.
SELECT f.txn_date, c.segment, sum(f.net_amount_usd) AS net_usd
FROM workspace.etlmod_gold.fact_transaction f
JOIN workspace.etlmod_gold.dim_customer c ON c.customer_sk = f.customer_sk
GROUP BY f.txn_date, c.segment
ORDER BY f.txn_date, c.segment;

-- 4. Three-day moving total per branch.
SELECT txn_date, branch_code, net_amount_usd,
       sum(net_amount_usd) OVER (
         PARTITION BY branch_code ORDER BY txn_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS net_usd_3_days
FROM workspace.etlmod_gold.kpi_branch_daily
ORDER BY branch_code, txn_date;
