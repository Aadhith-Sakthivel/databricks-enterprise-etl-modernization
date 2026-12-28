"""Gold: a star schema plus two business summaries."""

from __future__ import annotations

from pyspark.sql import SparkSession

from etlmod.config import PipelineConfig


def build_dimensions(spark: SparkSession, cfg: PipelineConfig) -> None:
    spark.sql(f"""
        CREATE OR REPLACE VIEW {cfg.table("gold", "dim_customer")} AS
        SELECT customer_sk, customer_id, full_name,
               concat(left(email, 1), '***', substring(email, instr(email, '@'))) AS email_masked,
               country, segment, preferred_channel, effective_from, effective_to, is_current
        FROM {cfg.table("silver", "customer_history")}
    """)
    spark.sql(f"""
        CREATE OR REPLACE VIEW {cfg.table("gold", "dim_account")} AS
        SELECT a.account_no, a.customer_id, a.product_code, p.product_name, p.category,
               a.open_date, a.status, a.branch_code
        FROM {cfg.table("silver", "account")} a
        LEFT JOIN {cfg.table("silver", "product")} p ON p.product_code = a.product_code
    """)
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table("gold", "dim_date")} USING DELTA AS
        SELECT cast(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS calendar_date,
               year(d) AS year, quarter(d) AS quarter, month(d) AS month,
               date_format(d, 'EEEE') AS day_name, dayofweek(d) IN (1, 7) AS is_weekend
        FROM (SELECT explode(sequence(DATE '2026-01-01', DATE '2026-12-31')) AS d)
    """)


def load_fact(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    """Adds this batch's transactions, linked to the customer version in force at the time."""
    spark.sql(f"""
        MERGE INTO {cfg.table("gold", "fact_transaction")} t
        USING (
          SELECT x.txn_id, c.customer_sk, x.account_no, a.product_code,
                 cast(date_format(x.txn_date, 'yyyyMMdd') AS INT) AS date_key,
                 x.txn_ts, x.txn_date, x.direction, x.txn_code, x.amount, x.currency,
                 x.net_amount_usd, x.branch_code, x.channel, x.batch_id
          FROM {cfg.table("silver", "transaction")} x
          JOIN {cfg.table("silver", "account")} a ON a.account_no = x.account_no
          LEFT JOIN {cfg.table("silver", "customer_history")} c
            ON c.customer_id = a.customer_id
           AND x.txn_ts >= c.effective_from AND x.txn_ts < c.effective_to
          WHERE x.batch_id = '{batch_id}'
        ) s ON t.txn_id = s.txn_id
        WHEN NOT MATCHED THEN INSERT *
    """)


def build_summaries(spark: SparkSession, cfg: PipelineConfig) -> None:
    fact = cfg.table("gold", "fact_transaction")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table("gold", "kpi_branch_daily")} USING DELTA AS
        SELECT txn_date, branch_code, count(*) AS txn_count,
               sum(net_amount_usd) AS net_amount_usd,
               sum(CASE WHEN direction = 'C' THEN net_amount_usd ELSE 0 END) AS credits_usd,
               sum(CASE WHEN direction = 'D' THEN -net_amount_usd ELSE 0 END) AS debits_usd
        FROM {fact} GROUP BY txn_date, branch_code
    """)
    spark.sql(f"""
        CREATE OR REPLACE TABLE {cfg.table("gold", "kpi_segment_country")} USING DELTA AS
        SELECT c.country, c.segment, count(*) AS txn_count,
               count(DISTINCT c.customer_id) AS active_customers,
               sum(f.net_amount_usd) AS net_amount_usd
        FROM {fact} f JOIN {cfg.table("gold", "dim_customer")} c ON c.customer_sk = f.customer_sk
        GROUP BY c.country, c.segment
    """)


def load_batch(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    build_dimensions(spark, cfg)
    load_fact(spark, cfg, batch_id)
    build_summaries(spark, cfg)
