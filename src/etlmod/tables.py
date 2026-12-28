"""Explicit table definitions. Creating them is safe to repeat."""

from __future__ import annotations

from pyspark.sql import SparkSession

from etlmod.config import LAYERS, PipelineConfig

_AUDIT = "batch_id STRING NOT NULL, source_file STRING, record_no BIGINT, ingested_at TIMESTAMP"

DDL: dict[tuple[str, str], str] = {
    ("bronze", "customer"): "customer_id STRING, full_name STRING, email STRING, country STRING, "
    f"segment STRING, updated_at STRING, {_AUDIT}",
    ("bronze", "product"): f"product_code STRING, product_name STRING, category STRING, {_AUDIT}",
    ("bronze", "fx_rate"): f"rate_date STRING, currency STRING, usd_rate STRING, {_AUDIT}",
    ("bronze", "acctmast"): f"raw_record BINARY, {_AUDIT}",
    ("bronze", "tranfile"): f"raw_record BINARY, {_AUDIT}",
    ("bronze", "control"): "batch_id STRING NOT NULL, source_name STRING, records BIGINT, "
    "amount_total DECIMAL(18,2)",
    ("silver", "customer_history"): "customer_sk BIGINT NOT NULL, customer_id STRING NOT NULL, "
    "full_name STRING, email STRING, country STRING, segment STRING, preferred_channel STRING, "
    "dq_warnings ARRAY<STRING>, row_hash STRING, effective_from TIMESTAMP, effective_to TIMESTAMP, "
    "is_current BOOLEAN, source_updated_at TIMESTAMP, batch_id STRING",
    ("silver", "product"): "product_code STRING NOT NULL, product_name STRING, category STRING, "
    "batch_id STRING",
    ("silver", "fx_rate"): "rate_date DATE NOT NULL, currency STRING NOT NULL, usd_rate DECIMAL(12,6), "
    "batch_id STRING",
    ("silver", "account"): "account_no STRING NOT NULL, customer_id STRING, product_code STRING, "
    "open_date DATE, status STRING, ledger_balance DECIMAL(13,2), branch_code STRING, "
    "last_updated DATE, batch_id STRING",
    ("silver", "transaction"): "txn_id STRING NOT NULL, account_no STRING, txn_ts TIMESTAMP, "
    "txn_date DATE, direction STRING, txn_code STRING, amount DECIMAL(11,2), currency STRING, "
    "usd_rate DECIMAL(12,6), net_amount_usd DECIMAL(18,2), branch_code STRING, channel STRING, "
    "record_id STRING, source_batch_id STRING, batch_id STRING",
    ("silver", "quarantine"): "record_id STRING NOT NULL, source_name STRING, batch_id STRING, "
    "failed_rules ARRAY<STRING>, status STRING, payload STRING, first_seen_at TIMESTAMP, "
    "resolved_batch_id STRING",
    ("gold", "fact_transaction"): "txn_id STRING NOT NULL, customer_sk BIGINT, account_no STRING, "
    "product_code STRING, date_key INT, txn_ts TIMESTAMP, txn_date DATE, direction STRING, "
    "txn_code STRING, amount DECIMAL(11,2), currency STRING, net_amount_usd DECIMAL(18,2), "
    "branch_code STRING, channel STRING, batch_id STRING",
    ("ops", "reconciliation"): "run_id STRING, batch_id STRING, check_name STRING, "
    "expected STRING, actual STRING, difference DECIMAL(20,2), status STRING, checked_at TIMESTAMP",
    ("ops", "batch_audit"): "run_id STRING, batch_id STRING, step STRING, status STRING, "
    "started_at TIMESTAMP, seconds DOUBLE, detail STRING",
}
CLUSTERING = {("gold", "fact_transaction"): "txn_date, branch_code"}


def create_all(spark: SparkSession, cfg: PipelineConfig) -> None:
    for layer in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema(layer)}")
    for (layer, name), columns in DDL.items():
        cluster = CLUSTERING.get((layer, name))
        suffix = f" CLUSTER BY ({cluster})" if cluster else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(layer, name)} ({columns}) USING DELTA{suffix}")


def drop_all(spark: SparkSession, cfg: PipelineConfig) -> None:
    """Removes this project's schemas only. Used by tests and the reset cell in the setup notebook."""
    for layer in LAYERS:
        spark.sql(f"DROP SCHEMA IF EXISTS {cfg.schema(layer)} CASCADE")
