"""Proves the migrated tables against the source control files and the legacy output.

Every batch is checked "as of" that batch: later data is filtered out, so the checks give the
same answer whether they run straight away or after further batches have been loaded.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from etlmod import mainframe
from etlmod.config import PipelineConfig
from etlmod.legacy import copybook

log = logging.getLogger(__name__)


class ReconciliationError(RuntimeError):
    pass


def _value(df: DataFrame) -> Decimal:
    return Decimal(str(df.first()[0] or 0))


def _control_checks(spark, cfg, batch_id) -> list[tuple]:
    checks = []
    control = {
        r["source_name"]: r
        for r in spark.table(cfg.table("bronze", "control")).where(F.col("batch_id") == batch_id).collect()
    }
    missing = {"CUSTOMER", "PRODUCT", "FX_RATE", "ACCTMAST", "TRANFILE"} - set(control)
    if missing:  # a check that cannot run must not look like a check that passed
        raise ReconciliationError(f"Batch {batch_id} has no control totals for {sorted(missing)}")
    amounts = {"ACCTMAST": "ledger_bal", "TRANFILE": "txn_amt"}
    for name, row in sorted(control.items()):
        bronze = spark.table(cfg.table("bronze", name.lower())).where(F.col("batch_id") == batch_id)
        checks.append((f"control_count:{name}", row["records"], bronze.count()))
        if name in amounts:
            decoded = mainframe.decode_records(bronze, copybook.load(name))
            total = _value(decoded.agg(F.sum(amounts[name])))
            checks.append((f"control_amount:{name}", row["amount_total"], total))
    return checks


def _internal_checks(spark, cfg, batch_id) -> list[tuple]:
    up_to_batch = F.col("batch_id") <= batch_id
    silver_txn = spark.table(cfg.table("silver", "transaction")).where(up_to_batch)
    all_facts = spark.table(cfg.table("gold", "fact_transaction"))
    fact = all_facts.where(up_to_batch)
    history = spark.table(cfg.table("silver", "customer_history"))
    bronze = spark.table(cfg.table("bronze", "tranfile")).where(up_to_batch)
    # A record released by a later batch was still being held at this point.
    held = (
        spark.table(cfg.table("silver", "quarantine"))
        .where(up_to_batch)
        .where(f"source_name = 'TRANFILE' AND (status <> 'RESOLVED' OR resolved_batch_id > '{batch_id}')")
    )
    silver_count = silver_txn.count()
    overlaps = (
        history.alias("a")
        .join(history.alias("b"), "customer_id")
        .where("a.effective_from < b.effective_from AND a.effective_to > b.effective_from")
    )
    not_one_current = (
        history.groupBy("customer_id").agg(F.sum(F.col("is_current").cast("int")).alias("n")).where("n <> 1")
    )
    return [
        ("every_record_accounted_for", bronze.count(), silver_count + held.count()),
        ("silver_txn_id_unique", silver_count, silver_txn.select("txn_id").distinct().count()),
        ("fact_count_equals_silver", silver_count, fact.count()),
        (
            "fact_amount_equals_silver",
            _value(silver_txn.agg(F.sum("net_amount_usd"))),
            _value(fact.agg(F.sum("net_amount_usd"))),
        ),
        (
            "branch_summary_equals_fact",
            _value(all_facts.agg(F.sum("net_amount_usd"))),
            _value(spark.table(cfg.table("gold", "kpi_branch_daily")).agg(F.sum("net_amount_usd"))),
        ),
        ("fact_without_customer", 0, fact.where("customer_sk IS NULL").count()),
        ("customers_without_one_current_version", 0, not_one_current.count()),
        ("customer_versions_overlapping", 0, overlaps.count()),
    ]


def legacy_differences(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> DataFrame:
    """One row per date and branch where the legacy and migrated totals disagree."""
    legacy = (
        spark.read.option("header", True)
        .option("sep", "|")
        .schema("txn_date DATE, branch_code STRING, txn_count BIGINT, net_amount_usd DECIMAL(18,2)")
        .csv(f"{cfg.batch_path(batch_id)}/legacy_dw/FACT_DAILY.csv")
        .withColumnsRenamed({"txn_count": "legacy_count", "net_amount_usd": "legacy_usd"})
    )
    migrated = (
        spark.table(cfg.table("gold", "fact_transaction"))
        .where(F.col("batch_id") <= batch_id)
        .groupBy("txn_date", "branch_code")
        .agg(F.count("*").alias("new_count"), F.sum("net_amount_usd").alias("new_usd"))
    )
    return legacy.join(migrated, ["txn_date", "branch_code"], "full").where(
        "NOT (legacy_count <=> new_count) OR NOT (legacy_usd <=> new_usd)"
    )


def _parallel_run_checks(spark, cfg, batch_id) -> list[tuple]:
    reader = spark.read.option("header", True).option("sep", "|")
    folder = f"{cfg.batch_path(batch_id)}/legacy_dw"
    totals = (
        reader.schema("txn_date DATE, branch_code STRING, txn_count BIGINT, net_amount_usd DECIMAL(18,2)")
        .csv(f"{folder}/FACT_DAILY.csv")
        .agg(F.sum("txn_count"), F.sum("net_amount_usd"))
        .first()
    )
    fact = spark.table(cfg.table("gold", "fact_transaction")).where(F.col("batch_id") <= batch_id)
    ours = fact.agg(F.count("*"), F.sum("net_amount_usd")).first()
    legacy_customers = (
        spark.read.option("header", True)
        .option("sep", "|")
        .schema("customer_id STRING, version_count BIGINT, current_segment STRING")
        .csv(f"{folder}/DIM_CUSTOMER_VERSIONS.csv")
    )
    migrated_customers = (
        spark.table(cfg.table("silver", "customer_history"))
        .where(F.col("batch_id") <= batch_id)
        .groupBy("customer_id")
        .agg(F.count("*").alias("n"), F.max_by("segment", "effective_from").alias("seg"))
    )
    customer_diffs = legacy_customers.join(migrated_customers, "customer_id", "full").where(
        "NOT (version_count <=> n) OR NOT (current_segment <=> seg)"
    )
    return [
        ("legacy_txn_count", totals[0], ours[0]),
        ("legacy_net_amount_usd", totals[1], ours[1]),
        ("legacy_branch_day_differences", 0, legacy_differences(spark, cfg, batch_id).count()),
        ("legacy_customer_version_differences", 0, customer_diffs.count()),
    ]


def reconcile(
    spark: SparkSession, cfg: PipelineConfig, batch_id: str, run_id: str, fail_on_error: bool = True
) -> list[dict]:
    checks = (
        _control_checks(spark, cfg, batch_id)
        + _internal_checks(spark, cfg, batch_id)
        + _parallel_run_checks(spark, cfg, batch_id)
    )
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = []
    for name, expected, actual in checks:
        difference = Decimal(str(actual or 0)) - Decimal(str(expected or 0))
        rows.append(
            {
                "run_id": run_id,
                "batch_id": batch_id,
                "check_name": name,
                "expected": str(expected),
                "actual": str(actual),
                "difference": difference.quantize(Decimal("0.01")),
                "status": "PASS" if difference == 0 else "FAIL",
                "checked_at": now,
            }
        )
    target = cfg.table("ops", "reconciliation")
    frame = spark.createDataFrame(rows, schema=spark.table(target).schema)
    frame.write.format("delta").mode("append").saveAsTable(target)
    failed = [r["check_name"] for r in rows if r["status"] == "FAIL"]
    log.info("Batch %s: %d checks, %d failed", batch_id, len(rows), len(failed))
    if failed and fail_on_error:
        raise ReconciliationError(f"Batch {batch_id} failed: {', '.join(failed)}")
    return rows
