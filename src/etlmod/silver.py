"""Silver: decodes, standardises, validates and deduplicates. Every step is a MERGE."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from etlmod import mainframe, quality, scd2
from etlmod.config import PipelineConfig
from etlmod.legacy import copybook

OPEN, RESOLVED, DUPLICATE, VALID = "OPEN", "RESOLVED", "DUPLICATE", "VALID"


def _record_id(source: str) -> Column:
    return F.concat_ws("/", F.lit(source), F.col("batch_id"), F.col("record_no").cast("string"))


def _batch(spark: SparkSession, cfg: PipelineConfig, table: str, batch_id: str) -> DataFrame:
    return spark.table(cfg.table("bronze", table)).where(F.col("batch_id") == batch_id)


def _merge_quarantine(
    spark: SparkSession, cfg: PipelineConfig, df: DataFrame, source: str, payload: list[str], run_batch: str
) -> None:
    """`df` carries every processed record with record_id, disposition and failed_rules."""
    df.select(
        "record_id",
        F.lit(source).alias("source_name"),
        "batch_id",
        "failed_rules",
        "disposition",
        F.to_json(F.struct(*payload)).alias("payload"),
        F.lit(run_batch).alias("run_batch"),
    ).createOrReplaceTempView("etlmod_dispositions")
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "quarantine")} t
        USING etlmod_dispositions s ON t.record_id = s.record_id
        WHEN MATCHED AND s.disposition = '{VALID}' AND t.status = '{OPEN}'
          THEN UPDATE SET status = '{RESOLVED}', resolved_batch_id = s.run_batch
        WHEN MATCHED AND s.disposition <> '{VALID}'
             AND (t.status <> s.disposition OR t.failed_rules <> s.failed_rules)
          THEN UPDATE SET status = s.disposition, failed_rules = s.failed_rules
        WHEN NOT MATCHED AND s.disposition <> '{VALID}'
          THEN INSERT (record_id, source_name, batch_id, failed_rules, status, payload, first_seen_at)
          VALUES (s.record_id, s.source_name, s.batch_id, s.failed_rules, s.disposition, s.payload,
                  current_timestamp())
    """)


def _disposition() -> Column:
    return F.when(F.size("failed_rules") > 0, F.lit(OPEN)).otherwise(F.lit(VALID))


# -- reference data ------------------------------------------------------------------
def load_reference(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    _batch(spark, cfg, "product", batch_id).createOrReplaceTempView("etlmod_product")
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "product")} t USING etlmod_product s
        ON t.product_code = s.product_code
        WHEN MATCHED AND s.batch_id >= t.batch_id
             AND (t.product_name <> s.product_name OR t.category <> s.category)
          THEN UPDATE SET product_name = s.product_name, category = s.category, batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT (product_code, product_name, category, batch_id)
          VALUES (s.product_code, s.product_name, s.category, s.batch_id)
    """)
    _batch(spark, cfg, "fx_rate", batch_id).select(
        F.expr("try_cast(rate_date AS DATE)").alias("rate_date"),
        "currency",
        F.expr("try_cast(usd_rate AS DECIMAL(12,6))").alias("usd_rate"),
        "batch_id",
    ).where("rate_date IS NOT NULL AND usd_rate > 0").createOrReplaceTempView("etlmod_fx")
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "fx_rate")} t USING etlmod_fx s
        ON t.rate_date = s.rate_date AND t.currency = s.currency
        WHEN MATCHED AND s.batch_id >= t.batch_id AND t.usd_rate <> s.usd_rate
          THEN UPDATE SET usd_rate = s.usd_rate, batch_id = s.batch_id
        WHEN NOT MATCHED THEN INSERT (rate_date, currency, usd_rate, batch_id)
          VALUES (s.rate_date, s.currency, s.usd_rate, s.batch_id)
    """)


# -- customers -----------------------------------------------------------------------
def standardise_customers(df: DataFrame) -> DataFrame:
    if "preferred_channel" not in df.columns:
        df = df.withColumn("preferred_channel", F.lit(None).cast("string"))
    return df.select(
        F.trim("customer_id").alias("customer_id"),
        F.coalesce(F.trim("full_name"), F.lit("")).alias("full_name"),
        F.lower(F.trim("email")).alias("email"),
        F.upper(F.trim("country")).alias("country"),
        F.upper(F.trim("segment")).alias("segment"),
        F.upper(F.trim("preferred_channel")).alias("preferred_channel"),
        F.expr("try_cast(updated_at AS TIMESTAMP)").alias("source_updated_at"),
        "batch_id",
        "record_no",
    )


def load_customers(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    df = standardise_customers(_batch(spark, cfg, "customer", batch_id))
    df = quality.apply_rules(df, quality.CUSTOMER_RULES).withColumns(
        {"record_id": _record_id("CUSTOMER"), "row_hash": scd2.row_hash()}
    )
    latest = Window.partitionBy("customer_id").orderBy(F.desc("source_updated_at"), F.desc("record_no"))
    valid = (
        df.where(F.size("failed_rules") == 0)
        .withColumn("rn", F.row_number().over(latest))
        .where("rn = 1")
        .drop("rn", "failed_rules", "record_id", "record_no")
    )
    scd2.merge_customers(spark, cfg, valid)
    payload = ["customer_id", "country", "segment"]  # names and emails stay out of quarantine
    _merge_quarantine(spark, cfg, df.withColumn("disposition", _disposition()), "CUSTOMER", payload, batch_id)


# -- accounts ------------------------------------------------------------------------
def load_accounts(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    raw = mainframe.decode_records(_batch(spark, cfg, "acctmast", batch_id), copybook.load("ACCTMAST"))
    known = (
        spark.table(cfg.table("silver", "customer_history"))
        .where("is_current")
        .select("customer_id", F.lit(True).alias("customer_known"))
    )
    df = raw.select(
        F.col("acct_no").alias("account_no"),
        F.col("cust_id").alias("customer_id"),
        F.col("prod_cd").alias("product_code"),
        F.expr("to_date(try_to_timestamp(open_date, 'yyyyMMdd'))").alias("open_date"),
        F.col("status_cd").alias("status"),
        F.col("ledger_bal").alias("ledger_balance"),
        F.col("branch_cd").alias("branch_code"),
        F.expr("to_date(try_to_timestamp(last_upd_date, 'yyyyMMdd'))").alias("last_updated"),
        "batch_id",
        "record_no",
    ).join(known, "customer_id", "left")
    df = quality.apply_rules(df, quality.ACCOUNT_RULES).withColumn("record_id", _record_id("ACCTMAST"))
    latest = Window.partitionBy("account_no").orderBy(F.desc("last_updated"), F.desc("record_no"))
    (
        df.where(F.size("failed_rules") == 0)
        .withColumn("rn", F.row_number().over(latest))
        .where("rn = 1")
        .createOrReplaceTempView("etlmod_accounts")
    )
    columns = (
        "account_no, customer_id, product_code, open_date, status, ledger_balance, "
        "branch_code, last_updated, batch_id"
    )
    updates = ", ".join(f"{c} = s.{c}" for c in columns.split(", ")[1:])
    values = ", ".join(f"s.{c}" for c in columns.split(", "))
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "account")} t USING etlmod_accounts s
        ON t.account_no = s.account_no
        WHEN MATCHED AND s.last_updated > t.last_updated THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})
    """)
    payload = ["account_no", "customer_id", "branch_code"]
    _merge_quarantine(spark, cfg, df.withColumn("disposition", _disposition()), "ACCTMAST", payload, batch_id)


# -- transactions --------------------------------------------------------------------
def usd_amount(rounding: str) -> Column:
    converted = F.col("amount") * F.col("usd_rate")
    if rounding == "legacy_truncate":
        whole = F.floor(converted * 100).cast("decimal(20,0)") / F.lit(100).cast("decimal(3,0)")
    else:
        whole = F.round(converted, 2)
    sign = F.when(F.col("dr_cr_ind") == "C", F.lit(1)).otherwise(F.lit(-1))
    return (whole.cast("decimal(17,2)") * sign).cast("decimal(18,2)")


def _candidates(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> DataFrame:
    """This batch plus earlier records still waiting for their account to arrive."""
    bronze = spark.table(cfg.table("bronze", "tranfile")).withColumn("record_id", _record_id("TRANFILE"))
    waiting = (
        spark.table(cfg.table("silver", "quarantine"))
        .where(
            (F.col("source_name") == "TRANFILE")
            & (F.col("status") == OPEN)
            & (F.col("batch_id") < batch_id)
            & F.array_contains("failed_rules", "ACCOUNT_KNOWN")
        )
        .select("record_id")
    )
    return bronze.where(F.col("batch_id") == batch_id).unionByName(
        bronze.where(F.col("batch_id") < batch_id).join(waiting, "record_id", "left_semi")
    )


def classify_transactions(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> DataFrame:
    decoded = mainframe.decode_records(
        _candidates(spark, cfg, batch_id), copybook.load("TRANFILE")
    ).withColumnsRenamed(
        {
            "acct_no": "account_no",
            "txn_amt": "amount",
            "currency_cd": "currency",
            "branch_cd": "branch_code",
            "channel_cd": "channel",
        }
    )
    typed = decoded.withColumn(
        "txn_ts", F.expr("try_to_timestamp(concat(txn_date, txn_time), 'yyyyMMddHHmmss')")
    ).withColumn("txn_date", F.to_date("txn_ts"))
    accounts = spark.table(cfg.table("silver", "account")).select(
        "account_no", F.lit(True).alias("account_known")
    )
    rates = spark.table(cfg.table("silver", "fx_rate")).select(
        F.col("rate_date").alias("txn_date"), "currency", "usd_rate"
    )
    checked = quality.apply_rules(
        typed.join(accounts, "account_no", "left").join(rates, ["txn_date", "currency"], "left"),
        quality.TRANSACTION_RULES,
    )
    stored = spark.table(cfg.table("silver", "transaction")).select(
        "txn_id", F.col("record_id").alias("stored_record_id")
    )
    is_valid = F.size("failed_rules") == 0
    first = Window.partitionBy("txn_id", is_valid).orderBy("batch_id", "record_no")
    repeated = (F.row_number().over(first) > 1) | (
        F.col("stored_record_id").isNotNull() & (F.col("stored_record_id") != F.col("record_id"))
    )
    return checked.join(stored, "txn_id", "left").withColumn(
        "disposition",
        F.when(~is_valid, F.lit(OPEN)).when(repeated, F.lit(DUPLICATE)).otherwise(F.lit(VALID)),
    )


def load_transactions(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    classified = classify_transactions(spark, cfg, batch_id)
    classified.where(F.col("disposition") == VALID).select(
        "txn_id",
        "account_no",
        "txn_ts",
        "txn_date",
        F.col("dr_cr_ind").alias("direction"),
        "txn_code",
        "amount",
        "currency",
        "usd_rate",
        usd_amount(cfg.fx_rounding).alias("net_amount_usd"),
        "branch_code",
        "channel",
        "record_id",
        F.col("batch_id").alias("source_batch_id"),
        F.lit(batch_id).alias("batch_id"),
    ).createOrReplaceTempView("etlmod_transactions")
    # Posted transactions never change, so insert-only is enough and makes a rerun harmless.
    spark.sql(f"""
        MERGE INTO {cfg.table("silver", "transaction")} t USING etlmod_transactions s
        ON t.txn_id = s.txn_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    # A record written just above matches on its own record_id, so it still reads as VALID here.
    payload = ["txn_id", "account_no", "txn_date", "amount", "currency", "branch_code"]
    _merge_quarantine(spark, cfg, classified, "TRANFILE", payload, batch_id)


def load_batch(spark: SparkSession, cfg: PipelineConfig, batch_id: str) -> None:
    load_reference(spark, cfg, batch_id)
    load_customers(spark, cfg, batch_id)
    load_accounts(spark, cfg, batch_id)
    load_transactions(spark, cfg, batch_id)
