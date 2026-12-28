"""Customer history as a Type 2 slowly changing dimension, maintained with one MERGE."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from etlmod.config import PipelineConfig

TRACKED = ("full_name", "email", "country", "segment")
FIRST_EFFECTIVE = "1900-01-01 00:00:00"
OPEN_END = "9999-12-31 00:00:00"


def row_hash(columns: tuple[str, ...] = TRACKED):
    # The separator and the null marker stop ("ab", "c") and ("a", "bc") from colliding.
    parts = [F.coalesce(F.col(c), F.lit("\u0000")) for c in columns]
    return F.sha2(F.concat_ws("\u0001", *parts), 256)


def merge_customers(spark: SparkSession, cfg: PipelineConfig, updates: DataFrame) -> None:
    """`updates` holds at most one valid row per customer, with row_hash and source_updated_at.

    A changed customer needs two actions: close the old version and insert the new one. The
    changed rows are therefore fed in twice, the second time with a NULL key that never matches.
    """
    target = cfg.table("silver", "customer_history")
    current = (
        spark.table(target)
        .where("is_current")
        .select(
            "customer_id",
            F.col("row_hash").alias("old_hash"),
            F.col("source_updated_at").alias("old_updated_at"),
        )
    )
    changed = (
        updates.join(current, "customer_id")
        .where("row_hash <> old_hash AND source_updated_at > old_updated_at")
        .drop("old_hash", "old_updated_at")
        .withColumns({"merge_key": F.lit(None).cast("string"), "effective_from": F.col("source_updated_at")})
    )
    everyone = updates.withColumns(
        {
            "merge_key": F.col("customer_id"),
            # The first known version also covers transactions older than the first extract.
            "effective_from": F.lit(FIRST_EFFECTIVE).cast("timestamp"),
        }
    )
    staged = everyone.unionByName(changed).withColumn(
        "customer_sk", F.xxhash64("customer_id", "effective_from")
    )
    staged.createOrReplaceTempView("etlmod_customer_updates")
    spark.sql(f"""
        MERGE INTO {target} t
        USING etlmod_customer_updates s
        ON t.customer_id = s.merge_key AND t.is_current
        WHEN MATCHED AND s.row_hash <> t.row_hash AND s.source_updated_at > t.source_updated_at
          THEN UPDATE SET is_current = false, effective_to = s.source_updated_at
        WHEN MATCHED AND s.row_hash = t.row_hash AND s.source_updated_at > t.source_updated_at
          THEN UPDATE SET source_updated_at = s.source_updated_at,
                          preferred_channel = coalesce(s.preferred_channel, t.preferred_channel)
        WHEN NOT MATCHED THEN INSERT
          (customer_sk, customer_id, full_name, email, country, segment, preferred_channel,
           dq_warnings, row_hash, effective_from, effective_to, is_current, source_updated_at, batch_id)
          VALUES (s.customer_sk, s.customer_id, s.full_name, s.email, s.country, s.segment,
           s.preferred_channel, s.dq_warnings, s.row_hash, s.effective_from,
           TIMESTAMP '{OPEN_END}', true, s.source_updated_at, s.batch_id)
    """)
