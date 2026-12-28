"""Runs the pipeline batch by batch and records each step."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from etlmod import bronze, gold, reconciliation, silver, tables
from etlmod.config import PipelineConfig

log = logging.getLogger(__name__)


def new_run_id() -> str:
    return uuid.uuid4().hex[:12]


def _audited(spark, cfg, run_id, batch_id, step, action):
    started, clock = datetime.now(UTC).replace(tzinfo=None), time.perf_counter()
    status, detail = "SUCCESS", ""
    try:
        return action()
    except Exception as error:
        status, detail = "FAILED", f"{type(error).__name__}: {error}"[:500]
        raise
    finally:
        seconds = round(time.perf_counter() - clock, 2)
        log.info("%s %s %s in %.1fs", batch_id, step, status, seconds)
        target = cfg.table("ops", "batch_audit")
        row = [(run_id, batch_id, step, status, started, seconds, detail)]
        frame = spark.createDataFrame(row, schema=spark.table(target).schema)
        frame.write.format("delta").mode("append").saveAsTable(target)


def run_step(spark: SparkSession, cfg: PipelineConfig, step: str, batch_id: str, run_id: str):
    actions = {
        "bronze": lambda: bronze.load_batch(spark, cfg, batch_id),
        "silver": lambda: silver.load_batch(spark, cfg, batch_id),
        "gold": lambda: gold.load_batch(spark, cfg, batch_id),
        "reconcile": lambda: reconciliation.reconcile(spark, cfg, batch_id, run_id),
    }
    return _audited(spark, cfg, run_id, batch_id, step, actions[step])


def run_pipeline(spark: SparkSession, cfg: PipelineConfig, batches: tuple[str, ...] | None = None) -> str:
    """Processes batches in date order. Stops at the first failure, leaving later batches untouched."""
    tables.create_all(spark, cfg)
    run_id = new_run_id()
    for batch_id in sorted(batches or cfg.generator.business_dates):
        for step in ("bronze", "silver", "gold", "reconcile"):
            run_step(spark, cfg, step, batch_id, run_id)
    return run_id
