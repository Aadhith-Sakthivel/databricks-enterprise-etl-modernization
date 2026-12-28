# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Reconciliation and quarantine
# MAGIC The evidence that the migrated tables match the source files and the legacy output.

# COMMAND ----------
import logging
import os
import sys

root = os.path.dirname(os.getcwd())  # the notebook runs from <repo>/notebooks
sys.path.insert(0, os.path.join(root, "src"))
logging.basicConfig(level=logging.INFO, format="%(message)s")
logging.getLogger("py4j").setLevel(logging.ERROR)

from etlmod.config import load_config

cfg = load_config()
batches = cfg.generator.business_dates

# COMMAND ----------
display(spark.sql(f"""
    SELECT batch_id, check_name, expected, actual, difference, status
    FROM {cfg.table("ops", "reconciliation")}
    WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {cfg.table("ops", "reconciliation")})
    ORDER BY batch_id, check_name
"""))

# COMMAND ----------
display(spark.sql(f"""
    SELECT source_name, status, array_join(failed_rules, ', ') AS failed_rules, count(*) AS records
    FROM {cfg.table("silver", "quarantine")} GROUP BY ALL ORDER BY source_name, status, records DESC
"""))
