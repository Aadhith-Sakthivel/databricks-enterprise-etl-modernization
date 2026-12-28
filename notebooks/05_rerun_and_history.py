# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Rerun safety and Delta history
# MAGIC Processes every batch a second time and compares row counts and totals before and after.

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
from etlmod import runner

totals = f"""
    SELECT (SELECT count(*) FROM {cfg.table("silver", "transaction")}) AS silver_transactions,
           (SELECT count(*) FROM {cfg.table("silver", "customer_history")}) AS customer_versions,
           (SELECT count(*) FROM {cfg.table("silver", "quarantine")}) AS quarantined,
           (SELECT count(*) FROM {cfg.table("gold", "fact_transaction")}) AS facts,
           (SELECT sum(net_amount_usd) FROM {cfg.table("gold", "fact_transaction")}) AS net_usd
"""
before = spark.sql(totals).collect()
runner.run_pipeline(spark, cfg)
after = spark.sql(totals).collect()
assert before == after, (before, after)
print("Unchanged after rerun:", after[0].asDict())

# COMMAND ----------
display(spark.sql(f"DESCRIBE HISTORY {cfg.table('gold', 'fact_transaction')}"))
