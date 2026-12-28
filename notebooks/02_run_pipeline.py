# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Run the pipeline
# MAGIC Bronze, Silver, Gold and reconciliation for each business date. A failed check stops the run.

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

run_id = runner.run_pipeline(spark, cfg)
print("Run", run_id)

# COMMAND ----------
display(spark.sql(f"""
    SELECT batch_id, step, status, seconds FROM {cfg.table("ops", "batch_audit")}
    WHERE run_id = '{run_id}' ORDER BY started_at
"""))
