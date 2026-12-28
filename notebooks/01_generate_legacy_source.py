# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Legacy source
# MAGIC Writes three days of synthetic extracts and mainframe files, then runs the simulated legacy job.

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
from etlmod.legacy.generator import LegacySourceGenerator
from etlmod.legacy.reference_job import run_all

manifest = LegacySourceGenerator(cfg.generator, cfg.landing_path).run()
legacy = run_all(cfg.landing_path, batches)
print(f"Legacy warehouse: {len(legacy.facts):,} transactions, {len(legacy.versions):,} customers")

# COMMAND ----------
display(dbutils.fs.ls(cfg.batch_path(batches[0])))

# COMMAND ----------
# MAGIC %md
# MAGIC The first mainframe record as raw EBCDIC bytes, and the same record decoded through the copybook.

# COMMAND ----------
from etlmod.legacy import codec, copybook

layout = copybook.load("TRANFILE")
with open(f"{cfg.batch_path(batches[0])}/TRANFILE.dat", "rb") as handle:
    record = handle.read(layout.record_length)
print(record.hex(" "))
print(codec.decode_file(layout, record)[0])
