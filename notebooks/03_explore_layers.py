# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Explore the layers
# MAGIC Bronze keeps raw bytes, Silver holds typed rows, Gold is a star schema.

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
    SELECT 'bronze.tranfile' AS table_name, count(*) AS row_count FROM {cfg.table("bronze", "tranfile")}
    UNION ALL SELECT 'silver.transaction', count(*) FROM {cfg.table("silver", "transaction")}
    UNION ALL SELECT 'silver.quarantine', count(*) FROM {cfg.table("silver", "quarantine")}
    UNION ALL SELECT 'silver.customer_history', count(*) FROM {cfg.table("silver", "customer_history")}
    UNION ALL SELECT 'gold.fact_transaction', count(*) FROM {cfg.table("gold", "fact_transaction")}
"""))

# COMMAND ----------
display(spark.sql(f"SELECT hex(raw_record) AS raw_record, record_no, batch_id FROM {cfg.table('bronze', 'tranfile')} LIMIT 5"))

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {cfg.table('silver', 'transaction')} LIMIT 10"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Customer history
# MAGIC One customer whose segment changed, with the version dates.

# COMMAND ----------
display(spark.sql(f"""
    SELECT customer_id, segment, effective_from, effective_to, is_current
    FROM {cfg.table("gold", "dim_customer")}
    WHERE customer_id = (SELECT min(customer_id) FROM {cfg.table("gold", "dim_customer")} WHERE NOT is_current)
    ORDER BY effective_from
"""))

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {cfg.table('gold', 'kpi_segment_country')} ORDER BY country, segment"))
