# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold
# MAGIC Gold aggregates are owned by the dbt project in `dbt/` (run as a dbt task in the job).
# MAGIC This notebook is the pure-PySpark equivalent, useful for comparison or when dbt is not wired up.

# COMMAND ----------
from claims_lakehouse import gold
from claims_lakehouse.config import table, SILVER_SCHEMA, GOLD_SCHEMA

gold.write_gold(gold.claims_monthly(spark.table(table(SILVER_SCHEMA, "claims"))),
                table(GOLD_SCHEMA, "claims_monthly_pyspark"))
