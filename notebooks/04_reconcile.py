# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Reconciliation gate
# MAGIC Fails the job if records or dollars do not tie out between layers.

# COMMAND ----------
from claims_lakehouse import reconcile
from claims_lakehouse.config import table, SILVER_SCHEMA, GOLD_SCHEMA

metrics = dbutils.jobs.taskValues.get(taskKey="silver", key="silver_metrics", debugValue=None)
results = [reconcile.check_batch_accounting(metrics)] if metrics else []
results += reconcile.check_silver_vs_gold(spark.table(table(SILVER_SCHEMA, "claims")),
                                          spark.table(table(GOLD_SCHEMA, "claims_monthly_pyspark")))
display(spark.createDataFrame(results))
failed = [r for r in results if not r["passed"]]
assert not failed, f"Reconciliation failed: {failed}"
