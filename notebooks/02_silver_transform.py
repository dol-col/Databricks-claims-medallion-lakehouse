# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: type, validate, dedupe, upsert
# MAGIC Uses the same `claims_lakehouse` package that the unit tests exercise.

# COMMAND ----------
# MAGIC %pip install /Workspace/Repos/<your-user>/databricks-claims-medallion-lakehouse
# COMMAND ----------
from claims_lakehouse import silver
from claims_lakehouse.config import table, BRONZE_SCHEMA, SILVER_SCHEMA

bronze_df = spark.table(table(BRONZE_SCHEMA, "claims_raw"))
last_batch = bronze_df.agg({"_batch_id": "max"}).first()[0]          # process the newest batch
metrics = silver.run_silver(spark, bronze_df.filter(f"_batch_id = '{last_batch}'"),
                            table(SILVER_SCHEMA, "claims"), table(SILVER_SCHEMA, "claims_quarantine"))
print(metrics)
dbutils.jobs.taskValues.set(key="silver_metrics", value=metrics)

# COMMAND ----------
# Table maintenance: compact small files and co-locate by the common filter columns.
spark.sql(f"OPTIMIZE {table(SILVER_SCHEMA, 'claims')} ZORDER BY (tenant_id, service_date)")
