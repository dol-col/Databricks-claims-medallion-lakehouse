# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Unity Catalog setup (run once, needs metastore admin / CREATE CATALOG)
# MAGIC Executes the SQL in `sql/unity_catalog/`. Paste or `%run` the files in order.

# COMMAND ----------
catalog = dbutils.widgets.get("catalog") if "catalog" in [w.name for w in dbutils.widgets.getAll()] else "claims_lakehouse"
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for schema in ("bronze", "silver", "gold", "governance"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing")  # raw files land here
