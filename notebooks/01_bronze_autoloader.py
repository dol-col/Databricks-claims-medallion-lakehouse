# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: Auto Loader ingestion
# MAGIC Incremental file discovery with checkpointing and schema evolution. All columns land as strings.

# COMMAND ----------
from pyspark.sql import functions as F

catalog = "claims_lakehouse"
landing = f"/Volumes/{catalog}/bronze/landing/claims/"
checkpoint = f"/Volumes/{catalog}/bronze/landing/_checkpoints/bronze_claims"
target = f"{catalog}.bronze.claims_raw"

# COMMAND ----------
stream = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "false")            # keep raw strings; typing happens in silver
    .option("cloudFiles.schemaLocation", checkpoint)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # schema drift: new columns are added, not fatal
    .load(landing)
    .withColumn("_ingest_ts", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_batch_id", F.date_format(F.current_timestamp(), "yyyyMMddHHmmss")))

(stream.writeStream.format("delta")
    .option("checkpointLocation", checkpoint)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)                                 # batch-style incremental run for jobs
    .toTable(target)).awaitTermination()
