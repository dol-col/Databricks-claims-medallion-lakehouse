"""Silver: typed, validated, deduplicated, upserted. Bad rows go to quarantine, never silently dropped."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F

from .quality import split_valid_quarantine

SILVER_COLS = ["claim_id", "tenant_id", "member_id", "service_date", "program_code", "claim_status",
               "billed_amount", "paid_amount", "telehealth_flag", "updated_at", "_batch_id", "_ingest_ts"]


def standardize(df: DataFrame) -> DataFrame:
    """Cast to proper types; unparseable values become NULL so validation can flag them."""
    if "telehealth_flag" not in df.columns:  # tolerate older batches without the new column
        df = df.withColumn("telehealth_flag", F.lit(None).cast("string"))
    return (df
        .withColumn("claim_id", F.trim("claim_id"))
        .withColumn("tenant_id", F.upper(F.trim("tenant_id")))
        .withColumn("claim_status", F.upper(F.trim("claim_status")))
        .withColumn("program_code", F.upper(F.trim("program_code")))
        .withColumn("service_date", F.to_date("service_date", "yyyy-MM-dd"))
        .withColumn("billed_amount", F.col("billed_amount").cast("decimal(18,2)"))
        .withColumn("paid_amount", F.col("paid_amount").cast("decimal(18,2)"))
        .withColumn("telehealth_flag", F.col("telehealth_flag").cast("boolean"))
        .withColumn("updated_at", F.to_timestamp("updated_at")))


def dedupe_latest(df: DataFrame) -> DataFrame:
    """One row per (tenant_id, claim_id): latest updated_at, ties broken by latest ingest."""
    w = Window.partitionBy("tenant_id", "claim_id").orderBy(F.col("updated_at").desc(), F.col("_ingest_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _delta(spark, target: str, is_path: bool):
    return DeltaTable.forPath(spark, target) if is_path else DeltaTable.forName(spark, target)


def merge_silver(spark, incoming: DataFrame, target: str, is_path: bool = False) -> None:
    """Upsert. Only overwrite when the incoming record is newer, so out-of-order batches are safe."""
    incoming = incoming.select(*SILVER_COLS)
    exists = DeltaTable.isDeltaTable(spark, target) if is_path else spark.catalog.tableExists(target)
    if not exists:
        w = incoming.write.format("delta")
        w.save(target) if is_path else w.saveAsTable(target)
        return
    (_delta(spark, target, is_path).alias("t")
        .merge(incoming.alias("s"), "t.tenant_id = s.tenant_id AND t.claim_id = s.claim_id")
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        .whenNotMatchedInsertAll().execute())


def transform_silver(bronze_df: DataFrame):
    """Pure DataFrame logic (no Delta I/O): returns (deduped_valid, quarantine, metrics)."""
    typed = standardize(bronze_df)
    valid, quarantine = split_valid_quarantine(typed)
    deduped = dedupe_latest(valid)
    n_in, n_valid, n_dedup, n_q = bronze_df.count(), valid.count(), deduped.count(), quarantine.count()
    metrics = {"bronze_rows": n_in, "quarantined": n_q, "valid_rows": n_valid,
               "duplicates_removed": n_valid - n_dedup, "upserted": n_dedup}
    return deduped, quarantine, metrics


def run_silver(spark, bronze_df: DataFrame, silver_target: str, quarantine_target: str,
               is_path: bool = False) -> dict:
    deduped, quarantine, metrics = transform_silver(bronze_df)
    q = quarantine.withColumn("_quarantined_at", F.current_timestamp())
    qw = q.write.format("delta").mode("append").option("mergeSchema", "true")
    qw.save(quarantine_target) if is_path else qw.saveAsTable(quarantine_target)
    merge_silver(spark, deduped, silver_target, is_path)
    return metrics
