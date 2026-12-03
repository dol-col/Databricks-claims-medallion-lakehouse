"""Bronze: land raw data as-is plus ingestion metadata. No business logic, no data dropped."""
from pyspark.sql import DataFrame, functions as F


def add_ingest_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    return (df.withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_batch_id", F.lit(batch_id)))


def read_landing_batch(spark, path: str, batch_id: str) -> DataFrame:
    """Local/CI reader. On Databricks the notebook uses Auto Loader (cloudFiles) instead.

    Everything is read as string so malformed values (e.g. 'not-a-date') survive into bronze
    and are handled deliberately in silver rather than failing ingestion.
    """
    df = spark.read.option("primitivesAsString", "true").json(path)
    return add_ingest_metadata(df, batch_id)


def write_bronze(df: DataFrame, target: str, is_path: bool = False) -> None:
    """Append with schema evolution so new upstream columns (schema drift) do not break ingestion."""
    w = df.write.format("delta").mode("append").option("mergeSchema", "true")
    w.save(target) if is_path else w.saveAsTable(target)
