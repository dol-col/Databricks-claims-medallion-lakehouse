"""Gold: business-ready aggregates built from silver."""
from pyspark.sql import DataFrame, functions as F


def claims_monthly(silver: DataFrame) -> DataFrame:
    return (silver
        .withColumn("claim_month", F.date_trunc("month", F.col("service_date")).cast("date"))
        .groupBy("tenant_id", "claim_month", "program_code")
        .agg(F.count("*").alias("claim_count"),
             F.sum("billed_amount").alias("billed_amount"),
             F.sum("paid_amount").alias("paid_amount"),
             F.sum(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)).alias("denied_count"))
        .withColumn("denial_rate", F.round(F.col("denied_count") / F.col("claim_count"), 4)))


def write_gold(df: DataFrame, target: str, is_path: bool = False) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    w.save(target) if is_path else w.saveAsTable(target)
