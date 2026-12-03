"""Declarative data-quality rules. Each rule yields a reject reason; the first failing rule wins."""
from pyspark.sql import Column, DataFrame, functions as F

from .config import VALID_PROGRAMS, VALID_STATUSES


def rules() -> list[tuple[str, Column]]:
    """Built lazily so importing this module does not require an active Spark session."""
    c = F.col
    return [
        ("NULL_CLAIM_ID", c("claim_id").isNull() | (F.trim(c("claim_id")) == "")),
        ("NULL_TENANT", c("tenant_id").isNull()),
        ("BAD_SERVICE_DATE", c("service_date").isNull()),
        ("BAD_BILLED_AMOUNT", c("billed_amount").isNull() | (c("billed_amount") < 0)),
        ("BAD_PAID_AMOUNT", c("paid_amount").isNull() | (c("paid_amount") < 0)
            | (c("paid_amount") > c("billed_amount") + F.lit(0.01))),
        ("INVALID_STATUS", ~c("claim_status").isin(VALID_STATUSES) | c("claim_status").isNull()),
        ("INVALID_PROGRAM", ~c("program_code").isin(VALID_PROGRAMS) | c("program_code").isNull()),
    ]


def split_valid_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reason = F.lit(None).cast("string")
    for name, cond in reversed(rules()):
        reason = F.when(cond, F.lit(name)).otherwise(reason)
    tagged = df.withColumn("reject_reason", reason)
    return (tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason"),
            tagged.filter(F.col("reject_reason").isNotNull()))
