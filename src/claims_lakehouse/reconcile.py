"""Reconciliation controls: prove no records or dollars disappear between layers."""
from pyspark.sql import DataFrame, functions as F


def check_batch_accounting(m: dict) -> dict:
    """bronze rows == quarantined + duplicates removed + upserted."""
    accounted = m["quarantined"] + m["duplicates_removed"] + m["upserted"]
    return {"check": "batch_row_accounting", "expected": m["bronze_rows"], "actual": accounted,
            "passed": accounted == m["bronze_rows"]}


def check_silver_vs_gold(silver: DataFrame, gold: DataFrame, tol: float = 0.01) -> list[dict]:
    s = silver.agg(F.count("*").alias("n"), F.sum("billed_amount").alias("b"), F.sum("paid_amount").alias("p")).first()
    g = gold.agg(F.sum("claim_count").alias("n"), F.sum("billed_amount").alias("b"), F.sum("paid_amount").alias("p")).first()
    out = []
    for label, a, b in [("claim_count", s.n, g.n), ("billed_amount", s.b, g.b), ("paid_amount", s.p, g.p)]:
        out.append({"check": f"silver_vs_gold_{label}", "expected": float(a), "actual": float(b),
                    "passed": abs(float(a) - float(b)) <= tol})
    return out
