"""End-to-end local run on Delta tables stored under ./.local_lakehouse (no Databricks needed)."""
import shutil
from pathlib import Path

from claims_lakehouse import bronze, datagen, gold, reconcile, silver
from claims_lakehouse.spark_local import get_spark

ROOT = Path(".local_lakehouse")
shutil.rmtree(ROOT, ignore_errors=True)
spark = get_spark()
print("generated:", datagen.generate(ROOT / "landing"))

B, S, Q, G = (str(ROOT / p) for p in ("bronze_claims", "silver_claims", "silver_quarantine", "gold_claims_monthly"))
for batch in ("batch_001", "batch_002"):
    df = bronze.read_landing_batch(spark, str(ROOT / "landing" / batch), batch)
    bronze.write_bronze(df, B, is_path=True)
    metrics = silver.run_silver(spark, df, S, Q, is_path=True)
    print(batch, metrics, reconcile.check_batch_accounting(metrics))

s = spark.read.format("delta").load(S)
gold.write_gold(gold.claims_monthly(s), G, is_path=True)
for r in reconcile.check_silver_vs_gold(s, spark.read.format("delta").load(G)):
    print(r)
print("quarantine reasons:")
spark.read.format("delta").load(Q).groupBy("reject_reason").count().show()
