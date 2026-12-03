"""Pure-DataFrame tests (plain Spark) plus a Delta integration test (CI)."""
import pytest
from pyspark.sql import functions as F

from claims_lakehouse import bronze, gold, reconcile, silver
from claims_lakehouse.quality import split_valid_quarantine


def _bronze(spark, landing, batch):
    d, _ = landing
    return bronze.read_landing_batch(spark, str(d / batch), batch)


def test_bronze_keeps_every_row_and_metadata(spark, landing):
    d, stats = landing
    df = _bronze(spark, landing, "batch_001")
    assert df.count() == stats["batch_001_rows"]
    assert {"_ingest_ts", "_source_file", "_batch_id"} <= set(df.columns)


def test_schema_drift_new_column_survives_bronze_and_silver(spark, landing):
    b2 = _bronze(spark, landing, "batch_002")
    assert "telehealth_flag" in b2.columns
    b1 = _bronze(spark, landing, "batch_001")
    assert "telehealth_flag" not in b1.columns
    deduped, _, _ = silver.transform_silver(b1)  # older batch still processes
    assert "telehealth_flag" in deduped.columns


def test_quality_rules_quarantine_each_injected_defect(spark, landing):
    b2 = _bronze(spark, landing, "batch_002")
    _, quarantine, _ = silver.transform_silver(b2)
    reasons = {r.reject_reason for r in quarantine.select("reject_reason").distinct().collect()}
    assert {"NULL_CLAIM_ID", "BAD_BILLED_AMOUNT", "BAD_SERVICE_DATE", "INVALID_STATUS"} <= reasons
    assert quarantine.count() == 4 * 5  # 4 bad rows x 5 tenants


def test_dedupe_keeps_latest_version(spark):
    rows = [("C1", "T01", "2025-01-01 00:00:00", "PENDING"), ("C1", "T01", "2025-02-01 00:00:00", "PAID"),
            ("C1", "T01", "2025-02-01 00:00:00", "PAID")]
    df = (spark.createDataFrame(rows, "claim_id string, tenant_id string, updated_at string, claim_status string")
          .withColumn("updated_at", F.to_timestamp("updated_at")).withColumn("_ingest_ts", F.current_timestamp()))
    out = silver.dedupe_latest(df).collect()
    assert len(out) == 1 and out[0].claim_status == "PAID"


def test_same_claim_id_in_different_tenants_is_not_collapsed(spark):
    rows = [("C1", "T01", "2025-01-01 00:00:00"), ("C1", "T02", "2025-01-01 00:00:00")]
    df = (spark.createDataFrame(rows, "claim_id string, tenant_id string, updated_at string")
          .withColumn("updated_at", F.to_timestamp("updated_at")).withColumn("_ingest_ts", F.current_timestamp()))
    assert silver.dedupe_latest(df).count() == 2


def test_batch_row_accounting_reconciles(spark, landing):
    for batch in ("batch_001", "batch_002"):
        _, _, m = silver.transform_silver(_bronze(spark, landing, batch))
        assert reconcile.check_batch_accounting(m)["passed"], m


def test_gold_reconciles_to_silver(spark, landing):
    deduped, _, _ = silver.transform_silver(_bronze(spark, landing, "batch_001"))
    g = gold.claims_monthly(deduped)
    assert all(c["passed"] for c in reconcile.check_silver_vs_gold(deduped, g))
    assert g.filter("denial_rate < 0 or denial_rate > 1").count() == 0


def test_paid_greater_than_billed_is_rejected(spark):
    df = spark.createDataFrame(
        [("C1", "T01", "2025-01-01", "10.00", "99.00", "PAID", "PRENATAL")],
        "claim_id string, tenant_id string, service_date string, billed_amount string, paid_amount string, "
        "claim_status string, program_code string")
    df = df.withColumn("updated_at", F.lit("2025-01-02 00:00:00")).withColumn("_ingest_ts", F.current_timestamp())
    _, q, _ = silver.transform_silver(df)
    assert q.collect()[0].reject_reason == "BAD_PAID_AMOUNT"


def test_delta_merge_is_idempotent_and_newer_wins(delta_spark, landing, tmp_path):
    spark = delta_spark
    S, Q = str(tmp_path / "silver"), str(tmp_path / "q")
    b1, b2 = _bronze(spark, landing, "batch_001"), _bronze(spark, landing, "batch_002")
    silver.run_silver(spark, b1, S, Q, is_path=True)
    n1 = spark.read.format("delta").load(S).count()
    silver.run_silver(spark, b2, S, Q, is_path=True)
    n2 = spark.read.format("delta").load(S).count()
    assert n2 > n1                              # new claims inserted
    silver.run_silver(spark, b2, S, Q, is_path=True)
    assert spark.read.format("delta").load(S).count() == n2   # replay is idempotent
    adjusted = spark.read.format("delta").load(S).filter("updated_at = timestamp'2026-03-01'").count()
    assert adjusted > 0                         # late updates won over batch 1
