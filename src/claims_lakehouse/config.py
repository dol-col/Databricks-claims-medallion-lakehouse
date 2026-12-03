import os

CATALOG = os.getenv("LAKEHOUSE_CATALOG", "claims_lakehouse")
BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA = "bronze", "silver", "gold"

VALID_STATUSES = ["PAID", "PENDING", "DENIED", "ADJUSTED"]
VALID_PROGRAMS = ["PRENATAL", "POSTPARTUM", "INFANT", "CARE_COORD"]


def table(schema: str, name: str) -> str:
    """Three-level Unity Catalog name: catalog.schema.table."""
    return f"{CATALOG}.{schema}.{name}"
