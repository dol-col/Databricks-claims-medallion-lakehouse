# Multi-Tenant Healthcare Claims Medallion Lakehouse

A healthcare claims pipeline built on **Databricks, PySpark, Delta Lake, dbt, and Unity Catalog**. It ingests multi-tenant claims data through Bronze, Silver, and Gold layers, quarantines bad records instead of dropping them, and reconciles row counts and dollar amounts between layers before anything is published.

**Data notice:** All data is synthetically generated. No real patient information, protected health information (PHI), or employer data is used.

---

## Architecture

![Architecture diagram](assets/architecture.png)

---

## How It Works

### Bronze: ingestion

Auto Loader (`cloudFiles`) reads JSON claims files from a Unity Catalog Volume and appends them to `claims_raw`. Schema evolution is set to `addNewColumns`, so a new field like `telehealth_flag` shows up without breaking the stream. Checkpointing makes reruns safe, and each row keeps its source batch and ingest timestamp for traceability.

### Silver: validation and deduplication

Silver casts types, runs seven declarative data quality rules, and splits the result into valid and rejected records. Rejected records go to a quarantine table with a reject reason (for example `BAD_SERVICE_DATE` or `INVALID_STATUS`). Valid records are deduplicated to one row per `(tenant_id, claim_id)` and applied to `claims` with a Delta Lake `MERGE`, which only overwrites an existing row when the incoming `updated_at` is newer.

### Gold: monthly aggregates

`claims_monthly` rolls claims up by tenant, month, and program: claim counts, billed and paid amounts, denied counts, and denial rate. The model is built twice, once in PySpark and once as an incremental dbt model, so each implementation can be checked against Silver independently.

### Reconciliation and governance

The last job task checks that every Bronze row is accounted for (quarantined, removed as a duplicate, or upserted) and that Gold claim counts and dollar totals tie back to Silver. If either check fails, the job fails. dbt tests and freshness checks cover the dbt side.

Unity Catalog applies tenant-level row filters on `tenant_id` and masks member identifiers for users outside the permitted groups. The SQL for grants, filters, masks, and lineage/audit queries is in `sql/unity_catalog/`.

### Orchestration

A Databricks Asset Bundle defines the pipeline as a dependency-driven job: Bronze, then Silver, then Gold (PySpark and dbt in parallel), then reconciliation. The Silver step also runs `OPTIMIZE` with `ZORDER`.

---

## Design Decisions

- **Quarantine, don't drop.** A rejected claim is a record someone needs to look at. Keeping the first failing rule as a reject reason makes bad data visible, and it keeps the row counts reconcilable.
- **Reconciliation blocks the pipeline.** A report that is slightly off is worse than a report that is late, so a mismatch fails the job instead of logging a warning.
- **Merge only when the incoming record is newer.** Batches can arrive out of order. Comparing `updated_at` means a late-arriving older version can't overwrite a newer one.
- **Two Gold implementations.** The PySpark and dbt versions produce the same table, which makes it easy to confirm they agree and to compare how each handles incremental updates.
- **Tenant isolation through policy, not copies.** One shared table with row filters and column masks avoids maintaining a table per tenant, and access rules live in one place.

---

## Synthetic Data

The generator produces claims for five tenants across two ingestion batches, with the kinds of problems real claims feeds have: a new `telehealth_flag` column in the second batch, late-arriving updates to earlier claims, duplicate records, invalid claim IDs and dates, negative amounts, and invalid statuses.

---

## Technology Stack

| Area | Technologies |
|---|---|
| Platform and processing | Databricks, Apache Spark, PySpark, Python |
| Storage | Delta Lake |
| Ingestion | Databricks Auto Loader |
| Transformation | dbt, dbt-databricks |
| Governance | Unity Catalog |
| Orchestration | Databricks Asset Bundles |
| Testing and CI | pytest, dbt tests, GitHub Actions |

---

## Running Locally

The core pipeline logic runs on local Spark and Delta Lake without a Databricks workspace.

**Requirements:** Python 3.11, Java 17, Apache Spark 3.5.3, Delta Lake 3.2.1. On Windows, local Spark also needs compatible Hadoop native binaries and `HADOOP_HOME` set.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e .

python .\scripts\run_local.py
python -m pytest -q
```

Auto Loader, Unity Catalog governance, and the Asset Bundle are Databricks-only and are not exercised by the local run.

---

## Deploying to Databricks

You will need a Unity Catalog-enabled workspace, the Databricks CLI, permission to create catalogs and jobs, and a compute and SQL warehouse configuration.

1. **Set up Unity Catalog.** Run the scripts in `sql/unity_catalog/` to create the catalog, schemas, and grants, or use the setup notebook.
2. **Load the landing data.** Generate the dataset with `src/claims_lakehouse/datagen.py` and upload the files to the landing Volume.
3. **Point the notebooks at the package.** Update the package install path in the Silver notebook to your workspace repo location, or build the wheel and attach it to the cluster.
4. **Deploy the bundle.** Fill in the target settings in `databricks.yml`, then run:

   ```bash
   databricks bundle deploy -t dev
   ```

5. **Run the job.** Set the compute and SQL warehouse, then run `claims-medallion-pipeline`.
6. **Apply row filters and column masks.** Run `03_row_filters_column_masks.sql` once the tables exist, then verify access using different Unity Catalog groups.
