# Lakeflow Spark Declarative Pipelines — End-to-End Azure Databricks Project

![Azure Databricks](https://img.shields.io/badge/Azure-Databricks-0078D4)
![Python](https://img.shields.io/badge/PySpark-Python-3776AB)
![Delta Lake](https://img.shields.io/badge/Storage-Delta_Lake-orange)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-success)

## 1. Project overview

This project demonstrates an end-to-end declarative ETL pipeline for processing healthcare claims using Azure Databricks, Lakeflow pipelines, PySpark, Auto Loader, Delta Lake, and Unity Catalog.

The goal is to incrementally ingest raw claims, enforce data quality, isolate invalid records, and publish analytics-ready tables for Power BI reporting.

> **Terminology:** Delta Live Tables (DLT) is the former product name. Databricks now documents Lakeflow pipelines, which extend Apache Spark Declarative Pipelines (SDP) with production capabilities such as expectations, AUTO CDC, and event logs.

## 2. End-to-end architecture

![End-to-end Lakeflow declarative pipeline architecture](assets/declarative-pipelines-architecture.png)

**Data flow:** SQL Server / CSV / REST API → Azure Data Factory (optional ingestion) → ADLS Gen2 landing → Bronze streaming table → Silver streaming table → Gold materialized view → Databricks SQL warehouse → Power BI.

Rejected claim events are written to a separate quarantine table directly from Bronze. The example implements the Lakeflow component; upstream ADF ingestion and downstream Power BI are integration points, not provisioned resources.

## 3. What are declarative pipelines?

A declarative pipeline lets engineers describe the datasets they want and the transformations needed to produce them. The pipeline engine analyzes table references, builds a directed acyclic graph (DAG), and manages execution order and parallelism.

For example, if Gold reads Silver and Silver reads Bronze, the engine understands those dependencies without the developer manually scheduling three notebooks.

| Traditional procedural approach | Declarative approach |
| --- | --- |
| Specify execution order explicitly | Dependencies inferred from table references |
| Manage reads, writes and streaming lifecycle | Define dataset transformations that return DataFrames |
| Build and maintain quality checks manually | Declare built-in expectations |
| Design and maintain checkpoint paths for streaming | Pipeline manages streaming state and checkpoint locations |
| Hand-code CDC MERGE logic when needed | AUTO CDC supports applying ordered change events |
| Custom orchestration and observability | Built-in DAG, progress, lineage and event log |

Declarative does not mean no engineering: source contracts, transformations, keys, quality policies, orchestration across systems, recovery strategy and security remain the engineer's responsibility.

## 4. Core components

| Component | Purpose |
| --- | --- |
| Pipeline | Source definitions plus execution configuration |
| Flow | Query or processing logic populating a target dataset |
| Streaming table | Persists results from incremental streaming reads |
| Materialized view | Persists query results; incremental refresh is used when supported and appropriate |
| Temporary view | Reusable intermediate logical dataset without persistent table storage |
| Auto Loader | Incremental discovery and ingestion of cloud files |
| Expectations | Row-level quality constraints and violation actions |
| AUTO CDC | Applies ordered source changes for SCD Type 1 or SCD Type 2 |
| Event log | Structured pipeline progress, errors, lineage and available quality metrics |
| Unity Catalog | Central governance, permissions, discovery and lineage |

## 5. Technology stack

| Layer | Technology |
| --- | --- |
| Source | SQL Server, CSV files, REST API (illustrative) |
| Ingestion | Azure Data Factory or Lakeflow Connect; Auto Loader for landed files |
| Storage | Azure Data Lake Storage Gen2, Delta Lake |
| Transformation | Azure Databricks Lakeflow pipelines, PySpark or SQL |
| Security | Microsoft Entra ID, Unity Catalog, storage credentials and external locations |
| Orchestration | Lakeflow Jobs, optionally triggered by ADF |
| Monitoring | Pipeline DAG, event log, notifications |
| Reporting | Databricks SQL warehouse and Power BI |
| Source control and delivery | GitHub, GitHub Actions, Databricks Declarative Automation Bundles |

## 6. Medallion architecture

| Layer | Implementation | Output |
| --- | --- | --- |
| Landing | Source files stored in ADLS Gen2 | Immutable input files |
| Bronze | Auto Loader with streaming reads and source metadata | `bronze_claims` |
| Silver | Normalize claim status and validate identifiers, amounts, dates and statuses | `silver_claims` |
| Quarantine | Preserve invalid events using the inverse of the Silver rule | `claims_quarantine` |
| Gold | Aggregate valid claims by date and status | `gold_daily_claims` |

This demo uses an append-only event input. It does **not** deduplicate claim IDs or reconcile status changes. Use bounded event deduplication or CDC with correctly defined keys and ordering for mutable or duplicate-prone production data.

## 7. Repository structure

```text
declarative-pipelines/
├── README.md
├── assets/
│   └── declarative-pipelines-architecture.png
├── src/
│   └── claims_pipeline.py
└── sample-data/
    └── claims.csv
```

## 8. Prerequisites and setup

1. An Azure Databricks Premium workspace with Unity Catalog enabled.
2. Access to an existing catalog and permission to create tables/materialized views in its target schema.
3. An approved ADLS Gen2 external location or Unity Catalog volume with read access for the pipeline identity. For the demo, an existing writable volume is sufficient.
4. A Lakeflow pipeline with support for data quality expectations. For classic pipeline editions select **Advanced**; serverless support depends on workspace configuration.
5. An optionally available Databricks SQL warehouse for querying the output.

Example demo setup (replace the catalog name and use an existing catalog you are allowed to modify):

```sql
CREATE SCHEMA IF NOT EXISTS healthcare.claims_demo;

CREATE VOLUME IF NOT EXISTS healthcare.claims_demo.landing;
```

Upload [sample-data/claims.csv](sample-data/claims.csv) to the volume under a `claims` directory:

```text
/Volumes/healthcare/claims_demo/landing/claims/claims.csv
```

For a production ADLS-backed external volume, have the platform team provide the storage credential, external location and necessary privileges. Do not commit secrets, storage account keys, tokens, or real patient information to GitHub.

## 9. Implement the pipeline in PySpark

The full implementation is available in [src/claims_pipeline.py](src/claims_pipeline.py). Use the current Python API:

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F
```

### Step 1 — Bronze: incremental ingestion

```python
@dp.table(name="bronze_claims")
def bronze_claims():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(SCHEMA)
        .load(LANDING)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
```

The source script defines the schema and landing path. Auto Loader finds new files on subsequent updates and the pipeline tracks progress. Rescue mode preserves unexpected fields or type mismatches for investigation rather than silently accepting them as clean.

### Step 2 — Silver: data quality

```python
@dp.table(name="silver_claims")
@dp.expect_or_drop("valid_claim", VALID)
def silver_claims():
    return normalized_claims()
```

The source script defines `normalized_claims()` and the shared SQL predicate `VALID`. It validates nonblank claim and veteran IDs, nonnegative claim amount, populated date, permitted status, and no rescued data.

### Step 3 — Quarantine: invalid records

```python
@dp.table(name="claims_quarantine")
def claims_quarantine():
    return (
        normalized_claims()
        .filter(F.expr(f"NOT coalesce(({VALID}), false)"))
        .withColumn("error_reason", F.lit("Claim validation failed; inspect raw fields"))
    )
```

Dropping an expectation violation does not automatically create a quarantine table. The separate branch reads the same Bronze records, applies the complementary predicate, and preserves rejected rows and source metadata.

### Step 4 — Gold: business-ready aggregates

```python
@dp.materialized_view(name="gold_daily_claims")
def gold_daily_claims():
    return (
        spark.read.table("silver_claims")
        .groupBy("claim_date", "claim_status")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("claim_amount").alias("total_claim_amount")
        )
    )
```

The materialized view calculates daily claim count and total claim amount by status. A supported refresh may maintain the result incrementally; the engine can choose a full recomputation when necessary.

## 10. Deploy and execute in Azure Databricks

1. Clone this repository in a Databricks Git folder, or upload the Python source file to the workspace.
2. Open **Jobs & Pipelines** and create a new ETL/Lakeflow pipeline.
3. Set the pipeline source to `src/claims_pipeline.py`.
4. Choose the output catalog `healthcare` and schema `claims_demo`.
5. Set pipeline configuration:
   - Key: `claims.landing_path`
   - Value: `/Volumes/healthcare/claims_demo/landing/claims/`
6. Choose serverless if available and suitable, or supported classic compute with the Advanced edition for expectations.
7. Use triggered mode for this demo. Validate the pipeline, then start an update.
8. Inspect the generated DAG and verify that Bronze feeds both Silver and quarantine, while Silver feeds Gold.
9. For a second test, upload a **new, uniquely named** CSV containing new events and rerun the pipeline. Avoid overwriting or duplicating input files.
10. Query output tables from a SQL warehouse or supported compute.

Do not run the decorated dataset definitions as a conventional Python script or manually call `writeStream.start()` inside them; Lakeflow manages the pipeline execution. UI labels may vary by workspace version.

## 11. Data quality strategies

| Policy | Python | Behavior |
| --- | --- | --- |
| Warn | `@dp.expect("rule", "condition")` | Keep invalid records and collect metrics |
| Drop | `@dp.expect_or_drop("rule", "condition")` | Exclude invalid records from that dataset |
| Fail | `@dp.expect_or_fail("rule", "condition")` | Fail the offending flow update |

Use warnings for monitoring, drops with an explicit quarantine branch for noncritical bad records, and failures for critical violations. A triggered pipeline is not an all-table transaction: a failed expectation can roll back the offending flow while independent flows continue. Continuous mode can stop dependent flows as well.

## 12. CDC and SCD Type 1 / Type 2

For claims with changing statuses or other mutable entities, design a separate change feed with an operation column, a business key and a deterministic change sequence.

| Type | Behavior |
| --- | --- |
| SCD Type 1 | Replace the current attribute values |
| SCD Type 2 | Retain historical versions and validity intervals |

Example extension (not part of the runnable append-only demo; requires a `claim_change_feed` source containing `claim_id`, `change_sequence`, `operation`, and business columns):

```python
dp.create_streaming_table("dim_claim_history")

dp.create_auto_cdc_flow(
    target="dim_claim_history",
    source="claim_change_feed",
    keys=["claim_id"],
    sequence_by=F.col("change_sequence"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "change_sequence"],
    stored_as_scd_type=2
)
```

For SCD Type 1, set `stored_as_scd_type=1`. For SCD Type 2, history is tracked using validity columns such as `__START_AT` and `__END_AT`. Use a reliable non-null sequence and tie-breaker when necessary.

A normal streaming read from an append-only Delta table is not equivalent to reading updates/deletes. Use an appropriate source CDC feed or Delta Change Data Feed and map its change metadata before applying AUTO CDC.

## 13. Triggered vs. continuous execution

| Triggered | Continuous |
| --- | --- |
| Processes available data for the update and stops | Remains active, applying new data as it arrives |
| Useful for scheduled batch or incremental refresh | Useful for lower-latency freshness requirements |
| Compute can stop between runs | Evaluate ongoing compute costs and latency needs |
| Example: daily claims reporting | Example: continuously updated operational dashboard |

Both modes can contain streaming tables and materialized views.

## 14. Monitoring, reconciliation and failure recovery

Monitor the pipeline graph, update status, flow metrics, expectation statistics, error messages, and the event log.

For an authorized owner, a basic event-log query can be executed using a published pipeline table:

```sql
SELECT timestamp, event_type, message
FROM event_log(TABLE(healthcare.claims_demo.silver_claims))
ORDER BY timestamp DESC;
```

Verify the first sample run:

```sql
SELECT 'Bronze' AS layer, COUNT(*) AS records
FROM healthcare.claims_demo.bronze_claims
UNION ALL
SELECT 'Silver', COUNT(*) FROM healthcare.claims_demo.silver_claims
UNION ALL
SELECT 'Quarantine', COUNT(*) FROM healthcare.claims_demo.claims_quarantine;

SELECT * FROM healthcare.claims_demo.gold_daily_claims
ORDER BY claim_date, claim_status;
```

**Expected results for the included sample file (first successful update):**

| Layer | Expected records |
| --- | ---: |
| Bronze | 5 |
| Silver | 3 |
| Quarantine | 2 |
| Gold | 3 |

| claim_date | claim_status | claim_count | total_claim_amount |
| --- | --- | ---: | ---: |
| 2026-01-01 | APPROVED | 1 | 1000.00 |
| 2026-01-01 | PENDING | 1 | 750.00 |
| 2026-01-01 | REJECTED | 1 | 500.00 |

The three valid rows total 2250.00. A claim with business status REJECTED is valid input; quarantine represents technical data-quality rejection, not a business claim decision.

For this one-to-one routing example, Bronze = Silver + Quarantine after all three flows successfully finish. Production reconciliation must also account for deduplication, joins, CDC, micro-batch boundaries, and independently committed flows.

**Recovery procedure:**
1. Identify the failed flow and its exception in the pipeline event log.
2. Check permissions, schema contracts, data quality, resources and source availability.
3. Fix the issue in development, validate changes and deploy.
4. Rerun the update. Managed checkpoints and Delta commits support recovery without reprocessing already tracked input under normal conditions.
5. Reconcile downstream results and alert stakeholders.
6. Use full refresh only after impact analysis: it can reset state and reread available source history. Missing historical source data can result in incomplete rebuilt tables.

## 15. Security and governance

- Use Microsoft Entra identities and governed storage credentials; avoid hardcoded credentials.
- Apply Unity Catalog least-privilege permissions to catalogs, schemas, tables, and volumes.
- Restrict Bronze and quarantine access as they may include sensitive fields.
- Publish only authorized Gold datasets to Power BI; apply row- and column-level controls as appropriate.
- Review lineage, audit logs, data retention, and access permissions.
- Use only synthetic or properly approved de-identified data in public repositories.

## 16. Performance and production practices

- Use Auto Loader and incremental reads for new files.
- Select only required columns and filter early where practical.
- Monitor file sizes, skew, streaming state growth and refresh duration.
- Use supported serverless or appropriately sized classic compute.
- Choose clustering and other Delta optimizations based on measured access patterns.
- Define a schema evolution policy; rescue unexpected data and manage version changes deliberately.
- Design business-key deduplication and deterministic CDC ordering separately from file tracking.
- Record data quality SLOs, alert thresholds, and upstream/downstream dependencies.

## 17. GitHub CI/CD strategy

Recommended production workflow:

```text
Feature branch → Pull request → Lint / unit tests → Deploy to development
    → Integration tests → Release approval → Test / production deployment
```

Use GitHub Actions and Databricks Declarative Automation Bundles (formerly Asset Bundles) to version pipeline/job resources and deploy to separate development, test, and production targets. Use a service principal with short-lived authentication where supported and environment-specific settings for catalog, schema and landing path.

Typical bundle commands after defining your own bundle and authentication configuration:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev claims_pipeline
```

This repository includes the pipeline definitions and sample input only; provisioning, bundle YAML, authentication, automated deployment and Power BI configuration must be supplied for your workspace.

## 18. Important interview points

- Declarative means defining the required result rather than manually directing each execution step.
- Dependency graphs are inferred automatically from source and target references.
- `@dp.table` with a streaming read defines a streaming table; `@dp.materialized_view` with a batch read defines a materialized view.
- Auto Loader tracks newly discovered files; it does not guarantee business-key uniqueness.
- Data quality expectations support retain, drop or fail actions.
- Quarantine requires a separate explicit branch.
- AUTO CDC processes sequenced changes and supports SCD Type 1 and Type 2.
- Streaming and batch transformations can coexist in a single pipeline.
- Checkpointing and Delta transactions support fault recovery; the whole multi-table pipeline is not one atomic transaction.
- Unity Catalog governs data and access, while the event log supports operational troubleshooting.
- ADF or Lakeflow Jobs can orchestrate external dependencies and schedule pipeline updates.

### Interview-ready explanation

In a healthcare claims solution, I would use Lakeflow pipelines to define a medallion architecture. ADF can land data from SQL Server and APIs into ADLS Gen2. Auto Loader incrementally ingests new files into Bronze; Silver applies business transformations and expectations and routes invalid data into quarantine. Gold materialized views calculate reporting metrics, which can be consumed by Power BI through Databricks SQL. Databricks automatically resolves dependencies and manages streaming state. For mutable records, I would use a sequenced CDC feed and AUTO CDC to implement SCD Type 1 or Type 2. I would also use Unity Catalog for governance, event logs and alerts for monitoring, and GitHub-based CI/CD for controlled deployments.

## 19. Official documentation

- [Spark Declarative Pipelines on Lakeflow](https://learn.microsoft.com/en-us/azure/databricks/ldp/)
- [Pipeline concepts](https://learn.microsoft.com/en-us/azure/databricks/ldp/concepts/pipelines)
- [Transform data with pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/transform)
- [Data quality expectations](https://learn.microsoft.com/en-us/azure/databricks/ldp/expectations)
- [AUTO CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc)
- [Triggered vs continuous execution](https://learn.microsoft.com/en-us/azure/databricks/ldp/pipeline-mode)
- [Event logs](https://learn.microsoft.com/en-us/azure/databricks/ldp/monitor-event-logs)
- [Best practices](https://learn.microsoft.com/en-us/azure/databricks/ldp/best-practices)

**Validation status:** The example is illustrative and statically checked; actual deployment, source compatibility, execution metrics and output must be validated in your Databricks workspace. No production data or claimed performance benchmarks are included.
