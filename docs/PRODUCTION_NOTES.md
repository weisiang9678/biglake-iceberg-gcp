# Production Notes: Iceberg Data Lakehouse Pipeline

Findings, concerns, and production considerations gathered during POC development. This document captures lessons learned from building the CDC pipeline (PostgreSQL → Debezium → Pub/Sub → Spark Structured Streaming → Iceberg → BigQuery) on GCP.

---

## Table of Contents

- [BigLake Metastore & Authentication](#biglake-metastore--authentication)
- [Warehouse Federation: bq:// vs gs://](#warehouse-federation-bq-vs-gs)
- [Iceberg Schema Evolution](#iceberg-schema-evolution)
- [Iceberg Partitioning & Sort Order](#iceberg-partitioning--sort-order)
- [Partition Evolution](#partition-evolution)
- [Metadata Management](#metadata-management)
- [MERGE INTO & CDC at Scale](#merge-into--cdc-at-scale)
- [GCS Rate Limits & Connection Timeouts](#gcs-rate-limits--connection-timeouts)
- [Table & Namespace Provisioning](#table--namespace-provisioning)
- [Bulk CSV Loading via Spark](#bulk-csv-loading-via-spark)
- [Production Deployment Checklist](#production-deployment-checklist)

---

## BigLake Metastore & Authentication

### Catalog Authentication

BigLake Metastore uses `GoogleAuthManager` (requires Iceberg >= 1.10) to authenticate REST catalog API calls. This is separate from GCS file I/O authentication.

```
Spark → BigLake REST API (GoogleAuthManager via ADC/service account)
Spark → GCS file I/O (credential vending via BigLake)
```

**Key Spark configs:**

| Config | Value | Purpose |
|--------|-------|---------|
| `rest.auth.type` | `GoogleAuthManager` | Authenticates to BigLake REST catalog |
| `header.X-Iceberg-Access-Delegation` | `vended-credentials` | BigLake vends temporary GCS credentials |
| `header.x-goog-user-project` | `<project-id>` | Billing project for API calls |
| `io-impl` | `GCSFileIO` | GCS file I/O via Iceberg (not Hadoop) |
| `rest-metrics-reporting-enabled` | `false` | Avoids unsupported metrics endpoint |

### Service Account Permissions Required

| Role | Purpose |
|------|---------|
| `roles/biglake.admin` | Manage catalogs, databases, tables |
| `roles/storage.objectAdmin` | Read/write Parquet data files on GCS |
| `roles/serviceusage.serviceUsageConsumer` | Required for API billing attribution |

### Credential Vending

With credential vending enabled on the BigLake catalog, the service account only needs catalog-level permissions. BigLake vends short-lived GCS credentials for file I/O — no direct GCS service account key needed for storage access.

**Setup:** Enable credential vending via `gcloud biglake catalogs update` with `--credential-vending` flag.

---

## Warehouse Federation: bq:// vs gs://

### gs:// warehouse

- Tables stored on GCS, managed by BigLake Metastore
- BigQuery **cannot** discover these tables natively
- Requires manual BigQuery external table linking

### bq:// warehouse (recommended)

- **Dual-registration**: tables are registered in both BigLake Metastore and BigQuery catalog
- BigQuery discovers Iceberg namespaces as **native datasets** and tables as **native tables**
- Query directly from BigQuery without any manual linking

**Format:** `bq://projects/<project-id>/locations/<region>`

**Requirement:** `CREATE NAMESPACE` must include `LOCATION` and `gcp-region` properties:

```sql
CREATE NAMESPACE IF NOT EXISTS catalog.database
LOCATION 'gs://bucket/database'
WITH DBPROPERTIES ('gcp-region' = 'asia-southeast1')
```

Without these properties, BigQuery won't discover the dataset.

---

## Iceberg Schema Evolution

Iceberg supports full schema evolution — all changes are **metadata-only** (no data rewrite):

| Operation | SQL | Notes |
|-----------|-----|-------|
| Add columns | `ALTER TABLE t ADD COLUMNS (col TYPE)` | Existing rows return NULL for new columns |
| Drop columns | `ALTER TABLE t DROP COLUMN col` | Data files are not rewritten |
| Rename columns | `ALTER TABLE t RENAME COLUMN old TO new` | Metadata-only |
| Widen types | `ALTER TABLE t ALTER COLUMN col TYPE bigint` | e.g. int → long, float → double |

### POC Finding: Schema Evolution in Practice

When we added `department`, `country`, `status`, `created_at` to the existing `users` table:
- Old rows (written before the schema change) show `NULL` for the new columns
- New rows have all columns populated
- No data files were rewritten
- Both old and new data files coexist and are queryable transparently

### Idempotent Schema Management

Our `ensure_iceberg_table()` function handles this by:
1. `CREATE TABLE IF NOT EXISTS` with a minimal base schema
2. Check existing columns via `spark.table(fqn).schema.fields`
3. `ALTER TABLE ADD COLUMNS` only for missing columns

This makes the function safe to call on every job startup.

---

## Iceberg Partitioning & Sort Order

### Hidden Partitioning

Iceberg uses **hidden partitioning** — partition transforms are applied transparently without requiring users to manage partition columns.

| Transform | Example | Use Case |
|-----------|---------|----------|
| `bucket(N, col)` | `bucket(16, id)` | Even distribution for MERGE join keys |
| `truncate(N, col)` | `truncate(7, created_at)` | Year-month on ISO 8601 strings |
| `days(col)` | `days(ts)` | Daily partitions on timestamps |
| `months(col)` | `months(ts)` | Monthly partitions on timestamps |
| `identity(col)` | `identity(country)` | Partition by exact column value |

### Current Table Setup

- **Partition**: `truncate(7, created_at)` — partitions by year-month (e.g. `2026-03`)
- **Sort order**: `WRITE ORDERED BY department, country` — optimizes analytical query filters via min/max pruning on Parquet row groups

### Why bucket(16, id) Was Also Added

The MERGE INTO join key is `id`. Bucketing on `id` means Spark only scans ~1/16th of the table per merge. This was added first during POC, then `truncate(7, created_at)` was added via partition evolution. Both coexist.

---

## Partition Evolution

Iceberg supports **partition evolution** — changing the partition scheme without rewriting data.

### How It Works

- Old data files keep their original partition layout
- New data files use the new partition spec
- Iceberg tracks which spec applies to which files in metadata
- Query engine handles both layouts transparently

### POC Finding: Mixed Partition Specs in GCS

After adding `truncate(7, created_at)` to a table that already had `bucket(16, id)`:

```
# Old files (written before partition evolution)
data/id_bucket_16=10/file.parquet

# New files (written after partition evolution)
data/id_bucket_16=2/created_at_trunc_7=2026-03/file.parquet
```

This is normal. To consolidate all files under the new layout:

```sql
CALL catalog.system.rewrite_data_files('db.table')
```

To remove an old partition field (metadata-only, no rewrite):

```sql
ALTER TABLE t DROP PARTITION FIELD bucket(16, id)
```

---

## Metadata Management

### Metadata Files

Every DDL or DML operation creates a new metadata JSON file in the table's `metadata/` directory on GCS. This is by design for snapshot isolation and time travel.

**Example chain:**
```
metadata/v1.json  →  original schema
metadata/v2.json  →  added columns
metadata/v3.json  →  added partition field
metadata/v4.json  →  data write (snapshot)
```

### These Are Managed Automatically

The Iceberg catalog (BigLake Metastore) manages the metadata lifecycle. **Never modify metadata files manually.**

### Production Maintenance

Over time, old snapshots accumulate. Schedule periodic cleanup:

```sql
-- Expire snapshots older than 7 days
CALL catalog.system.expire_snapshots('db.table', TIMESTAMP '2026-03-22 00:00:00', 100)

-- Remove orphaned files not referenced by any snapshot
CALL catalog.system.remove_orphan_files('db.table')

-- Compact small manifest files
CALL catalog.system.rewrite_manifests('db.table')

-- Compact small data files into larger ones
CALL catalog.system.rewrite_data_files('db.table')
```

---

## MERGE INTO & CDC at Scale

### How MERGE Works

Each micro-batch:
1. **Reads** the target table (scans matching partitions)
2. **Matches** source rows against target rows on the join key (`id`)
3. **Writes** new data files with inserts/updates/deletes applied
4. **Deletes** old data files (replaced by new versions)
5. **Commits** metadata snapshot to BigLake catalog

### MERGE_CARDINALITY_VIOLATION

If a single micro-batch contains multiple events for the same `id` (e.g. insert → update → delete), MERGE fails with `MERGE_CARDINALITY_VIOLATION`.

**Fix:** Deduplicate the source DataFrame before MERGE — keep only the latest event per `id` by `ts_ms`:

```python
window = Window.partitionBy("id").orderBy(F.col("ts_ms").desc())
deduped = df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
```

### Scaling Concerns

| CDC Traffic | Approach |
|-------------|----------|
| Low (<1K events/s) | Current MERGE approach works fine on Dataproc |
| Moderate (1K-10K events/s) | Increase trigger interval (30-60s), tune batch size, scale Dataproc workers |
| High (>10K events/s) | Switch to **append-only writes** + periodic compaction/dedup batch job |

### Append-Only Alternative

For very high throughput, skip MERGE and use append writes:
1. Write CDC events as raw appends (`df.writeTo(table).append()`)
2. Periodically run a batch job to deduplicate and compact
3. Reads use Iceberg's merge-on-read to resolve the latest state

This trades read complexity for write throughput.

---

## GCS Rate Limits & Connection Timeouts

### POC Finding

During bulk load of 1M rows (100 batches of 10K), the pipeline hit `java.net.ConnectException: Operation timed out` after ~560K rows. This was caused by overwhelming GCS with too many concurrent file operations.

### GCS Per-Bucket Rate Limits

| Operation | Approximate Limit |
|-----------|------------------|
| Object writes (create/update) | ~1,000/s per bucket |
| Object reads | ~5,000/s per bucket |
| Object list | ~5,000/s per bucket |

### Mitigation Strategies

1. **Throttle between batches** — add `time.sleep(0.5)` between commits to give GCS breathing room
2. **Larger batch sizes** — fewer, bigger commits = fewer total GCS operations
3. **Dataproc managed connector** — the production GCS connector has optimized connection pooling, retry backoff, and higher throughput vs local `GCSFileIO`
4. **Multiple buckets** — spread tables across buckets for independent rate limits
5. **Connection pool tuning** — configure `fs.gs.http.max.retry` and connection pool size in Spark/Hadoop settings

**Note:** The GCS timeout was primarily a local dev issue. Dataproc's managed GCS connector handles this much better in production.

---

## Table & Namespace Provisioning

### Three Production Patterns

| Pattern | Description | When to Use |
|---------|-------------|-------------|
| **IaC-managed** | Pulumi/Terraform creates catalogs, namespaces, tables. Streaming job assumes they exist. | Strong platform eng, infrequent schema changes |
| **Schema migration tool** | Versioned migrations run as CI/CD step before deployment (like Alembic/Flyway) | Many tables, need audit trail, multiple consumers |
| **Application-managed** (current) | Streaming job ensures tables exist on startup with idempotent DDL | POC, single-table, fast iteration |

### Current Approach

Our `ensure_iceberg_table()` runs on every job startup (Pattern C). This is appropriate for the POC phase.

### Production Recommendation

Separate schema management from the streaming job:
- Extract DDL into a standalone schema migration component
- Run migrations as a pre-deploy step (Dataproc batch job or Cloud Build step)
- Streaming job only reads/writes data (principle of least privilege)
- Gate startup DDL behind a feature flag (`ICEBERG_ENSURE_SCHEMA_ON_STARTUP=false` in prod)

---

## Bulk CSV Loading via Spark

### Overview

The `csv_bulk_loader` base (`bases/cdc_pipeline/csv_bulk_loader/`) provides a 3-step DAG for loading large CSV files directly into the Iceberg lakehouse, bypassing the CDC pipeline (no Debezium, no Pub/Sub, no MERGE INTO).

### 3-Step DAG

| Step | Function | What It Does |
|------|----------|-------------|
| Read | `read_csv()` | Load CSV with explicit `StructType` schema (no `inferSchema` scan) |
| Clean | `clean_and_validate()` | Drop null IDs, trim whitespace, filter invalid status/country, deduplicate by ID |
| Write | `write_to_iceberg()` | Repartition dynamically, `df.writeTo(fqn).append()` |

### Why `append()` Instead of `MERGE INTO`

For bulk CSV loading where all rows are inserts:

| | `MERGE INTO` (CDC path) | `writeTo().append()` (bulk path) |
|---|---|---|
| **Use case** | Mixed inserts/updates/deletes | Pure inserts |
| **Join overhead** | Reads entire target table to match by `id` | No join — just append |
| **Dedup** | Required to avoid MERGE_CARDINALITY_VIOLATION | Optional (only if source has duplicates) |
| **Speed** | Slower (scan + match + rewrite) | Fast (direct write) |

### Dynamic Sizing

Partition count and driver memory are computed from the actual file size at runtime — no hardcoded values. This allows the same code to handle files from 10 MB to 20+ GB.

```
Partitions = ceil(file_size_mb / 128)   (min: 4)
Driver memory = 1024 + (file_size_gb × 100) MB   (min: 1024 MB, max: 8192 MB)
```

### Disk Space Requirements for Local Runs

Running on `local[*]` mode, Spark needs significant temp disk for shuffle files and sort spill — especially with Iceberg's `WRITE ORDERED BY` sort.

**Rule of thumb: 3× the CSV file size in free disk.**

| CSV Size | Minimum Free Disk | What Consumes It |
|----------|------------------|-----------------|
| 1 GB | 3 GB | Shuffle (~1 GB) + sort spill (~1 GB) + Parquet staging (~0.5 GB) |
| 5 GB | 15 GB | Shuffle (~5 GB) + sort spill (~5 GB) + Parquet staging (~2 GB) |
| 18 GB | 54 GB | Shuffle (~18 GB) + sort spill (~10 GB) + Parquet staging (~5 GB) |

**This is a local-only concern.** On Dataproc, each worker has its own local SSD for spill, and shuffle is distributed across workers.

### POC Results

| Run | CSV Size | Rows | Partitions | Time | Result |
|-----|----------|------|-----------|------|--------|
| 18 GB | 18 GB | 140M | 144 | ~10 min | Failed — disk full during write |
| 5 GB | 4.5 GB | 35M | 36 | ~2 min | Failed — disk full during write |
| 2 GB | 1.77 GB | 14M | 15 | 1.3 min | **Success** — 15.1M total rows in Iceberg |

### Usage

```bash
# Generate CSV (configurable size via TOTAL_ROWS in generate_large_csv.py)
make generate-csv

# Load into Iceberg
make bulk-insert-csv

# Or with a custom CSV path
source .env.local
uv run python -c "from cdc_pipeline.csv_bulk_loader.core import run; run('path/to/file.csv')"
```

---

## Production Deployment Checklist

### Infrastructure
- [ ] Dataproc cluster provisioned (managed Spark, always-on or auto-scaling)
- [ ] GCS bucket created with appropriate lifecycle rules
- [ ] BigLake catalog created with credential vending enabled
- [ ] Service accounts with least-privilege roles (separate for schema mgmt vs streaming)
- [ ] Pub/Sub topic and subscription created with dead-letter topic
- [ ] VPC networking configured for Dataproc → BigLake → GCS connectivity

### Pipeline Configuration
- [ ] Checkpoint location on GCS (not local) for streaming fault tolerance
- [ ] Trigger interval tuned to CDC volume (default: immediate, production: 10-60s)
- [ ] Batch size tuned (too small = many commits, too large = high memory)
- [ ] MERGE deduplication enabled (window by id, order by ts_ms)
- [ ] Schema evolution function is idempotent and handles all edge cases

### Monitoring & Operations
- [ ] Spark Structured Streaming metrics exported (processing rate, batch duration)
- [ ] GCS storage monitoring (bucket size, file count)
- [ ] BigLake catalog health monitoring
- [ ] Alerting on streaming query failures / lag
- [ ] Scheduled snapshot expiration and orphan file cleanup
- [ ] Scheduled data file compaction (`rewrite_data_files`) for read performance

### Data Quality
- [ ] Dead-letter queue for malformed CDC events
- [ ] Schema validation at parse stage (reject events that don't match expected schema)
- [ ] Row count reconciliation between source (PostgreSQL) and sink (Iceberg)
- [ ] Time travel queries for debugging (`SELECT * FROM table TIMESTAMP AS OF '...'`)
