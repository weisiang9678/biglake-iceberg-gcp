# OpenMetadata Integration

Local OpenMetadata POC sitting on top of the Iceberg BigLake CDC pipeline.
It provides discovery, end-to-end lineage, column profiling, and data
quality tests for `cdc_db.users` — without touching pipeline code.

## What it gives you

| Capability     | Where in the UI                     | Powered by                          |
|----------------|-------------------------------------|-------------------------------------|
| Discovery      | Explore → Tables                    | Iceberg REST ingestion (hourly)     |
| Schema history | Table page → Schema tab             | Iceberg snapshots                   |
| Lineage        | Table page → Lineage tab            | `cdc_lineage.py` (manual edges)     |
| Profiling      | Table page → Profiler & Data Quality| `profiler.yaml` (daily)             |
| Data quality   | Table page → Profiler & Data Quality| `data_quality.yaml` (hourly)        |
| PII tagging    | Column row badge                    | `bootstrap/glossary.json`           |

## Architecture

```
┌ development/openmetadata/ (docker compose) ────────────────┐
│  om-server   :8585    UI + API                             │
│  om-ingestion :8080   Airflow (runs workflows)             │
│  om-postgres          metadata store                       │
│  om-opensearch        search index                         │
└────────────────────────────────────────────────────────────┘
       │
       │ Iceberg REST connector (GCP SA auth)
       ▼
  https://biglake.googleapis.com/iceberg/v1/restcatalog
       │
       ▼
  your_iceberg_lakehouse.cdc_db.users
```

## Bootstrap

1. `make om-up` — wait ~2 min for the first-time migration
2. Open http://localhost:8585 (`admin` / `admin`)
3. Copy the `ingestion-bot` JWT from **Settings → Bots → ingestion-bot**
4. Append to `.env.local`:
   ```
   OM_HOST=http://localhost:8585/api
   OM_JWT_TOKEN=<paste>
   ```
5. `make om-ingest` — pull Iceberg catalog metadata
6. `make om-lineage` — register Postgres → Pub/Sub → Spark → Iceberg edges
7. `make om-profile` — profile columns
8. `make om-quality` — run DQ tests

## Verification checklist

- [ ] UI shows database service `your_iceberg_lakehouse` with schema `cdc_db`
- [ ] `users` table page shows all columns and the partition spec
  (`bucket(16, id)`, `truncate(7, created_at)`)
- [ ] Lineage tab shows: `postgres-oltp.public.users → cdc-events → spark-dataproc → cdc_db.users`
- [ ] Profiler tab shows null %, distinct counts, min/max for numeric columns
- [ ] Data quality tab shows `users_cdc_health` suite with 4/4 passing
- [ ] `users.email` and `users.name` are tagged `PII.Sensitive`

## Files

| Path                                                       | Purpose                               |
|------------------------------------------------------------|---------------------------------------|
| `development/openmetadata/docker-compose.yml`              | Local OM stack (Postgres + OpenSearch)|
| `development/openmetadata/ingestion/iceberg_rest.yaml`     | Metadata ingestion workflow           |
| `development/openmetadata/ingestion/profiler.yaml`         | Column profiler workflow              |
| `development/openmetadata/ingestion/data_quality.yaml`     | DQ test suite                         |
| `development/openmetadata/lineage/cdc_lineage.py`          | Manual lineage registration           |
| `development/openmetadata/bootstrap/glossary.json`         | Glossary + PII tag assignments        |

## Why Postgres + OpenSearch (not MySQL + Elasticsearch)

OM's default stack uses MySQL + Elasticsearch. We swap both to keep the
local RAM footprint around 2.5 GB instead of ~4 GB. Functionally identical
for POC use — all OM features work with this configuration.

## Not in scope for the POC

- SSO / Google OAuth (we use basic auth)
- Usage analytics (requires query log ingestion)
- Auto PII classifier (tags are declared manually in `glossary.json`)
- dbt / Airflow / Looker connectors
- Deployment to GKE or Cloud Run (local Docker only)
