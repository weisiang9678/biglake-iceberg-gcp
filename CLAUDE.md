# Iceberg BigLake CDC Pipeline

## Project Overview

A POC for a real-time Change Data Capture (CDC) pipeline that streams operational data from PostgreSQL into an Apache Iceberg Lakehouse on GCP, enabling near-real-time analytics with full ACID compliance in the data lake.

**Tech stack**: PostgreSQL, Debezium Server, Cloud Pub/Sub, Spark Structured Streaming (Dataproc), Apache Iceberg, GCS, BigLake Metastore, BigQuery
**Language**: Python
**IaC**: Pulumi (Python)
**Cloud**: GCP

## Architecture

Data flows through 5 layers:

| Layer | Components | Role |
|---|---|---|
| Operational | PostgreSQL (WAL logical replication) | OLTP source of truth |
| CDC & Transport | Debezium Server → Cloud Pub/Sub | Capture row-level changes, buffer for durability |
| Stream Processing | Spark Structured Streaming on Dataproc (managed cluster, always-on) | Continuously consume Pub/Sub and apply CDC events to Iceberg |
| Iceberg Lakehouse | GCS (Parquet) + BigLake Metastore (Iceberg REST catalog) | Single sink — storage and catalog |
| Analytical | BigQuery (compute-only) → BI tools (Looker, Tableau) | Query Iceberg tables without impacting production |

**Data flow**: PostgreSQL WAL → Debezium captures row changes as JSON → Pub/Sub buffers events → Spark Structured Streaming (always-on) continuously consumes stream, applies inserts/updates/deletes → writes Parquet to GCS and commits snapshots to BigLake Metastore → BigQuery reads catalog and scans GCS for analytics.

## Repository Structure

This project follows the **[Python Polylith](https://github.com/DavidVujic/python-polylith)** architecture:

```
bases/          # Entry points — each base is an app that interfaces with infrastructure
components/     # Reusable building blocks — shared logic across projects
projects/       # Deployable artifacts — combine bases + components into services
infrastructure/ # Pulumi IaC for all GCP resources (single root-level folder)
development/    # Development utilities and local tooling
test/           # Test suites
```

**Key rules:**
- **New reusable logic** goes in `components/` — treat these like LEGO bricks
- **New entry points** (e.g., a Spark streaming job, a CLI) go in `bases/`
- **Deployable units** (e.g., the Dataproc job packaging) go in `projects/`
- **All IaC** goes in `infrastructure/` — not inside individual projects
- Never import across bases — bases only import from components
- Workspace config lives in `workspace.toml`
