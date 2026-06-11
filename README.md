# Iceberg BigLake CDC Pipeline

Real-time Change Data Capture (CDC) pipeline that streams operational data from PostgreSQL into an Apache Iceberg Lakehouse on GCP, enabling near-real-time analytics with full ACID compliance.

**Data flow:** PostgreSQL WAL → Debezium → Cloud Pub/Sub → Spark Structured Streaming → Iceberg (GCS + BigLake Metastore) → BigQuery

See [CLAUDE.md](CLAUDE.md) for full architecture details, [PRODUCTION_NOTES.md](PRODUCTION_NOTES.md) for production deployment considerations, and [docs/OPENMETADATA.md](docs/OPENMETADATA.md) for the OpenMetadata discovery / lineage / data-quality integration.

---

## Prerequisites

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) (package manager)
- Java 17+ (required by PySpark)
- Docker & Docker Compose (for Pub/Sub emulator)
- GCP service account JSON key with BigLake and GCS permissions

## Setup

### 1. Install Dependencies

```bash
uv sync
```

### 2. Configure Environment

Copy and edit the environment file:

```bash
cp .env.local.example .env.local  # or edit .env.local directly
```

Required variables in `.env.local`:

```env
# Pub/Sub (local emulator)
PUBSUB_EMULATOR_HOST=localhost:8085
PUBSUB_PROJECT_ID=local-project
PUBSUB_TOPIC_ID=cdc-events
PUBSUB_SUBSCRIPTION_ID=cdc-events-sub

# Iceberg / BigLake Metastore
ICEBERG_GCP_PROJECT_ID=<your-gcp-project>
ICEBERG_CATALOG_NAME=<your-biglake-catalog>
ICEBERG_WAREHOUSE=bq://projects/<your-gcp-project>/locations/<region>
ICEBERG_GCS_BUCKET=gs://<your-bucket>
ICEBERG_DATABASE_NAME=cdc_db
ICEBERG_TABLE_NAME=users
ICEBERG_BIGLAKE_ENDPOINT=https://biglake.googleapis.com/iceberg/v1/restcatalog
ICEBERG_SERVICE_ACCOUNT_JSON_KEYFILE=/path/to/service-account.json
```

### 3. Start Pub/Sub Emulator

```bash
make up
```

This starts the GCP Pub/Sub emulator on port 8085 and auto-creates the topic and subscription.

Verify it's healthy:

```bash
make logs
```

---

## Running the Pipeline

### Option A: Streaming Mode (Full CDC Pipeline)

Runs Spark Structured Streaming that continuously consumes CDC events from Pub/Sub and writes to Iceberg via MERGE INTO.

**Step 1: Publish test CDC events** (inserts, updates, deletes)

```bash
make publish-test
```

This publishes a deterministic scenario: 10 inserts → 4 updates → 2 deletes (expected final: 8 rows).

**Step 2: Run the E2E verification** (batch pull + Iceberg write + read back)

```bash
source ~/.zshrc
PUBSUB_EMULATOR_HOST=localhost:8085 uv run python development/verify_iceberg_write.py
```

This script:
1. Publishes 5 test messages to Pub/Sub emulator
2. Creates a Spark session with Iceberg catalog
3. Pulls messages via Pub/Sub client
4. Parses Debezium CDC events
5. Ensures Iceberg table exists (with schema evolution)
6. Merges events into Iceberg table
7. Reads back and displays the result

### Option B: Bulk Load (1M Rows)

Loads ~1 million rows directly into a `users_bulk` Iceberg table, bypassing Pub/Sub. Generates realistic user data routed through the CDC parser and Iceberg writer.

```bash
source ~/.zshrc
uv run python development/load_bulk_data.py
```

Progress is logged per batch:

```
Batch 1/100 done | id 1–10,000 | batch: 5.5s | total: 6s | rate: 1,811 rows/s
Batch 2/100 done | id 10,001–20,000 | batch: 3.5s | total: 9s | rate: 2,223 rows/s
...
Done! 1,000,000 rows in Iceberg table | Total time: 289s | Avg rate: 3,465 rows/s
```

To resume after an interruption, edit `START_ID` in `development/load_bulk_data.py` to the next unloaded id.

---

## Available Make Commands

| Command | Description |
|---------|-------------|
| `make up` | Start Pub/Sub emulator (Docker Compose) |
| `make down` | Stop all Docker services |
| `make logs` | Stream Docker Compose logs |
| `make init-pubsub` | Manually initialize Pub/Sub topic and subscription |
| `make publish-test` | Publish test CDC messages to emulator |
| `make test` | Run unit tests |
| `make test-integration` | Run integration tests (requires emulator) |

---

## Project Structure (Polylith)

```
bases/cdc_pipeline/
  spark_job/           # Streaming job entry point
components/cdc_pipeline/
  cdc_parser/          # Parse Debezium JSON into structured columns
  iceberg_writer/      # Iceberg table management + MERGE INTO
  pubsub_reader/       # Pub/Sub stream and batch readers
  settings/            # Pydantic settings (env-based config)
  spark_session/       # Spark session factory with Iceberg catalog
projects/
  spark_job/           # Deployable artifact (bundles base + components)
development/
  pubsub_init.py       # Create Pub/Sub topic + subscription on emulator
  publish_test_messages.py  # Publish sample CDC events (insert/update/delete)
  verify_iceberg_write.py   # E2E verification: Pub/Sub → parse → Iceberg → read back
  load_bulk_data.py    # Bulk load 1M rows into Iceberg
infrastructure/        # Pulumi IaC (planned)
test/                  # Unit and integration tests
```

---

## Running Tests

```bash
# Unit tests only
make test

# Integration tests (requires Pub/Sub emulator running)
make test-integration

# All tests with verbose output
uv run pytest test/ -v
```

---

## Querying from BigQuery

With `bq://` warehouse federation, Iceberg tables appear as native BigQuery datasets:

```sql
SELECT department, country, COUNT(*) as user_count
FROM `<project>.<catalog>`.cdc_db.users
GROUP BY department, country
ORDER BY user_count DESC
```

---

## Further Reading

- [CLAUDE.md](CLAUDE.md) — Architecture, data flow, Polylith conventions
- [PRODUCTION_NOTES.md](PRODUCTION_NOTES.md) — Production concerns, Iceberg internals, scaling, deployment checklist
