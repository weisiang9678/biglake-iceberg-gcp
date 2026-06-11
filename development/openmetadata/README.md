# OpenMetadata (local POC)

Lightweight local OpenMetadata stack for cataloging the Iceberg BigLake CDC
pipeline. Uses Postgres + OpenSearch (instead of the default MySQL +
Elasticsearch) to keep the RAM footprint small.

## Start / stop

```bash
make om-up     # start OpenMetadata + Postgres + OpenSearch + Airflow
make om-down   # stop
```

Services:

| Service       | URL                      | Credentials      |
|---------------|--------------------------|------------------|
| OpenMetadata  | http://localhost:8585    | admin / admin    |
| Airflow       | http://localhost:8080    | admin / admin    |
| OpenSearch    | http://localhost:9200    | (no auth)        |

First boot takes ~2 minutes while the server migrates the Postgres schema
and seeds the OpenSearch indices.

## First-time bootstrap

0. Provide a GCP service-account key for BigLake/BigQuery access — either set
   `GCP_SA_KEY_PATH` to its absolute path, or drop the file at
   `development/openmetadata/gcp-sa.json` (gitignored, the default mount):
   ```bash
   export GCP_SA_KEY_PATH=/abs/path/to/your-sa.json
   ```
1. `make om-up`
2. Open http://localhost:8585 and log in (`admin` / `admin`)
3. Settings → Bots → `ingestion-bot` → copy the JWT token
4. Add to `.env.local`:
   ```
   OM_HOST=http://localhost:8585/api
   OM_JWT_TOKEN=<paste here>
   ```
5. `make om-ingest`   — runs the Iceberg REST metadata workflow once
6. `make om-lineage`  — registers the Postgres → Pub/Sub → Spark → Iceberg → BigQuery lineage
7. `make om-quality`  — runs the data-quality test suite once

## Re-ingestion

Ingestion is scheduled hourly inside the Airflow container once deployed.
To force a run outside the schedule use `make om-ingest` (metadata),
`make om-quality` (DQ), or trigger the DAG from the Airflow UI.

## Gotcha: updating `serviceConnection.config` after first ingest

OM persists `serviceConnection.config` on the service entity the **first time**
`make om-ingest` runs. Re-running ingest with an edited `iceberg_rest.yaml`
does **not** overwrite the stored connection, so later Profiler / Data Quality
workflows (which read the connection from OM's registry, not the YAML) will
keep using the original values.

Symptom: DQ / profiler fails with
`404 Not found: Dataset ... was not found in location US` even though
`iceberg_rest.yaml` already has `usageLocation: asia-southeast1`.

Fix — PATCH the live service:

```bash
set -a && source .env.local && set +a
curl -s -X PATCH \
  -H "Authorization: Bearer $OM_JWT_TOKEN" \
  -H "Content-Type: application/json-patch+json" \
  "http://localhost:8585/api/v1/services/databaseServices/name/${ICEBERG_CATALOG_NAME}" \
  -d '[
    {"op":"replace","path":"/connection/config/usageLocation","value":"asia-southeast1"},
    {"op":"replace","path":"/connection/config/taxonomyLocation","value":"asia-southeast1"}
  ]'
```

Alternative — hard-delete and re-ingest:

```bash
curl -X DELETE -H "Authorization: Bearer $OM_JWT_TOKEN" \
  "http://localhost:8585/api/v1/services/databaseServices/name/${ICEBERG_CATALOG_NAME}?recursive=true&hardDelete=true"
make om-ingest
```

## Teardown

```bash
make om-down           # stop, preserve volumes
docker compose -f development/openmetadata/docker-compose.yml down -v   # wipe everything
```
