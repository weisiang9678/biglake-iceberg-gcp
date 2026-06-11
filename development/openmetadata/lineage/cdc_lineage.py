"""Register end-to-end CDC pipeline lineage in OpenMetadata.

Postgres(users) -> Pub/Sub(cdc-events) -> Spark(cdc_users_streaming) -> Iceberg(cdc_db.users)

Uses the OM REST API directly (stable across SDK versions). Run with `make om-lineage`
after `make om-ingest` has populated the Iceberg table.
"""

from __future__ import annotations

import os
import sys

import requests

OM_HOST = os.environ["OM_HOST"].rstrip("/")
OM_JWT = os.environ["OM_JWT_TOKEN"]
CATALOG = os.environ["ICEBERG_CATALOG_NAME"]
PROJECT = os.environ["ICEBERG_GCP_PROJECT_ID"]
DATABASE = os.environ["ICEBERG_DATABASE_NAME"]
TABLE = os.environ["ICEBERG_TABLE_NAME"]
PUBSUB_PROJECT = os.environ.get("PUBSUB_PROJECT_ID", "local-project")
PUBSUB_TOPIC = os.environ.get("PUBSUB_TOPIC_ID", "cdc-events")

H = {"Authorization": f"Bearer {OM_JWT}", "Content-Type": "application/json"}


def put(path: str, body: dict) -> dict:
    r = requests.put(f"{OM_HOST}{path}", json=body, headers=H, timeout=30)
    if r.status_code >= 300:
        sys.exit(f"PUT {path} -> {r.status_code}: {r.text}")
    return r.json() if r.text else {}


def get(path: str) -> dict | None:
    r = requests.get(f"{OM_HOST}{path}", headers=H, timeout=30)
    if r.status_code == 404:
        return None
    if r.status_code >= 300:
        sys.exit(f"GET {path} -> {r.status_code}: {r.text}")
    return r.json()


def ref(entity: dict, etype: str) -> dict:
    return {"id": entity["id"], "type": etype, "fullyQualifiedName": entity["fullyQualifiedName"]}


def main() -> None:
    # 1. Postgres source service + database/schema/table
    pg_service = put(
        "/v1/services/databaseServices",
        {
            "name": "postgres-oltp",
            "serviceType": "Postgres",
            "description": "Operational PostgreSQL; CDC source via Debezium WAL",
            "connection": {
                "config": {
                    "type": "Postgres",
                    "username": "postgres",
                    "authType": {"password": "placeholder"},
                    "hostPort": "postgres:5432",
                    "database": "app",
                }
            },
        },
    )
    pg_db = put(
        "/v1/databases",
        {"name": "app", "service": pg_service["fullyQualifiedName"]},
    )
    pg_schema = put(
        "/v1/databaseSchemas",
        {"name": "public", "database": pg_db["fullyQualifiedName"]},
    )
    pg_table = put(
        "/v1/tables",
        {
            "name": "users",
            "databaseSchema": pg_schema["fullyQualifiedName"],
            "columns": [
                {"name": "id", "dataType": "BIGINT"},
                {"name": "email", "dataType": "VARCHAR", "dataLength": 255},
                {"name": "updated_at", "dataType": "TIMESTAMP"},
            ],
        },
    )

    # 2. Pub/Sub messaging service + topic (use Kafka serviceType)
    msg_service = put(
        "/v1/services/messagingServices",
        {
            "name": "pubsub-local",
            "serviceType": "Kafka",
            "description": f"Cloud Pub/Sub ({PUBSUB_PROJECT})",
            "connection": {
                "config": {"type": "Kafka", "bootstrapServers": "pubsub-emulator:8085"}
            },
        },
    )
    topic = put(
        "/v1/topics",
        {
            "name": PUBSUB_TOPIC,
            "service": msg_service["fullyQualifiedName"],
            "partitions": 1,
            "description": "Debezium CDC envelope for users",
        },
    )

    # 3. Spark pipeline service + pipeline
    pipe_service = put(
        "/v1/services/pipelineServices",
        {
            "name": "spark-dataproc",
            "serviceType": "CustomPipeline",
            "connection": {
                "config": {
                    "type": "CustomPipeline",
                    "sourcePythonClass": "cdc_pipeline.spark_job",
                }
            },
        },
    )
    pipeline = put(
        "/v1/pipelines",
        {
            "name": "cdc_users_streaming",
            "service": pipe_service["fullyQualifiedName"],
            "description": "Spark Structured Streaming: Pub/Sub -> Iceberg MERGE",
        },
    )

    # 4. Lookup Iceberg table (already ingested)
    iceberg_fqn = f"{CATALOG}.{PROJECT}.{DATABASE}.{TABLE}"
    iceberg = get(f"/v1/tables/name/{iceberg_fqn}")
    if not iceberg:
        sys.exit(f"Iceberg table {iceberg_fqn} not found. Run `make om-ingest` first.")

    # 5. Lineage edges
    edges = [
        (ref(pg_table, "table"), ref(topic, "topic")),
        (ref(topic, "topic"), ref(pipeline, "pipeline")),
        (ref(pipeline, "pipeline"), ref(iceberg, "table")),
    ]
    for upstream, downstream in edges:
        put("/v1/lineage", {"edge": {"fromEntity": upstream, "toEntity": downstream}})

    print(f"Registered lineage: postgres-oltp.app.public.users -> {PUBSUB_TOPIC} -> cdc_users_streaming -> {iceberg_fqn}")


if __name__ == "__main__":
    main()
