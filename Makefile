.PHONY: up down logs init-pubsub publish-test test om-up om-down om-ingest om-lineage om-quality

OM_COMPOSE := docker compose -f development/openmetadata/docker-compose.yml
OM_EXEC := $(OM_COMPOSE) exec -T \
	-e OM_HOST -e OM_JWT_TOKEN \
	-e ICEBERG_CATALOG_NAME -e ICEBERG_GCP_PROJECT_ID \
	-e ICEBERG_DATABASE_NAME -e ICEBERG_TABLE_NAME \
	-e GOOGLE_APPLICATION_CREDENTIALS=/opt/om/gcp-sa.json \
	om-ingestion
OM_WORKFLOW := $(OM_EXEC) metadata

up:
	docker-compose up -d

down:
	docker-compose down

logs:
	docker-compose logs -f

init-pubsub:
	PUBSUB_EMULATOR_HOST=localhost:8085 PUBSUB_PROJECT_ID=local-project \
	PUBSUB_TOPIC_ID=cdc-events PUBSUB_SUBSCRIPTION_ID=cdc-events-sub \
	uv run python development/pubsub_init.py

publish-test:
	PUBSUB_EMULATOR_HOST=localhost:8085 PUBSUB_PROJECT_ID=local-project \
	uv run python development/publish_test_messages.py

test:
	uv run pytest -m "not integration"

test-integration:
	uv run pytest -m integration

generate-csv:
	uv run python development/generate_large_csv.py

bulk-insert-csv:
	set -a && source .env.local && set +a && \
	uv run python -c "from cdc_pipeline.csv_bulk_loader.core import run; run()"

# -------- OpenMetadata (local POC) --------

om-up:
	$(OM_COMPOSE) up -d

om-down:
	$(OM_COMPOSE) down

om-ingest:
	set -a && source .env.local && set +a && \
	$(OM_WORKFLOW) ingest -c /opt/om/workflows/iceberg_rest.yaml

om-profile:
	set -a && source .env.local && set +a && \
	$(OM_WORKFLOW) profile -c /opt/om/workflows/profiler.yaml

om-quality:
	set -a && source .env.local && set +a && \
	$(OM_WORKFLOW) test -c /opt/om/workflows/data_quality.yaml

om-lineage:
	set -a && source .env.local && set +a && \
	$(OM_EXEC) python /opt/om/lineage/cdc_lineage.py
