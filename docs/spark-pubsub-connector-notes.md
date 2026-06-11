# Spark + Cloud Pub/Sub Connector Research

## Summary

There is **no official open-source Spark Structured Streaming connector for standard Google Cloud Pub/Sub**. The only official Google connector targets Pub/Sub Lite, which is deprecated (shutdown: 2026-03-18). The Databricks Runtime includes a proprietary `"pubsub"` format, but it is not available outside Databricks.

## Official Connectors (Not Suitable)

### Pub/Sub Lite Spark Connector (Deprecated)

- **Maven**: `com.google.cloud:pubsublite-spark-sql-streaming:1.0.0`
- **Format**: `spark.readStream.format("pubsublite")`
- **Status**: Pub/Sub Lite deprecated Sep 2024, shutdown Mar 2026. Not usable for new projects.

### Apache Bahir Spark Streaming Pub/Sub (Legacy)

- **Maven**: `org.apache.bahir:spark-streaming-pubsub_2.11:2.4.0`
- **Type**: DStream-based (not Structured Streaming). Uses `PubsubUtils.createStream()`.
- **Status**: Outdated, tied to Spark 2.x / Scala 2.11.

### Databricks Built-in (Proprietary)

- **Format**: `spark.readStream.format("pubsub")`
- **Schema**: `messageId` (String), `payload` (Array[Byte]), `attributes` (String), `publishTimestampInMillis` (Long)
- **Status**: Databricks Runtime 13.3+ only. Not available on Dataproc.

## Emulator Compatibility

None of the above connectors respect `PUBSUB_EMULATOR_HOST`. The Pub/Sub Lite connector uses gRPC endpoints hardcoded to the Lite service. The Bahir connector uses gRPC but does not read the emulator env var.

The **google-cloud-pubsub Python client** (`google.cloud.pubsub_v1`) **does** respect `PUBSUB_EMULATOR_HOST` out of the box.

## Recommended Approach: Python Client + foreachBatch

Since no native Spark data source exists for standard Pub/Sub on Dataproc, we use a **pull-based approach** with the `google-cloud-pubsub` Python client:

```python
from google.cloud import pubsub_v1
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# 1. Pull messages from Pub/Sub using the Python client
subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(project_id, subscription_id)

# 2. Create a streaming-like micro-batch loop:
#    - Pull N messages
#    - Convert to Spark DataFrame
#    - Process with Spark (parse CDC JSON, apply to Iceberg)
#    - Ack messages on success
```

### Alternative: Rate Source + foreachBatch (for local dev)

For local development/testing, use Spark's built-in `rate` source as a trigger, and fetch from Pub/Sub in `foreachBatch`:

```python
df = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
query = df.writeStream.foreachBatch(process_pubsub_batch).start()
```

### Alternative: Custom Spark V2 Source

Build a custom `DataSourceV2` in Java/Scala that wraps the Pub/Sub gRPC client. This is more complex but gives native Spark integration. See: [Building a Custom Connector](https://medium.com/@kumbharketan32/building-a-custom-apache-spark-connector-for-google-cloud-pub-sub-2b8501479f17)

## DataFrame Schema (Our Implementation)

After pulling and parsing Debezium CDC JSON messages, the DataFrame will have:

| Column | Type | Description |
|--------|------|-------------|
| `message_id` | StringType | Pub/Sub message ID |
| `data` | StringType | Raw JSON payload (Debezium CDC envelope) |
| `publish_time` | TimestampType | When the message was published |
| `attributes` | MapType(String, String) | Pub/Sub message attributes |

## Required Spark Configuration

```python
# No special Spark packages needed — we use the Python client directly.
# The google-cloud-pubsub package is a pip dependency, not a Spark/Maven JAR.
spark.conf.set("spark.sql.shuffle.partitions", "4")  # tune for local dev
```

## Sources

- [Pub/Sub Lite Spark Connector (GitHub)](https://github.com/googleapis/java-pubsublite-spark)
- [Apache Bahir Spark Streaming Pub/Sub](https://bahir.apache.org/docs/spark/current/spark-streaming-pubsub/)
- [Databricks Pub/Sub Connector](https://docs.databricks.com/gcp/en/connect/streaming/pub-sub.html)
- [CDC with Dataproc + Pub/Sub (Codelab)](https://codelabs.developers.google.com/cdc-using-dataproc-cloud-pubsub)
- [Pub/Sub and Dataproc Structured Streaming](https://medium.com/@kolban1/pubsub-and-dataproc-structured-streaming-3e84e38049fe)
- [Custom Spark Connector for Pub/Sub](https://medium.com/@kumbharketan32/building-a-custom-apache-spark-connector-for-google-cloud-pub-sub-2b8501479f17)
