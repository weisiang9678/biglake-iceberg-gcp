"""Parse raw Debezium CDC JSON into structured columns."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

USERS_ROW_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("created_at", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)
"""Schema for the before/after record in a Debezium users table event."""

DEBEZIUM_PAYLOAD_SCHEMA = StructType(
    [
        StructField("before", USERS_ROW_SCHEMA, nullable=True),
        StructField("after", USERS_ROW_SCHEMA, nullable=True),
        StructField("op", StringType(), nullable=False),
        StructField("ts_ms", LongType(), nullable=False),
        StructField(
            "source",
            StructType(
                [
                    StructField("table", StringType(), nullable=True),
                    StructField("db", StringType(), nullable=True),
                    StructField("schema", StringType(), nullable=True),
                ]
            ),
            nullable=True,
        ),
    ]
)

DEBEZIUM_ENVELOPE_SCHEMA = StructType(
    [
        StructField("payload", DEBEZIUM_PAYLOAD_SCHEMA, nullable=False),
    ]
)
"""Top-level Debezium CDC envelope schema."""


def parse_cdc_events(*, df: DataFrame) -> DataFrame:
    """Parse raw Debezium JSON ``data`` column into structured CDC columns.

    For deletes (op='d'), fields are taken from ``before``; otherwise from
    ``after``.

    Args:
        df: DataFrame with a ``data`` column containing Debezium JSON strings.

    Returns:
        DataFrame with columns: id, name, email, department, country,
        status, created_at, updated_at, op, ts_ms.
    """
    parsed = df.withColumn(
        "parsed", F.from_json(F.col("data"), DEBEZIUM_ENVELOPE_SCHEMA)
    )

    def _pick(field: str) -> F.Column:
        """Pick from ``before`` on delete, ``after`` otherwise."""
        return (
            F.when(
                F.col("parsed.payload.op") == "d",
                F.col(f"parsed.payload.before.{field}"),
            )
            .otherwise(F.col(f"parsed.payload.after.{field}"))
            .alias(field)
        )

    return parsed.select(
        _pick("id"),
        _pick("name"),
        _pick("email"),
        _pick("department"),
        _pick("country"),
        _pick("status"),
        _pick("created_at"),
        _pick("updated_at"),
        F.col("parsed.payload.op").alias("op"),
        F.col("parsed.payload.ts_ms").alias("ts_ms"),
    )
