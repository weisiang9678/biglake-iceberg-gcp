"""Unit tests for cdc_pipeline.cdc_parser.core."""

import json

from cdc_pipeline.cdc_parser.core import parse_cdc_events
from pyspark.sql import SparkSession


def _make_debezium_json(
    *,
    op: str,
    user_id: int = 1,
    name: str = "Alice",
    email: str = "alice@example.com",
    department: str = "Engineering",
    country: str = "MY",
    status: str = "active",
) -> str:
    """Build a Debezium CDC envelope JSON string for testing."""
    row_fields = {
        "id": user_id,
        "name": name,
        "email": email,
        "department": department,
        "country": country,
        "status": status,
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    after = row_fields if op != "d" else None
    before = (
        {**row_fields, "email": f"old_{email}", "updated_at": "2025-12-31T00:00:00Z"}
        if op in ("u", "d")
        else None
    )
    return json.dumps(
        {
            "payload": {
                "before": before,
                "after": after,
                "op": op,
                "ts_ms": 1700000000000,
                "source": {"table": "users", "db": "app_db", "schema": "public"},
            }
        }
    )


class TestParseCdcEvents:
    """Tests for parse_cdc_events."""

    def test_parse_create_event(self, spark_session: SparkSession) -> None:
        """Create (op='c') should extract fields from 'after'."""
        data = [
            (_make_debezium_json(op="c", user_id=1, name="Alice", email="a@test.com"),)
        ]
        df = spark_session.createDataFrame(data, ["data"])

        result = parse_cdc_events(df=df)
        row = result.collect()[0]

        assert row["id"] == 1
        assert row["name"] == "Alice"
        assert row["email"] == "a@test.com"
        assert row["department"] == "Engineering"
        assert row["country"] == "MY"
        assert row["status"] == "active"
        assert row["op"] == "c"

    def test_parse_update_event(self, spark_session: SparkSession) -> None:
        """Update (op='u') should extract fields from 'after'."""
        data = [
            (
                _make_debezium_json(
                    op="u",
                    user_id=2,
                    name="Bob",
                    email="b@test.com",
                    department="Sales",
                    country="SG",
                ),
            )
        ]
        df = spark_session.createDataFrame(data, ["data"])

        result = parse_cdc_events(df=df)
        row = result.collect()[0]

        assert row["id"] == 2
        assert row["name"] == "Bob"
        assert row["email"] == "b@test.com"
        assert row["department"] == "Sales"
        assert row["country"] == "SG"
        assert row["op"] == "u"

    def test_parse_delete_event(self, spark_session: SparkSession) -> None:
        """Delete (op='d') should extract fields from 'before'."""
        data = [
            (_make_debezium_json(op="d", user_id=3, name="Carol", email="c@test.com"),)
        ]
        df = spark_session.createDataFrame(data, ["data"])

        result = parse_cdc_events(df=df)
        row = result.collect()[0]

        assert row["id"] == 3
        assert row["name"] == "Carol"
        assert row["email"] == "old_c@test.com"
        assert row["department"] == "Engineering"
        assert row["op"] == "d"

    def test_output_columns(self, spark_session: SparkSession) -> None:
        """Parsed DataFrame should have the expected columns."""
        data = [(_make_debezium_json(op="c"),)]
        df = spark_session.createDataFrame(data, ["data"])

        result = parse_cdc_events(df=df)

        assert set(result.columns) == {
            "id",
            "name",
            "email",
            "department",
            "country",
            "status",
            "created_at",
            "updated_at",
            "op",
            "ts_ms",
        }

    def test_multiple_events(self, spark_session: SparkSession) -> None:
        """Should handle a batch of mixed CDC operations."""
        data = [
            (_make_debezium_json(op="c", user_id=1),),
            (_make_debezium_json(op="u", user_id=2),),
            (_make_debezium_json(op="d", user_id=3),),
        ]
        df = spark_session.createDataFrame(data, ["data"])

        result = parse_cdc_events(df=df)

        assert result.count() == 3
        ops = {row["op"] for row in result.collect()}
        assert ops == {"c", "u", "d"}
