"""Unit tests for cdc_pipeline.iceberg_writer.core."""

from unittest.mock import MagicMock

from cdc_pipeline.iceberg_writer.core import ensure_iceberg_table, write_cdc_batch_merge
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType


class TestEnsureIcebergTable:
    """Tests for ensure_iceberg_table."""

    def _mock_spark_with_schema(self, existing_columns: list[str]) -> MagicMock:
        """Create a mock SparkSession whose .table().schema returns given columns."""
        mock_spark = MagicMock(spec=SparkSession)
        fields = [StructField(c, StringType()) for c in existing_columns]
        mock_spark.table.return_value.schema = StructType(fields)
        return mock_spark

    def test_creates_namespace_and_table(self) -> None:
        """Should execute CREATE NAMESPACE and CREATE TABLE IF NOT EXISTS."""
        mock_spark = self._mock_spark_with_schema(
            [
                "id",
                "name",
                "email",
                "department",
                "country",
                "status",
                "created_at",
                "updated_at",
            ]
        )

        ensure_iceberg_table(
            spark=mock_spark,
            catalog_name="cat",
            database_name="db",
            table_name="tbl",
            gcs_bucket="gs://test-bucket",
        )

        sql_calls = [c.args[0].strip() for c in mock_spark.sql.call_args_list]
        assert "CREATE NAMESPACE IF NOT EXISTS cat.db" in sql_calls[0]
        assert "gs://test-bucket/db" in sql_calls[0]
        assert "CREATE TABLE IF NOT EXISTS cat.db.tbl" in sql_calls[1]
        assert "USING iceberg" in sql_calls[1]

    def test_evolves_schema_for_missing_columns(self) -> None:
        """Should ADD COLUMNS for columns not yet in the table."""
        mock_spark = self._mock_spark_with_schema(
            ["id", "name", "email", "updated_at"]  # old schema, missing 4 columns
        )

        ensure_iceberg_table(
            spark=mock_spark,
            catalog_name="cat",
            database_name="db",
            table_name="tbl",
            gcs_bucket="gs://test-bucket",
        )

        sql_calls = [c.args[0].strip() for c in mock_spark.sql.call_args_list]
        add_col_calls = [s for s in sql_calls if "ADD COLUMNS" in s]
        assert len(add_col_calls) == 4
        added_cols = " ".join(add_col_calls)
        assert "department" in added_cols
        assert "country" in added_cols
        assert "status" in added_cols
        assert "created_at" in added_cols

    def test_skips_add_columns_when_all_exist(self) -> None:
        """Should not run ADD COLUMNS when schema is already up to date."""
        mock_spark = self._mock_spark_with_schema(
            [
                "id",
                "name",
                "email",
                "department",
                "country",
                "status",
                "created_at",
                "updated_at",
            ]
        )

        ensure_iceberg_table(
            spark=mock_spark,
            catalog_name="cat",
            database_name="db",
            table_name="tbl",
            gcs_bucket="gs://test-bucket",
        )

        sql_calls = [c.args[0].strip() for c in mock_spark.sql.call_args_list]
        add_col_calls = [s for s in sql_calls if "ADD COLUMNS" in s]
        assert len(add_col_calls) == 0

    def test_adds_partition_and_sort_order(self) -> None:
        """Should add bucket partition and write sort order."""
        mock_spark = self._mock_spark_with_schema(
            [
                "id",
                "name",
                "email",
                "department",
                "country",
                "status",
                "created_at",
                "updated_at",
            ]
        )

        ensure_iceberg_table(
            spark=mock_spark,
            catalog_name="cat",
            database_name="db",
            table_name="tbl",
            gcs_bucket="gs://test-bucket",
        )

        sql_calls = [c.args[0].strip() for c in mock_spark.sql.call_args_list]
        assert any(
            "ADD PARTITION FIELD truncate(7, created_at)" in s for s in sql_calls
        )
        assert any("WRITE ORDERED BY department, country" in s for s in sql_calls)


class TestWriteCdcBatchMerge:
    """Tests for write_cdc_batch_merge."""

    def test_deduplicates_and_executes_merge(self, spark_session: SparkSession) -> None:
        """Should deduplicate by id, register a temp view, and run MERGE INTO."""
        mock_spark = MagicMock(spec=SparkSession)

        # Build a real DataFrame so Window.partitionBy works with the active SparkContext.
        data = [
            (
                1,
                "Alice",
                "a@test.com",
                "Engineering",
                "MY",
                "active",
                "2026-01-01",
                "2026-01-01",
                "c",
                1000,
            ),
            (
                1,
                "Alice",
                "a2@test.com",
                "Engineering",
                "MY",
                "active",
                "2026-01-01",
                "2026-01-02",
                "u",
                2000,
            ),
        ]
        cols = [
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
        ]
        df = spark_session.createDataFrame(data, cols)

        write_cdc_batch_merge(
            df=df,
            spark=mock_spark,
            catalog_name="cat",
            database_name="db",
            table_name="tbl",
        )

        sql_call = mock_spark.sql.call_args.args[0]
        assert "MERGE INTO cat.db.tbl AS target" in sql_call
        assert "WHEN MATCHED AND source.op = 'd' THEN DELETE" in sql_call
        assert "source.department" in sql_call
        assert "source.country" in sql_call
        assert "WHEN NOT MATCHED" in sql_call
