"""Tests for the csv_bulk_loader base — focused on the clean_and_validate step."""

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from cdc_pipeline.csv_bulk_loader.core import (
    USERS_SCHEMA,
    clean_and_validate,
    compute_driver_memory,
    compute_partitions,
    read_csv,
)

# Schema with nullable id — needed to test null-id filtering, since PySpark
# rejects None for non-nullable fields at DataFrame creation time.
_NULLABLE_SCHEMA = StructType([
    StructField("id", IntegerType(), nullable=True),
    StructField("name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("department", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("created_at", StringType(), nullable=True),
    StructField("updated_at", StringType(), nullable=True),
])


def _make_raw_df(spark_session: SparkSession):
    """Create a small DataFrame with edge cases for testing."""
    rows = [
        (1, "Alice Smith", "alice@example.com", "Engineering", "MY", "active", "2025-01-01T00:00:00", "2025-01-01T00:00:00"),
        (2, " Bob Lee ", " bob@example.com ", " Sales ", "SG", "inactive", "2025-01-01T00:00:00", "2025-01-01T00:00:00"),
        (3, "Carol Chen", "carol@example.com", "Marketing", "US", "INVALID", "2025-01-01T00:00:00", "2025-01-01T00:00:00"),
        (4, "Dave Wang", "dave@example.com", "Finance", "xyz", "active", "2025-01-01T00:00:00", "2025-01-01T00:00:00"),
        (1, "Alice Duplicate", "alice2@example.com", "HR", "MY", "active", "2025-02-01T00:00:00", "2025-02-01T00:00:00"),
        (None, "No Id", "noid@example.com", "Data", "JP", "suspended", "2025-01-01T00:00:00", "2025-01-01T00:00:00"),
    ]
    return spark_session.createDataFrame(rows, schema=_NULLABLE_SCHEMA)


class TestCleanAndValidate:
    """Tests for the clean_and_validate DAG step."""

    def test_drops_null_id(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        ids = [row.id for row in result.collect()]
        assert None not in ids

    def test_drops_invalid_status(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        statuses = {row.status for row in result.collect()}
        assert "INVALID" not in statuses

    def test_drops_invalid_country(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        countries = {row.country for row in result.collect()}
        assert "xyz" not in countries

    def test_deduplicates_by_id(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        ids = [row.id for row in result.collect()]
        assert len(ids) == len(set(ids))

    def test_trims_whitespace(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        bob = [row for row in result.collect() if row.id == 2]
        assert len(bob) == 1
        assert bob[0].name == "Bob Lee"
        assert bob[0].email == "bob@example.com"
        assert bob[0].department == "Sales"

    def test_valid_rows_retained(self, spark_session):
        df = _make_raw_df(spark_session)
        result = clean_and_validate(df)
        # Row 1 (Alice), Row 2 (Bob) should survive; Row 3 (bad status),
        # Row 4 (bad country), Row 5 (dup id=1), Row 6 (null id) should drop
        assert result.count() == 2


class TestDynamicSizing:
    """Tests for compute_partitions and compute_driver_memory."""

    def test_small_file_gets_min_partitions(self):
        # 100 MB → should get MIN_PARTITIONS (4)
        assert compute_partitions(100 * 1024 * 1024) == 4

    def test_1gb_file(self):
        # 1 GB → ceil(1024 / 128) = 8 partitions
        assert compute_partitions(1 * 1024**3) == 8

    def test_20gb_file(self):
        # 20 GB → ceil(20480 / 128) = 160 partitions
        assert compute_partitions(20 * 1024**3) == 160

    def test_small_file_gets_min_memory(self):
        # 10 MB → 1024 + 0.0098*100 = 1024.98 → int = 1024 → hits floor
        assert compute_driver_memory(10 * 1024 * 1024) == "1024m"

    def test_20gb_file_memory(self):
        # 20 GB → 1024 + 20*100 = 3024 MB
        assert compute_driver_memory(20 * 1024**3) == "3024m"

    def test_memory_caps_at_8g(self):
        # 100 GB → would be 1024 + 100*100 = 11024, capped at 8192
        assert compute_driver_memory(100 * 1024**3) == "8192m"


class TestReadCsv:
    """Tests for the read_csv DAG step."""

    def test_read_csv_with_header(self, spark_session: SparkSession, tmp_path):
        csv_path = str(tmp_path / "test.csv")
        with open(csv_path, "w") as f:
            f.write("id,name,email,department,country,status,created_at,updated_at\n")
            f.write("1,Alice,alice@ex.com,Eng,MY,active,2025-01-01,2025-01-01\n")
            f.write("2,Bob,bob@ex.com,Sales,SG,inactive,2025-01-01,2025-01-01\n")

        df = read_csv(spark_session, csv_path)
        assert df.count() == 2
        assert df.columns == [
            "id", "name", "email", "department", "country",
            "status", "created_at", "updated_at",
        ]
        # CSV reader makes all fields nullable regardless of schema spec,
        # so compare column names and types only.
        for actual, expected in zip(df.schema.fields, USERS_SCHEMA.fields):
            assert actual.name == expected.name
            assert actual.dataType == expected.dataType
