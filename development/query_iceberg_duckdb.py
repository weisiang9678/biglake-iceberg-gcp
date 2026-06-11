"""Query Iceberg tables via DuckDB + PyIceberg + BigLake Metastore REST catalog.

Uses PyIceberg to connect to BigLake Metastore (handles GCP auth natively),
then converts Iceberg scans to Arrow tables for DuckDB to query.
Bypasses both Spark and BigQuery entirely.

Usage:
    source ~/.zshrc
    uv run python development/query_iceberg_duckdb.py
"""

import logging
import os

import duckdb
from cdc_pipeline.settings.core import IcebergSettings
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from pyiceberg.catalog import load_catalog

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")


def _get_access_token(keyfile: str) -> str:
    """Obtain a GCP access token from a service account JSON key file."""
    credentials = service_account.Credentials.from_service_account_file(
        keyfile,
        scopes=["https://www.googleapis.com/auth/cloud-platform"],
    )
    credentials.refresh(Request())
    return credentials.token


def main() -> None:
    """Connect to BigLake via PyIceberg, query with DuckDB."""
    iceberg = IcebergSettings()

    if not iceberg.service_account_json_keyfile:
        msg = "ICEBERG_SERVICE_ACCOUNT_JSON_KEYFILE must be set."
        raise ValueError(msg)

    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = iceberg.service_account_json_keyfile

    logging.info("Obtaining GCP access token...")
    access_token = _get_access_token(iceberg.service_account_json_keyfile)

    logging.info("Connecting to BigLake Metastore REST catalog via PyIceberg...")
    catalog = load_catalog(
        "biglake",
        type="rest",
        uri=iceberg.biglake_endpoint,
        warehouse=iceberg.warehouse,
        token=access_token,
        **{
            "header.x-goog-user-project": iceberg.gcp_project_id,
            "gcs.project-id": iceberg.gcp_project_id,
            "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        },
    )

    # List namespaces and tables
    logging.info("=== Namespaces in catalog ===")
    namespaces = catalog.list_namespaces()
    for ns in namespaces:
        print(f"  {'.'.join(ns)}")
    print()

    logging.info(f"=== Tables in {iceberg.database_name} ===")
    tables = catalog.list_tables(iceberg.database_name)
    for tbl in tables:
        print(f"  {'.'.join(tbl)}")
    print()

    con = duckdb.connect()

    # Query each table
    for table_name in [iceberg.table_name, "users_bulk"]:
        table_id = (iceberg.database_name, table_name)
        try:
            table = catalog.load_table(table_id)
        except Exception:
            logging.info(f"Table {table_id} not found, skipping.")
            continue

        fqn = f"{iceberg.database_name}.{table_name}"
        logging.info(f"=== Scanning {fqn} ===")
        logging.info(f"Schema: {table.schema()}")

        # Scan to Arrow and register with DuckDB
        arrow_table = table.scan().to_arrow()
        con.register(f"tbl_{table_name}", arrow_table)

        # Row count
        count = con.execute(f"SELECT COUNT(*) AS cnt FROM tbl_{table_name}").fetchone()
        print(f"Total rows: {count[0]}")
        print()

        # Sample rows
        logging.info(f"=== Sample rows: {fqn} ===")
        sample = con.execute(f"SELECT * FROM tbl_{table_name} LIMIT 10").fetchdf()
        print(sample.to_string(index=False))
        print()

        # Department × country aggregation
        logging.info(f"=== Department × country counts: {fqn} ===")
        agg = con.execute(f"""
            SELECT department, country, COUNT(*) AS user_count
            FROM tbl_{table_name}
            WHERE department IS NOT NULL
            GROUP BY department, country
            ORDER BY user_count DESC
            LIMIT 20
        """).fetchdf()
        print(agg.to_string(index=False))
        print()

        # Status distribution
        logging.info(f"=== Status distribution: {fqn} ===")
        status = con.execute(f"""
            SELECT status, COUNT(*) AS cnt,
                   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct
            FROM tbl_{table_name}
            GROUP BY status
            ORDER BY cnt DESC
        """).fetchdf()
        print(status.to_string(index=False))
        print()

    con.close()
    logging.info("Done.")


if __name__ == "__main__":
    main()
