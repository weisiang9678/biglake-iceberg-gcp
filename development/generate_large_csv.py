"""Generate a ~20 GB CSV file for Spark bulk-insert testing.

Uses numpy for vectorised random selection and streams rows to disk in
chunks so that memory usage stays bounded (~200 MB peak).

Usage:
    uv run python development/generate_large_csv.py
"""

import csv
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOTAL_ROWS: int = 140_000_000  # ~20 GB at ~150 bytes per row
CHUNK_SIZE: int = 500_000
OUTPUT_DIR: str = "development/data"
OUTPUT_FILENAME: str = "users_bulk_20gb.csv"

COLUMNS: list[str] = [
    "id",
    "name",
    "email",
    "department",
    "country",
    "status",
    "created_at",
    "updated_at",
]

# ---------------------------------------------------------------------------
# Domain values (consistent with development/load_bulk_data.py)
# ---------------------------------------------------------------------------
FIRST_NAMES = [
    "Alice", "Bob", "Carol", "Dave", "Eve", "Frank", "Grace", "Hank",
    "Ivy", "Jack", "Karen", "Leo", "Mona", "Nick", "Olivia", "Paul",
    "Quinn", "Rita", "Sam", "Tina", "Uma", "Vic", "Wendy", "Xander",
    "Yara", "Zane", "Aisha", "Bao", "Chitra", "Diego", "Emi", "Farah",
    "Gita", "Hassan", "Indra", "Jun", "Kamal", "Lina", "Ming", "Nadia",
    "Omar", "Priya", "Ravi", "Siti", "Tariq", "Usha", "Vijay", "Wei",
]

LAST_NAMES = [
    "Smith", "Jones", "Brown", "Davis", "Wilson", "Taylor", "Clark",
    "Lee", "Wang", "Kim", "Singh", "Patel", "Chen", "Ahmad", "Ali",
    "Tan", "Lim", "Ng", "Rahman", "Hassan", "Kumar", "Sharma", "Gupta",
    "Park", "Choi", "Yamamoto", "Sato", "Garcia", "Martinez", "Lopez",
    "Gonzalez", "Hernandez", "Muller", "Schmidt", "Fischer", "Weber",
]

DEPARTMENTS = [
    "Engineering", "Sales", "Marketing", "Finance", "HR",
    "Operations", "Legal", "Product", "Design", "Data",
]

COUNTRIES = ["MY", "SG", "US", "IN", "AU", "JP", "DE", "GB", "ID", "TH"]

# 80 % active bias (matches load_bulk_data.py)
STATUSES = ["active", "active", "active", "active", "inactive", "suspended"]


def generate_chunk(
    start_id: int, chunk_size: int, rng: np.random.Generator
) -> list[list[str]]:
    """Return *chunk_size* CSV rows as nested lists using vectorised numpy."""
    ids = np.arange(start_id, start_id + chunk_size)

    firsts = rng.choice(FIRST_NAMES, size=chunk_size)
    lasts = rng.choice(LAST_NAMES, size=chunk_size)
    depts = rng.choice(DEPARTMENTS, size=chunk_size)
    countries = rng.choice(COUNTRIES, size=chunk_size)
    statuses = rng.choice(STATUSES, size=chunk_size)

    now = datetime.now(tz=timezone.utc).isoformat()

    rows: list[list[str]] = []
    for i in range(chunk_size):
        first = firsts[i]
        last = lasts[i]
        uid = ids[i]
        rows.append([
            str(uid),
            f"{first} {last}",
            f"{first.lower()}.{last.lower()}{uid}@example.com",
            depts[i],
            countries[i],
            statuses[i],
            now,
            now,
        ])
    return rows


def main() -> None:
    """Generate the full CSV file in streaming chunks."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    output_path = Path(OUTPUT_DIR) / OUTPUT_FILENAME
    output_path.parent.mkdir(parents=True, exist_ok=True)

    total_chunks = (TOTAL_ROWS + CHUNK_SIZE - 1) // CHUNK_SIZE
    rng = np.random.default_rng(seed=42)

    logging.info(
        f"Generating {TOTAL_ROWS:,} rows in {total_chunks} chunks of "
        f"{CHUNK_SIZE:,} → {output_path}"
    )

    # Check available disk space (need ~25 GB for safety)
    stat = os.statvfs(str(output_path.parent))
    free_gb = (stat.f_bavail * stat.f_frsize) / (1024**3)
    if free_gb < 25:
        logging.warning(
            f"Only {free_gb:.1f} GB free — you may need ~25 GB. Continuing anyway..."
        )

    start_time = time.time()

    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)

        for chunk_idx in range(total_chunks):
            chunk_start_id = 1 + chunk_idx * CHUNK_SIZE
            actual_size = min(CHUNK_SIZE, TOTAL_ROWS - (chunk_idx * CHUNK_SIZE))
            rows = generate_chunk(chunk_start_id, actual_size, rng)
            writer.writerows(rows)

            elapsed = time.time() - start_time
            rows_done = chunk_start_id + actual_size - 1
            pct = rows_done / TOTAL_ROWS * 100
            rate = rows_done / elapsed
            eta = (TOTAL_ROWS - rows_done) / rate if rate > 0 else 0

            if (chunk_idx + 1) % 5 == 0 or chunk_idx == total_chunks - 1:
                logging.info(
                    f"Chunk {chunk_idx + 1}/{total_chunks} | "
                    f"{rows_done:,}/{TOTAL_ROWS:,} rows ({pct:.1f}%) | "
                    f"{rate:,.0f} rows/s | "
                    f"ETA {eta / 60:.1f} min"
                )

    file_size_gb = output_path.stat().st_size / (1024**3)
    total_elapsed = time.time() - start_time

    logging.info(
        f"Done! {TOTAL_ROWS:,} rows | "
        f"{file_size_gb:.2f} GB | "
        f"{total_elapsed / 60:.1f} min"
    )


if __name__ == "__main__":
    main()
