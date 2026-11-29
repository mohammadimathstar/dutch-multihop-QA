
from __future__ import annotations

import re
import sqlite3
from collections import Counter
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from pyarrow import fs


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

BUCKET = "dump-download-wikimedia-bucket"
AWS_REGION = "eu-central-1"

WIKIPEDIA_INPUT_PREFIX = (
    "processed/wikipedia/nl/links-20261001/"
)

OUTPUT_PREFIX = (
    "processed/wikidata/nl/candidate-pairs-20261001/"
)

OUTPUT_FILENAME = "candidate-pairs.parquet"

LOCAL_DIR = Path("data/temp/wikidata")
SQLITE_PATH = LOCAL_DIR / "candidate-pairs.sqlite"
LOCAL_OUTPUT_PATH = LOCAL_DIR / OUTPUT_FILENAME

SCAN_BATCH_SIZE = 100_000
SQLITE_BATCH_SIZE = 10_000
OUTPUT_BATCH_SIZE = 100_000

QID_PATTERN = re.compile(r"^Q[1-9]\d*$")


# ---------------------------------------------------------
# Helpers
# ---------------------------------------------------------

def is_valid_qid(value) -> bool:
    """Return True if value is a valid Wikidata QID."""
    return isinstance(value, str) and bool(
        QID_PATTERN.fullmatch(value.strip())
    )


def create_sqlite_database(db_path: Path) -> sqlite3.Connection:
    """
    Create a fresh SQLite database for aggregating
    source-target pairs.

    The table stores one row per unique directed pair.
    mention_count stores the number of Wikipedia hyperlink
    occurrences associated with that pair.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)

    conn.execute("DROP TABLE IF EXISTS candidate_pairs")

    conn.execute("""
        CREATE TABLE candidate_pairs (
            source_qid TEXT NOT NULL,
            target_qid TEXT NOT NULL,
            mention_count INTEGER NOT NULL,
            PRIMARY KEY (source_qid, target_qid)
        )
    """)

    conn.commit()
    return conn


def save_pair_counts(
    conn: sqlite3.Connection,
    pair_counts: Counter,
) -> None:
    """Insert or update aggregated pair counts in SQLite."""
    if not pair_counts:
        return

    rows = [
        (source_qid, target_qid, count)
        for (source_qid, target_qid), count in pair_counts.items()
    ]

    conn.executemany("""
        INSERT INTO candidate_pairs (
            source_qid,
            target_qid,
            mention_count
        )
        VALUES (?, ?, ?)
        ON CONFLICT(source_qid, target_qid)
        DO UPDATE SET
            mention_count =
                mention_count + excluded.mention_count
    """, rows)

    conn.commit()


# ---------------------------------------------------------
# Read Wikipedia Parquet files and extract unique pairs
# ---------------------------------------------------------

def extract_candidate_pairs(
    conn: sqlite3.Connection,
) -> dict:
    """
    Scan Wikipedia Parquet files on S3 and aggregate
    unique source-target QID pairs.

    Each input row represents a hyperlink occurrence.
    Repeated occurrences of the same directed pair
    increase its mention_count.
    """

    print("Connecting to S3...")

    s3_filesystem = fs.S3FileSystem(region=AWS_REGION)

    dataset_path = f"{BUCKET}/{WIKIPEDIA_INPUT_PREFIX}"

    print(f"Reading Parquet dataset: s3://{dataset_path}")

    dataset = ds.dataset(
        dataset_path,
        filesystem=s3_filesystem,
        format="parquet",
    )

    required_columns = {"source_qid", "target_qid"}
    available_columns = set(dataset.schema.names)

    missing_columns = required_columns - available_columns

    if missing_columns:
        raise ValueError(
            f"Missing required Parquet columns: {missing_columns}. "
            f"Available columns: {dataset.schema.names}"
        )

    scanner = dataset.scanner(
        columns=["source_qid", "target_qid"],
        batch_size=SCAN_BATCH_SIZE,
        use_threads=True,
    )

    stats = {
        "total_rows": 0,
        "valid_pair_mentions": 0,
        "missing_source_qid": 0,
        "missing_target_qid": 0,
        "missing_both_qids": 0,
        "invalid_source_qid": 0,
        "invalid_target_qid": 0,
        "unique_pairs": 0,
    }

    pair_counts = Counter()

    print("Scanning Wikipedia candidates...")

    for batch_number, batch in enumerate(scanner.to_batches(), start=1):

        source_values = batch.column("source_qid").to_pylist()
        target_values = batch.column("target_qid").to_pylist()

        for source_qid, target_qid in zip(
            source_values,
            target_values,
        ):
            stats["total_rows"] += 1

            source_valid = is_valid_qid(source_qid)
            target_valid = is_valid_qid(target_qid)

            if not source_valid:
                if source_qid is None or (
                    isinstance(source_qid, str)
                    and not source_qid.strip()
                ):
                    stats["missing_source_qid"] += 1
                else:
                    stats["invalid_source_qid"] += 1

            if not target_valid:
                if target_qid is None or (
                    isinstance(target_qid, str)
                    and not target_qid.strip()
                ):
                    stats["missing_target_qid"] += 1
                else:
                    stats["invalid_target_qid"] += 1

            if not source_valid and not target_valid:
                stats["missing_both_qids"] += 1
                continue

            if not source_valid or not target_valid:
                continue

            source_qid = source_qid.strip()
            target_qid = target_qid.strip()

            pair_counts[(source_qid, target_qid)] += 1
            stats["valid_pair_mentions"] += 1

        # Periodically save aggregated counts to SQLite.
        if len(pair_counts) >= SQLITE_BATCH_SIZE:
            save_pair_counts(conn, pair_counts)
            pair_counts.clear()

        if batch_number % 10 == 0:
            print(
                f"Processed {stats['total_rows']:,} "
                "Wikipedia hyperlink records..."
            )

    # Save the remaining pairs.
    save_pair_counts(conn, pair_counts)

    stats["unique_pairs"] = conn.execute(
        "SELECT COUNT(*) FROM candidate_pairs"
    ).fetchone()[0]

    return stats


# ---------------------------------------------------------
# Export unique pairs from SQLite to Parquet
# ---------------------------------------------------------

def export_pairs_to_parquet(
    conn: sqlite3.Connection,
    output_path: Path,
) -> int:
    """
    Export aggregated unique pairs from SQLite to Parquet.
    Uses batches to avoid loading all pairs into RAM.
    """

    output_path.parent.mkdir(parents=True, exist_ok=True)

    schema = pa.schema([
        ("source_qid", pa.string()),
        ("target_qid", pa.string()),
        ("mention_count", pa.int64()),
    ])

    cursor = conn.execute("""
        SELECT
            source_qid,
            target_qid,
            mention_count
        FROM candidate_pairs
        ORDER BY source_qid, target_qid
    """)

    total_written = 0

    with pq.ParquetWriter(
        output_path,
        schema=schema,
        compression="zstd",
    ) as writer:

        while True:
            rows = cursor.fetchmany(OUTPUT_BATCH_SIZE)

            if not rows:
                break

            table = pa.Table.from_pylist(
                [
                    {
                        "source_qid": row[0],
                        "target_qid": row[1],
                        "mention_count": row[2],
                    }
                    for row in rows
                ],
                schema=schema,
            )

            writer.write_table(table)
            total_written += len(rows)

    return total_written


# ---------------------------------------------------------
# Upload output to S3
# ---------------------------------------------------------

def upload_output_to_s3(
    local_path: Path,
) -> str:

    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION,
    )

    output_key = OUTPUT_PREFIX + OUTPUT_FILENAME

    print(f"Uploading to s3://{BUCKET}/{output_key}")

    s3.upload_file(
        str(local_path),
        BUCKET,
        output_key,
    )

    return output_key


# ---------------------------------------------------------
# Main
# ---------------------------------------------------------

def main():

    print("=" * 60)
    print("WIKIDATA CANDIDATE PAIR EXTRACTION")
    print("=" * 60)

    conn = create_sqlite_database(SQLITE_PATH)

    try:
        stats = extract_candidate_pairs(conn)

        print("\nExtraction statistics")
        print("-" * 60)

        for key, value in stats.items():
            print(f"{key:30}: {value:,}")

        print("\nExporting unique pairs to Parquet...")

        written = export_pairs_to_parquet(
            conn,
            LOCAL_OUTPUT_PATH,
        )

        print(f"Unique pairs written: {written:,}")

        # Verify the local Parquet output.
        parquet_file = pq.ParquetFile(LOCAL_OUTPUT_PATH)

        if parquet_file.metadata.num_rows != written:
            raise RuntimeError(
                "Parquet verification failed: row count mismatch."
            )

        print("Local Parquet verification successful.")

        output_key = upload_output_to_s3(LOCAL_OUTPUT_PATH)

        print("\nFinished successfully.")
        print(f"S3 output: s3://{BUCKET}/{output_key}")

        print(f"Local SQLite database: {SQLITE_PATH}")
        print(f"Local Parquet file: {LOCAL_OUTPUT_PATH}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
