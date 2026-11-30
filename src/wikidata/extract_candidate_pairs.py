
import os
import re
import sqlite3
import logging
from pathlib import Path
from collections import Counter

import boto3
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pyarrow.fs as pafs


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET = "dump-download-wikimedia-bucket"
AWS_REGION = "eu-central-1"

# Input: existing Wikipedia hyperlink extraction
INPUT_PREFIX = "processed/wikipedia/nl/links-20261001-v2/"

# Output: new Wikidata candidate datasets
OUTPUT_PREFIX = (
    "processed/wikidata/nl/"
    "wikipedia-candidates-20261001/"
)

CANDIDATE_PREFIX = OUTPUT_PREFIX + "candidate-pairs/"
EVIDENCE_PREFIX = OUTPUT_PREFIX + "evidence/"

# Local temporary storage
LOCAL_DIR = Path("data/temp/wikidata")
SQLITE_PATH = LOCAL_DIR / "candidate-pairs.sqlite"
TEMP_DIR = LOCAL_DIR / "temp"

# Processing
BATCH_SIZE = 200_000
PAIR_EXPORT_BATCH_SIZE = 100_000

# QID validation
QID_PATTERN = r"^Q[1-9][0-9]*$"

# Set True to delete existing output files before starting.
# This does NOT delete the input Wikipedia files.
OVERWRITE_OUTPUT = False


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# AWS CLIENTS
# ============================================================

s3_client = boto3.client(
    "s3",
    region_name=AWS_REGION,
)

s3_filesystem = pafs.S3FileSystem(
    region=AWS_REGION,
)


# ============================================================
# S3 UTILITIES
# ============================================================

def list_parquet_files(prefix):
    """
    Return all Parquet files under an S3 prefix.
    Other files, such as checkpoint JSON files, are ignored.
    """

    paginator = s3_client.get_paginator("list_objects_v2")

    files = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if key.endswith(".parquet"):
                files.append(key)

    files.sort()

    return files


def delete_s3_prefix(prefix):
    """
    Delete all objects under a specified output prefix.
    Only used when OVERWRITE_OUTPUT=True.
    """

    paginator = s3_client.get_paginator("list_objects_v2")

    keys = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            keys.append({"Key": obj["Key"]})

    for i in range(0, len(keys), 1000):
        batch = keys[i:i + 1000]

        if batch:
            s3_client.delete_objects(
                Bucket=BUCKET,
                Delete={"Objects": batch},
            )

    logger.info("Deleted existing objects under s3://%s/%s",
                BUCKET, prefix)


def upload_file(local_path, s3_key):
    """
    Upload a local file to S3.
    """

    s3_client.upload_file(
        str(local_path),
        BUCKET,
        s3_key,
    )


def cleanup_local_file(local_path):
    """
    Safely remove a local temporary file.
    """
    try:
        if local_path.exists():
            local_path.unlink()
    except OSError as exc:
        logger.warning(
            "Could not delete temporary file %s: %s",
            local_path,
            exc,
        )


# ============================================================
# SQLITE
# ============================================================

def initialize_database():
    """
    Initialize the local SQLite database.

    One row per directed source-target QID pair.
    """

    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    TEMP_DIR.mkdir(parents=True, exist_ok=True)

    if SQLITE_PATH.exists():
        SQLITE_PATH.unlink()

    conn = sqlite3.connect(SQLITE_PATH)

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


def update_candidate_pairs(conn, pairs):
    """
    Add occurrence counts to SQLite.

    The pair direction is preserved:
    source_qid -> target_qid
    """

    if not pairs:
        return

    rows = [
        (source, target, count)
        for (source, target), count in pairs.items()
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


# ============================================================
# QID FILTERING
# ============================================================

def filter_valid_qid_rows(table):
    """
    Keep records where both source_qid and target_qid
    contain valid Wikidata identifiers.
    """

    if "source_qid" not in table.column_names:
        raise ValueError("Missing source_qid column")

    if "target_qid" not in table.column_names:
        raise ValueError("Missing target_qid column")

    source_valid = pc.match_substring_regex(
        pc.fill_null(
            table["source_qid"],
            "",
        ),
        QID_PATTERN,
    )

    target_valid = pc.match_substring_regex(
        pc.fill_null(
            table["target_qid"],
            "",
        ),
        QID_PATTERN,
    )

    valid_mask = pc.and_(
        source_valid,
        target_valid,
    )

    return table.filter(valid_mask)


# ============================================================
# PROCESSING
# ============================================================

def process_input_file(
    s3_key,
    file_index,
    conn,
):
    """
    Process one Wikipedia Parquet file in batches.

    For every batch:
      1. Read the original records.
      2. Keep records with two valid QIDs.
      3. Write filtered evidence records to S3.
      4. Update candidate-pair counts in SQLite.

    All original columns are preserved in Dataset B,
    including paragraph_text.
    """

    logger.info(
        "Processing file %d: %s",
        file_index,
        s3_key,
    )

    s3_path = f"{BUCKET}/{s3_key}"

    with s3_filesystem.open_input_file(s3_path) as source:
        parquet_file = pq.ParquetFile(source)

        batch_index = 0
        total_input_rows = 0
        total_valid_rows = 0

        for batch in parquet_file.iter_batches(
            batch_size=BATCH_SIZE,
            use_threads=True,
        ):

            total_input_rows += batch.num_rows

            table = pa.Table.from_batches([batch])

            # Keep only records with two valid QIDs.
            evidence_table = filter_valid_qid_rows(table)

            valid_count = evidence_table.num_rows

            if valid_count == 0:
                batch_index += 1
                continue

            total_valid_rows += valid_count

            # ------------------------------------------------
            # A. Update candidate pairs
            # ------------------------------------------------

            sources = evidence_table["source_qid"].to_pylist()
            targets = evidence_table["target_qid"].to_pylist()

            pair_counts = Counter(
                zip(sources, targets)
            )

            update_candidate_pairs(
                conn,
                pair_counts,
            )

            # ------------------------------------------------
            # B. Save evidence records
            # ------------------------------------------------

            # The full original schema is retained here.
            # This includes paragraph_text, sentence_text,
            # anchor_text, offsets, revision_id, etc.

            local_path = (
                TEMP_DIR /
                f"evidence-{file_index:06d}-{batch_index:06d}.parquet"
            )

            output_key = (
                EVIDENCE_PREFIX +
                f"part-{file_index:06d}-{batch_index:06d}.parquet"
            )

            try:
                pq.write_table(
                    evidence_table,
                    local_path,
                    compression="zstd",
                )

                upload_file(
                    local_path,
                    output_key,
                )

            finally:
                cleanup_local_file(local_path)

            batch_index += 1

            if batch_index % 10 == 0:
                logger.info(
                    "File %d: processed %d batches, "
                    "%d input rows, %d valid evidence records",
                    file_index,
                    batch_index,
                    total_input_rows,
                    total_valid_rows,
                )

        logger.info(
            "Finished file %d: %d input rows, "
            "%d valid evidence records",
            file_index,
            total_input_rows,
            total_valid_rows,
        )

        return total_input_rows, total_valid_rows


# ============================================================
# EXPORT CANDIDATE PAIRS
# ============================================================

def export_candidate_pairs(conn):
    """
    Export the SQLite candidate-pair table into
    multiple Parquet files and upload them to S3.
    """

    logger.info("Exporting candidate pairs...")

    cursor = conn.execute("""
        SELECT
            source_qid,
            target_qid,
            mention_count
        FROM candidate_pairs
        ORDER BY source_qid, target_qid
    """)

    part_index = 0
    total_pairs = 0

    while True:
        rows = cursor.fetchmany(PAIR_EXPORT_BATCH_SIZE)

        if not rows:
            break

        table = pa.table({
            "source_qid": [row[0] for row in rows],
            "target_qid": [row[1] for row in rows],
            "mention_count": [row[2] for row in rows],
        })

        local_path = (
            TEMP_DIR /
            f"candidate-pairs-{part_index:06d}.parquet"
        )

        output_key = (
            CANDIDATE_PREFIX +
            f"part-{part_index:06d}.parquet"
        )

        try:
            pq.write_table(
                table,
                local_path,
                compression="zstd",
            )

            upload_file(
                local_path,
                output_key,
            )

        finally:
            cleanup_local_file(local_path)

        total_pairs += len(rows)

        logger.info(
            "Exported candidate-pair part %d (%d pairs)",
            part_index,
            len(rows),
        )

        part_index += 1

    logger.info(
        "Candidate-pair export completed: %d unique pairs",
        total_pairs,
    )

    return total_pairs


# ============================================================
# MAIN
# ============================================================

def main():

    logger.info("Starting Wikipedia candidate extraction")

    logger.info("Input: s3://%s/%s", BUCKET, INPUT_PREFIX)
    logger.info("Output: s3://%s/%s", BUCKET, OUTPUT_PREFIX)

    # --------------------------------------------------------
    # 1. Find input Parquet files
    # --------------------------------------------------------

    input_files = list_parquet_files(INPUT_PREFIX)

    if not input_files:
        raise RuntimeError(
            f"No Parquet files found under {INPUT_PREFIX}"
        )

    logger.info(
        "Found %d Wikipedia Parquet files",
        len(input_files),
    )

    # --------------------------------------------------------
    # 2. Check output directories
    # --------------------------------------------------------

    existing_candidate_files = list_parquet_files(
        CANDIDATE_PREFIX
    )

    existing_evidence_files = list_parquet_files(
        EVIDENCE_PREFIX
    )

    if existing_candidate_files or existing_evidence_files:

        if not OVERWRITE_OUTPUT:
            raise RuntimeError(
                "Output files already exist. "
                "Set OVERWRITE_OUTPUT=True to replace them, "
                "or choose a new output prefix."
            )

        delete_s3_prefix(CANDIDATE_PREFIX)
        delete_s3_prefix(EVIDENCE_PREFIX)

    # --------------------------------------------------------
    # 3. Initialize SQLite
    # --------------------------------------------------------

    conn = initialize_database()

    # Remove temporary files left by previous interrupted runs.
    for temp_file in TEMP_DIR.iterdir():
        if temp_file.is_file():
            cleanup_local_file(temp_file)

    total_input_rows = 0
    total_valid_rows = 0

    try:

        # ----------------------------------------------------
        # 4. Process Wikipedia Parquet files
        # ----------------------------------------------------

        for file_index, s3_key in enumerate(input_files):

            input_count, valid_count = process_input_file(
                s3_key=s3_key,
                file_index=file_index,
                conn=conn,
            )

            total_input_rows += input_count
            total_valid_rows += valid_count

            logger.info(
                "Overall progress: %d/%d files completed",
                file_index + 1,
                len(input_files),
            )

        # ----------------------------------------------------
        # 5. Export unique candidate pairs
        # ----------------------------------------------------

        total_unique_pairs = export_candidate_pairs(conn)

        # ----------------------------------------------------
        # 6. Summary
        # ----------------------------------------------------

        logger.info("=" * 60)
        logger.info("PROCESSING COMPLETED")
        logger.info("=" * 60)

        logger.info(
            "Total input hyperlink records: %d",
            total_input_rows,
        )

        logger.info(
            "Valid evidence records: %d",
            total_valid_rows,
        )

        logger.info(
            "Unique directed candidate pairs: %d",
            total_unique_pairs,
        )

        logger.info(
            "Evidence output: s3://%s/%s",
            BUCKET,
            EVIDENCE_PREFIX,
        )

        logger.info(
            "Candidate pairs output: s3://%s/%s",
            BUCKET,
            CANDIDATE_PREFIX,
        )

    finally:
        conn.close()

    logger.info("All processing finished successfully.")


if __name__ == "__main__":
    main()
