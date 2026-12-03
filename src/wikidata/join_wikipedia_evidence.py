
"""
Join Dutch Wikipedia evidence records with matching Wikidata statements.

Join key:
    Wikipedia: source_qid, target_qid
    Wikidata:  candidate_source_qid, candidate_target_qid

The join is directed. It does not treat A -> B as equivalent to B -> A.

Output:
    One row per Wikipedia evidence record x matching Wikidata statement.

Wikidata columns are prefixed with "wd_".
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

BUCKET = "dump-download-wikimedia-bucket"
AWS_REGION = "eu-central-1"

EVIDENCE_PREFIX = (
    "processed/wikidata/nl/"
    "wikipedia-candidates-20261001/evidence/"
)

RELATIONSHIP_PREFIX = (
    "processed/wikidata/nl/"
    "wikidata-relationships-20261001-v2/"
    "relationships/"
)

OUTPUT_PREFIX = (
    "processed/wikidata/nl/"
    "evidence-relationships-20261001/"
)

MANIFEST_KEY = OUTPUT_PREFIX + "manifest.json"

# Local disk-backed index. This is not the Wikidata dump.
LOCAL_DIR = Path("data/temp/wikipedia_evidence_join")
SQLITE_PATH = LOCAL_DIR / "relationships.sqlite"

BATCH_SIZE = 5_000
SQLITE_INSERT_BATCH_SIZE = 10_000

# Expected join-key column names. The script also checks a few
# alternative names automatically.
EVIDENCE_SOURCE_COLUMN = "source_qid"
EVIDENCE_TARGET_COLUMN = "target_qid"

REL_SOURCE_COLUMN = "candidate_source_qid"
REL_TARGET_COLUMN = "candidate_target_qid"


# ---------------------------------------------------------------------
# Logging and S3
# ---------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

s3 = boto3.client("s3", region_name=AWS_REGION)


def list_parquet_keys(prefix: str) -> list[str]:
    """List Parquet objects below an S3 prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    keys: list[str] = []

    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                keys.append(key)

    return sorted(keys)


def download_to_temp(key: str, temp_dir: Path) -> Path:
    """Download one S3 object to a temporary local file."""
    local_path = temp_dir / Path(key).name
    s3.download_file(BUCKET, key, str(local_path))
    return local_path


def upload_file(local_path: Path, key: str) -> None:
    """Upload a local Parquet file to S3."""
    s3.upload_file(str(local_path), BUCKET, key)


# ---------------------------------------------------------------------
# Schema helpers
# ---------------------------------------------------------------------

def resolve_column(
    schema: pa.Schema,
    preferred: str,
    alternatives: tuple[str, ...],
) -> str:
    """Resolve a join column from a list of possible names."""
    available = set(schema.names)

    if preferred in available:
        return preferred

    for name in alternatives:
        if name in available:
            logger.warning(
                "Column '%s' not found; using '%s' instead.",
                preferred,
                name,
            )
            return name

    raise ValueError(
        f"Could not find join column '{preferred}'. "
        f"Available columns: {schema.names}"
    )


def json_default(value: Any) -> Any:
    """Convert values not natively supported by JSON."""
    if hasattr(value, "as_py"):
        return value.as_py()
    return str(value)


def make_output_schema(
    evidence_schema: pa.Schema,
    relationship_schema: pa.Schema,
) -> pa.Schema:
    """
    Preserve the original evidence schema.

    Add every Wikidata column with a wd_ prefix and its original
    Arrow data type.
    """
    fields = list(evidence_schema)

    for field in relationship_schema:
        fields.append(
            pa.field(
                f"wd_{field.name}",
                field.type,
                nullable=True,
            )
        )

    return pa.schema(fields)


# ---------------------------------------------------------------------
# SQLite relationship index
# ---------------------------------------------------------------------

def create_relationship_index(
    db: sqlite3.Connection,
    relationship_keys: list[str],
    source_column: str,
    target_column: str,
) -> int:
    """
    Load Wikidata relationships into a disk-backed SQLite index.

    Each statement is retained separately, even when multiple
    statements share the same candidate pair.
    """
    db.execute("DROP TABLE IF EXISTS relationships")

    db.execute(
        """
        CREATE TABLE relationships (
            id INTEGER PRIMARY KEY,
            source_qid TEXT NOT NULL,
            target_qid TEXT NOT NULL,
            payload TEXT NOT NULL
        )
        """
    )

    db.execute(
        """
        CREATE INDEX idx_relationship_pair
        ON relationships(source_qid, target_qid)
        """
    )

    total_rows = 0

    for file_index, key in enumerate(relationship_keys, start=1):
        logger.info(
            "Indexing relationship file %d/%d: %s",
            file_index,
            len(relationship_keys),
            key,
        )

        local_path = download_to_temp(key, LOCAL_DIR)

        try:
            parquet_file = pq.ParquetFile(local_path)

            for batch in parquet_file.iter_batches(
                batch_size=SQLITE_INSERT_BATCH_SIZE
            ):
                rows = batch.to_pylist()
                insert_rows = []

                for row in rows:
                    source = row.get(source_column)
                    target = row.get(target_column)

                    if source is None or target is None:
                        continue

                    payload = json.dumps(
                        row,
                        ensure_ascii=False,
                        default=json_default,
                    )

                    insert_rows.append(
                        (
                            str(source),
                            str(target),
                            payload,
                        )
                    )

                if insert_rows:
                    db.executemany(
                        """
                        INSERT INTO relationships
                            (source_qid, target_qid, payload)
                        VALUES (?, ?, ?)
                        """,
                        insert_rows,
                    )

                    total_rows += len(insert_rows)

            db.commit()

        finally:
            local_path.unlink(missing_ok=True)

        logger.info(
            "Indexed %s relationship rows so far.",
            f"{total_rows:,}",
        )

    logger.info(
        "Creating lookup index for %s relationship rows.",
        f"{total_rows:,}",
    )

    return total_rows


# ---------------------------------------------------------------------
# Evidence matching
# ---------------------------------------------------------------------

def create_matched_keys_table(db: sqlite3.Connection) -> None:
    """
    Track distinct candidate pairs that had at least one evidence
    record matched to a Wikidata statement.
    """
    db.execute("DROP TABLE IF EXISTS matched_keys")

    db.execute(
        """
        CREATE TABLE matched_keys (
            source_qid TEXT NOT NULL,
            target_qid TEXT NOT NULL,
            PRIMARY KEY (source_qid, target_qid)
        )
        """
    )


def process_evidence_file(
    db: sqlite3.Connection,
    evidence_key: str,
    evidence_source_column: str,
    evidence_target_column: str,
    relationship_fields: list[str],
    output_schema: pa.Schema,
    temp_dir: Path,
) -> dict[str, int]:
    """
    Join one Wikipedia evidence Parquet file with the SQLite
    Wikidata relationship index.

    Evidence is read in batches. The output is written incrementally
    to a local Parquet file and uploaded to S3.
    """
    local_input = download_to_temp(evidence_key, temp_dir)

    # Hash the complete S3 key to avoid collisions between input files
    # that have identical filenames in different folders.
    key_hash = hashlib.sha1(
        evidence_key.encode("utf-8")
    ).hexdigest()[:12]

    output_filename = f"joined-{key_hash}.parquet"
    local_output = temp_dir / output_filename
    output_key = OUTPUT_PREFIX + "joined/" + output_filename

    evidence_rows = 0
    matched_evidence_rows = 0
    unmatched_evidence_rows = 0
    output_rows = 0

    writer = None

    try:
        parquet_file = pq.ParquetFile(local_input)

        for batch in parquet_file.iter_batches(
            batch_size=BATCH_SIZE
        ):
            evidence_batch = batch.to_pylist()
            joined_rows = []

            for evidence in evidence_batch:
                evidence_rows += 1

                source = evidence.get(evidence_source_column)
                target = evidence.get(evidence_target_column)

                if source is None or target is None:
                    unmatched_evidence_rows += 1
                    continue

                source = str(source)
                target = str(target)

                matches = db.execute(
                    """
                    SELECT payload
                    FROM relationships
                    WHERE source_qid = ?
                      AND target_qid = ?
                    """,
                    (source, target),
                ).fetchall()

                if not matches:
                    unmatched_evidence_rows += 1
                    continue

                matched_evidence_rows += 1

                db.execute(
                    """
                    INSERT OR IGNORE INTO matched_keys
                        (source_qid, target_qid)
                    VALUES (?, ?)
                    """,
                    (source, target),
                )

                # Preserve every matching Wikidata statement.
                for (payload,) in matches:
                    relationship = json.loads(payload)

                    output_row = dict(evidence)

                    for field in relationship_fields:
                        output_row[f"wd_{field}"] = relationship.get(
                            field
                        )

                    joined_rows.append(output_row)

            if joined_rows:
                output_table = pa.Table.from_pylist(
                    joined_rows,
                    schema=output_schema,
                )

                if writer is None:
                    writer = pq.ParquetWriter(
                        local_output,
                        output_schema,
                        compression="zstd",
                    )

                writer.write_table(output_table)
                output_rows += len(joined_rows)

            # Keep the matched-pair tracking table durable.
            db.commit()

        if writer is not None:
            writer.close()
            writer = None

            upload_file(local_output, output_key)

        logger.info(
            "Evidence file finished: %s | evidence=%s | "
            "matched=%s | output=%s",
            evidence_key,
            f"{evidence_rows:,}",
            f"{matched_evidence_rows:,}",
            f"{output_rows:,}",
        )

    finally:
        if writer is not None:
            writer.close()

        local_input.unlink(missing_ok=True)
        local_output.unlink(missing_ok=True)

    return {
        "evidence_rows": evidence_rows,
        "matched_evidence_rows": matched_evidence_rows,
        "unmatched_evidence_rows": unmatched_evidence_rows,
        "output_rows": output_rows,
    }


# ---------------------------------------------------------------------
# Manifest and main pipeline
# ---------------------------------------------------------------------

def write_manifest(manifest: dict[str, Any]) -> None:
    s3.put_object(
        Bucket=BUCKET,
        Key=MANIFEST_KEY,
        Body=json.dumps(
            manifest,
            indent=2,
            ensure_ascii=False,
        ).encode("utf-8"),
        ContentType="application/json",
    )


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--evidence-source-column",
        default=EVIDENCE_SOURCE_COLUMN,
    )

    parser.add_argument(
        "--evidence-target-column",
        default=EVIDENCE_TARGET_COLUMN,
    )

    parser.add_argument(
        "--relationship-source-column",
        default=REL_SOURCE_COLUMN,
    )

    parser.add_argument(
        "--relationship-target-column",
        default=REL_TARGET_COLUMN,
    )

    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="Delete the existing local SQLite index before starting.",
    )

    args = parser.parse_args()

    LOCAL_DIR.mkdir(parents=True, exist_ok=True)

    if args.reset_db and SQLITE_PATH.exists():
        logger.warning("Removing existing SQLite database.")
        SQLITE_PATH.unlink()

    if SQLITE_PATH.exists():
        raise RuntimeError(
            f"SQLite database already exists: {SQLITE_PATH}\n"
            "Use --reset-db to rebuild it, or remove it manually."
        )

    evidence_keys = list_parquet_keys(EVIDENCE_PREFIX)
    relationship_keys = list_parquet_keys(RELATIONSHIP_PREFIX)

    if not evidence_keys:
        raise RuntimeError(
            f"No evidence Parquet files found under {EVIDENCE_PREFIX}"
        )

    if not relationship_keys:
        raise RuntimeError(
            f"No relationship Parquet files found under "
            f"{RELATIONSHIP_PREFIX}"
        )

    logger.info("Evidence files: %s", f"{len(evidence_keys):,}")
    logger.info(
        "Relationship files: %s",
        f"{len(relationship_keys):,}",
    )

    # Read the first files to discover their schemas.
    first_evidence_path = download_to_temp(
        evidence_keys[0],
        LOCAL_DIR,
    )

    first_relationship_path = download_to_temp(
        relationship_keys[0],
        LOCAL_DIR,
    )

    try:
        evidence_schema = pq.ParquetFile(
            first_evidence_path
        ).schema_arrow

        relationship_schema = pq.ParquetFile(
            first_relationship_path
        ).schema_arrow

    finally:
        first_evidence_path.unlink(missing_ok=True)
        first_relationship_path.unlink(missing_ok=True)

    evidence_source_column = resolve_column(
        evidence_schema,
        args.evidence_source_column,
        ("candidate_source_qid", "source_qid", "from_qid"),
    )

    evidence_target_column = resolve_column(
        evidence_schema,
        args.evidence_target_column,
        ("candidate_target_qid", "target_qid", "to_qid"),
    )

    relationship_source_column = resolve_column(
        relationship_schema,
        args.relationship_source_column,
        ("source_qid",),
    )

    relationship_target_column = resolve_column(
        relationship_schema,
        args.relationship_target_column,
        ("target_qid",),
    )

    relationship_fields = relationship_schema.names

    output_schema = make_output_schema(
        evidence_schema,
        relationship_schema,
    )

    logger.info(
        "Evidence join columns: %s, %s",
        evidence_source_column,
        evidence_target_column,
    )

    logger.info(
        "Relationship join columns: %s, %s",
        relationship_source_column,
        relationship_target_column,
    )

    logger.info("Building SQLite relationship index...")

    db = sqlite3.connect(SQLITE_PATH)

    try:
        # SQLite performance settings for this rebuildable index.
        db.execute("PRAGMA journal_mode = WAL")
        db.execute("PRAGMA synchronous = NORMAL")
        db.execute("PRAGMA temp_store = FILE")
        db.execute("PRAGMA cache_size = -500000")

        relationship_count = create_relationship_index(
            db,
            relationship_keys,
            relationship_source_column,
            relationship_target_column,
        )

        create_matched_keys_table(db)

        totals = {
            "evidence_rows": 0,
            "matched_evidence_rows": 0,
            "unmatched_evidence_rows": 0,
            "output_rows": 0,
        }

        for index, evidence_key in enumerate(
            evidence_keys,
            start=1,
        ):
            logger.info(
                "Joining evidence file %d/%d: %s",
                index,
                len(evidence_keys),
                evidence_key,
            )

            result = process_evidence_file(
                db=db,
                evidence_key=evidence_key,
                evidence_source_column=evidence_source_column,
                evidence_target_column=evidence_target_column,
                relationship_fields=relationship_fields,
                output_schema=output_schema,
                temp_dir=LOCAL_DIR,
            )

            for name, value in result.items():
                totals[name] += value

        db.commit()

        # Count relationship statements whose candidate pair never
        # appeared in a matched Wikipedia evidence record.
        unmatched_relationship_count = db.execute(
            """
            SELECT COUNT(*)
            FROM relationships r
            WHERE NOT EXISTS (
                SELECT 1
                FROM matched_keys m
                WHERE m.source_qid = r.source_qid
                  AND m.target_qid = r.target_qid
            )
            """
        ).fetchone()[0]

        manifest = {
            "status": "complete",
            "bucket": BUCKET,
            "evidence_prefix": EVIDENCE_PREFIX,
            "relationship_prefix": RELATIONSHIP_PREFIX,
            "output_prefix": OUTPUT_PREFIX,
            "join_type": "directed_inner_join",
            "evidence_source_column": evidence_source_column,
            "evidence_target_column": evidence_target_column,
            "relationship_source_column": relationship_source_column,
            "relationship_target_column": relationship_target_column,
            "evidence_file_count": len(evidence_keys),
            "relationship_file_count": len(relationship_keys),
            "relationship_statement_count": relationship_count,
            "evidence_rows": totals["evidence_rows"],
            "matched_evidence_rows": totals["matched_evidence_rows"],
            "unmatched_evidence_rows": totals["unmatched_evidence_rows"],
            "joined_rows": totals["output_rows"],
            "unmatched_relationship_statement_count": (
                unmatched_relationship_count
            ),
        }

        write_manifest(manifest)

        logger.info("Join completed successfully.")
        logger.info(
            "Evidence records: %s",
            f"{totals['evidence_rows']:,}",
        )
        logger.info(
            "Evidence records with matches: %s",
            f"{totals['matched_evidence_rows']:,}",
        )
        logger.info(
            "Unmatched evidence records: %s",
            f"{totals['unmatched_evidence_rows']:,}",
        )
        logger.info(
            "Joined evidence-statement rows: %s",
            f"{totals['output_rows']:,}",
        )
        logger.info(
            "Unmatched Wikidata statements: %s",
            f"{unmatched_relationship_count:,}",
        )
        logger.info("Manifest: s3://%s/%s", BUCKET, MANIFEST_KEY)

    finally:
        db.close()


if __name__ == "__main__":
    main()
