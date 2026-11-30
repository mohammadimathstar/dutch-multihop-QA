"""One-time recovery for an old run that has Parquet parts but no checkpoint.

This script assumes the old pipeline wrote rows in Wikipedia dump order and
used part-XXXXXX.parquet names. It finds the source page represented by the
last row of the latest part, removes every part containing that page (because
old batches could split a page), and creates an S3 checkpoint immediately
before that page. The new resumable pipeline then reprocesses that page.

Review BUCKET, REGION, and OUTPUT_PREFIX before running.
"""

from __future__ import annotations

import json
import re
import tempfile
from pathlib import Path

import boto3
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

AWS_REGION = "eu-central-1"
BUCKET = "dump-download-wikimedia-bucket"
OUTPUT_PREFIX = "processed/wikipedia/nl/links-20261001-v2"
WIKIPEDIA_KEY = (
    "raw/wikipedia/nl/"
    "nlwiki-20261001-pages-articles-multistream.xml.bz2"
)

PART_RE = re.compile(r"/part-(\d{6})\.parquet$")


def get_last_source_page_id(s3, key: str, temp_dir: Path) -> tuple[int, int]:
    """Download one part and return (last source_page_id, row_count)."""
    local_path = temp_dir / key.rsplit("/", 1)[-1]
    s3.download_file(BUCKET, key, str(local_path))
    parquet_file = pq.ParquetFile(local_path)
    row_count = parquet_file.metadata.num_rows
    if row_count == 0:
        raise RuntimeError(f"Empty Parquet part: {key}")
    column = parquet_file.read(columns=["source_page_id"])["source_page_id"]
    return int(column[-1].as_py()), row_count


def part_contains_page(s3, key: str, page_id: int, temp_dir: Path) -> bool:
    local_path = temp_dir / key.rsplit("/", 1)[-1]
    s3.download_file(BUCKET, key, str(local_path))
    parquet_file = pq.ParquetFile(local_path)
    column = parquet_file.read(columns=["source_page_id"])["source_page_id"]
    return any(value.as_py() == page_id for value in column)


def main() -> None:
    s3 = boto3.client("s3", region_name=AWS_REGION)
    prefix = OUTPUT_PREFIX.rstrip("/")
    checkpoint_key = f"{prefix}/_checkpoint.json"

    try:
        s3.head_object(Bucket=BUCKET, Key=checkpoint_key)
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code")
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status != 404 and code not in ("404", "NoSuchKey", "NotFound"):
            raise
    else:
        raise RuntimeError(
            f"A checkpoint already exists at s3://{BUCKET}/{checkpoint_key}. "
            "Do not run legacy recovery over an existing checkpoint."
        )

    paginator = s3.get_paginator("list_objects_v2")
    parts: dict[int, str] = {}
    for page in paginator.paginate(Bucket=BUCKET, Prefix=f"{prefix}/"):
        for item in page.get("Contents", []):
            match = PART_RE.search(item["Key"])
            if match:
                parts[int(match.group(1))] = item["Key"]

    if not parts:
        raise RuntimeError("No legacy Parquet parts were found.")

    numbers = sorted(parts)
    expected = list(range(numbers[0], numbers[-1] + 1))
    if numbers != expected:
        raise RuntimeError(
            "Parquet part numbers are not contiguous. Inspect the S3 prefix "
            "manually before attempting recovery."
        )
    if numbers[0] != 0:
        raise RuntimeError("Expected the first Parquet part to be part-000000.")

    with tempfile.TemporaryDirectory(prefix="wiki_resume_recovery_") as tmp:
        temp_dir = Path(tmp)
        last_part_number = numbers[-1]
        last_part_key = parts[last_part_number]
        last_page_id, last_part_rows = get_last_source_page_id(
            s3, last_part_key, temp_dir
        )

        print(f"Latest part: {last_part_key}")
        print(f"Last source page ID in latest part: {last_page_id}")
        print(f"Latest part rows: {last_part_rows:,}")

        # Old batching could split a single source article across several
        # Parquet files. Walk backward until we find the first part that does
        # not contain the last page ID. All parts from the first matching part
        # onward must be replayed and therefore removed.
        earliest_to_replay = last_part_number
        for number in reversed(numbers[:-1]):
            key = parts[number]
            if part_contains_page(s3, key, last_page_id, temp_dir):
                earliest_to_replay = number
            else:
                break

        previous_part_number = earliest_to_replay - 1
        if previous_part_number < 0:
            raise RuntimeError(
                "The last source page also appears in the first Parquet part. "
                "There is no safely retainable prefix; use a new output prefix "
                "and restart from the beginning."
            )

        previous_part_key = parts[previous_part_number]
        checkpoint_page_id, _ = get_last_source_page_id(
            s3, previous_part_key, temp_dir
        )

    print("\nRecovery plan")
    print(f"Retain parts: 000000 through {previous_part_number:06d}")
    print(f"Delete/replay parts: {earliest_to_replay:06d} through {last_part_number:06d}")
    print(f"Resume after source page ID: {checkpoint_page_id}")

    answer = input("Proceed with deleting the replay parts and writing checkpoint? [yes/NO] ")
    if answer.strip().lower() != "yes":
        print("Cancelled. No S3 objects were changed.")
        return

    for number in range(earliest_to_replay, last_part_number + 1):
        key = parts[number]
        s3.delete_object(Bucket=BUCKET, Key=key)
        print(f"Deleted s3://{BUCKET}/{key}")

    # Counters are intentionally reset: the legacy run did not persist page
    # counters at a safe page boundary. Output data in retained parts remains.
    state = {
        "checkpoint_version": 1,
        "wikipedia_key": WIKIPEDIA_KEY,
        "output_prefix": OUTPUT_PREFIX,
        "last_completed_page_id": checkpoint_page_id,
        "next_part_number": earliest_to_replay,
        "pages_processed": 0,
        "pages_with_links": 0,
        "links_processed": 0,
        "pages_failed": 0,
        "completed": False,
        "recovered_from_legacy_parts": True,
    }

    s3.put_object(
        Bucket=BUCKET,
        Key=checkpoint_key,
        Body=json.dumps(state, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    print("\nRecovery complete.")
    print(f"Checkpoint: s3://{BUCKET}/{checkpoint_key}")
    print(
        "Now run process_wikipedia_with_qids_v2.py. It will resume after "
        f"page ID {checkpoint_page_id} and reprocess the replayed tail."
    )


if __name__ == "__main__":
    main()
