
"""Merge finalized Wikidata relationship Parquet files into larger files.

Reads one source Parquet file at a time from S3 and writes compacted
Parquet files to a separate S3 prefix. Original files are never modified.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from .wikidata_pipeline_common import (
    BUCKET,
    AWS_REGION,
    OUTPUT_PREFIX,
    RELATIONSHIP_PREFIX,
    s3_client,
    list_parquet_keys,
    get_json_s3,
    put_json_s3,
)

DEFAULT_TARGET_SIZE_MB = 256
COMPACTED_PREFIX = OUTPUT_PREFIX + "relationships-merged/"
MANIFEST_KEY = COMPACTED_PREFIX + "manifest.json"


def get_object_size(client, key):
    """Return source object's compressed size in bytes."""
    response = client.head_object(Bucket=BUCKET, Key=key)
    return response["ContentLength"]


def merge_files(
    client,
    source_keys,
    target_prefix,
    target_size_bytes,
):
    """Stream source Parquet files into larger output Parquet files."""

    output_index = 0
    total_rows = 0
    output_files = []

    writer = None
    output_buffer = None
    output_rows = 0
    output_bytes_estimate = 0
    output_schema = None

    def close_output():
        nonlocal writer, output_buffer
        nonlocal output_rows, output_bytes_estimate
        nonlocal output_index

        if writer is None:
            return

        writer.close()

        output_key = (
            f"{target_prefix}part-{output_index:05d}.parquet"
        )

        body = output_buffer.getvalue().to_pybytes()

        client.put_object(
            Bucket=BUCKET,
            Key=output_key,
            Body=body,
            ContentType="application/vnd.apache.parquet",
        )

        output_files.append({
            "key": output_key,
            "rows": output_rows,
            "size_bytes": len(body),
        })

        print(
            f"Uploaded {output_key}: "
            f"{output_rows:,} rows, "
            f"{len(body) / (1024 * 1024):.2f} MB"
        )

        output_index += 1
        writer = None
        output_buffer = None
        output_rows = 0
        output_bytes_estimate = 0

    for source_index, key in enumerate(source_keys, 1):
        print(
            f"Reading source file "
            f"{source_index:,}/{len(source_keys):,}: {key}"
        )

        response = client.get_object(Bucket=BUCKET, Key=key)
        source_buffer = response["Body"]

        # Read the source Parquet file through an in-memory buffer.
        source_data = source_buffer.read()
        source_buffer.close()

        table = pq.read_table(pa.BufferReader(source_data))

        if output_schema is None:
            output_schema = table.schema
        elif not table.schema.equals(output_schema, check_metadata=False):
            raise ValueError(
                f"Schema mismatch in source file: {key}"
            )

        if table.num_rows == 0:
            continue

        if writer is None:
            output_buffer = pa.BufferOutputStream()
            writer = pq.ParquetWriter(
                output_buffer,
                output_schema,
                compression="zstd",
            )

        
        # Write the table in record batches.
        for batch in table.to_batches(max_chunksize=50_000):

            # Start a new output file whenever the previous one was closed.
            if writer is None:
                output_buffer = pa.BufferOutputStream()
                writer = pq.ParquetWriter(
                    output_buffer,
                    output_schema,
                    compression="zstd",
                )

            batch_table = pa.Table.from_batches(
                [batch],
                schema=output_schema,
            )

            writer.write_table(batch_table)

            output_rows += batch.num_rows
            total_rows += batch.num_rows

            output_bytes_estimate += batch.nbytes

            if output_bytes_estimate >= target_size_bytes:
                close_output()


        del table
        del source_data

    # Write the final partially filled file.
    close_output()

    return total_rows, output_files


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--target-size-mb",
        type=int,
        default=DEFAULT_TARGET_SIZE_MB,
        help="Approximate uncompressed Arrow size per output file.",
    )

    parser.add_argument(
        "--output-prefix",
        default=COMPACTED_PREFIX,
        help="S3 destination prefix.",
    )

    args = parser.parse_args()

    if args.target_size_mb <= 0:
        raise ValueError("--target-size-mb must be positive")

    target_size_bytes = args.target_size_mb * 1024 * 1024

    client = s3_client()

    # Ensure finalization has completed successfully.
    finalization = get_json_s3(
        client,
        OUTPUT_PREFIX + "checkpoints/finalization.json",
    )

    if not finalization or finalization.get("status") != "complete":
        raise RuntimeError(
            "Finalization is not marked complete. "
            "Run finalize_wikidata_relationships.py first."
        )

    source_keys = sorted(
        list_parquet_keys(client, RELATIONSHIP_PREFIX)
    )

    if not source_keys:
        raise RuntimeError("No finalized Parquet files found.")

    # Exclude non-Parquet files and report source count.
    print(f"Source Parquet files: {len(source_keys):,}")
    print(
        f"Target uncompressed size: "
        f"{args.target_size_mb} MB"
    )
    print(f"Destination: {args.output_prefix}")

    source_total_bytes = sum(
        get_object_size(client, key)
        for key in source_keys
    )

    total_rows, output_files = merge_files(
        client,
        source_keys,
        args.output_prefix,
        target_size_bytes,
    )

    manifest = {
        "status": "complete",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "pipeline_version": finalization.get("pipeline_version"),
        "source_prefix": RELATIONSHIP_PREFIX,
        "output_prefix": args.output_prefix,
        "source_file_count": len(source_keys),
        "source_total_bytes": source_total_bytes,
        "target_uncompressed_file_size_mb": args.target_size_mb,
        "output_file_count": len(output_files),
        "total_relationship_rows": total_rows,
        "output_total_bytes": sum(
            item["size_bytes"] for item in output_files
        ),
        "files": output_files,
    }

    put_json_s3(client, MANIFEST_KEY, manifest)

    print("\nCompaction completed:")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
