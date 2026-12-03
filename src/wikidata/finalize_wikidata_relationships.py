"""Create the authoritative, fully enriched relationships dataset after extraction is complete."""
from __future__ import annotations

import argparse
import sqlite3

from .wikidata_pipeline_common import *

def build_label_index(client, conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS labels (
            entity_id TEXT PRIMARY KEY,
            label_en TEXT,
            label_nl TEXT
        )
    """)
    conn.execute("DELETE FROM labels")
    conn.commit()
    keys = list_parquet_keys(client, LABELS_PREFIX)
    print(f"Reading {len(keys):,} label batches")
    for i, key in enumerate(keys, 1):
        table = read_parquet_s3(client, key)
        rows = zip(
            table["entity_id"].to_pylist(),
            table["label_en"].to_pylist(),
            table["label_nl"].to_pylist()
        )
        conn.executemany("INSERT OR REPLACE INTO labels VALUES (?,?,?)", rows)
        conn.commit()
        if i % 100 == 0 or i == len(keys):
            print(f"Indexed {i:,}/{len(keys):,} label batches")

def enrich_table(table, conn):
    cache = {}
    def get_labels(entity_id):
        if entity_id not in cache:
            cache[entity_id] = conn.execute(
                "SELECT label_en,label_nl FROM labels WHERE entity_id=?",
                (entity_id,)
            ).fetchone() or (None, None)
        return cache[entity_id]
    out = []
    for row in table.to_pylist():
        se, sn = get_labels(row["subject_qid"])
        pe, pn = get_labels(row["property_id"])
        oe, on = get_labels(row["object_qid"])
        row.update({
            "subject_label_en": se, "subject_label_nl": sn,
            "property_label_en": pe, "property_label_nl": pn,
            "object_label_en": oe, "object_label_nl": on,
        })
        out.append(row)
    return pa.Table.from_pylist(out, schema=FINAL_SCHEMA)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=str(ENRICH_DB), help="Local SQLite index path")
    parser.add_argument("--allow-incomplete", action="store_true",
                        help="Skip the extraction-complete guard (not recommended)")
    args = parser.parse_args()

    client = s3_client()
    complete = get_json_s3(client, COMPLETE_KEY)
    if not complete and not args.allow_incomplete:
        raise RuntimeError(
            "Extraction is not marked complete. Wait for extract_wikidata_relationships.py "
            "to finish, or pass --allow-incomplete only for testing."
        )

    staging_keys = list_parquet_keys(client, STAGING_PREFIX)
    if not staging_keys:
        raise RuntimeError("No staging Parquet batches found.")

    ensure_local_dir()
    conn = sqlite3.connect(args.db)
    try:
        build_label_index(client, conn)
        total_rows = 0
        missing_subject = missing_property = missing_object = 0
        # Write deterministic output keys. Re-running overwrites the same parts.
        for i, key in enumerate(staging_keys):
            table = read_parquet_s3(client, key)
            enriched = enrich_table(table, conn)
            rows = enriched.to_pylist()
            total_rows += len(rows)
            for row in rows:
                missing_subject += row["subject_label_en"] is None and row["subject_label_nl"] is None
                missing_property += row["property_label_en"] is None and row["property_label_nl"] is None
                missing_object += row["object_label_en"] is None and row["object_label_nl"] is None
            name = key.rsplit("/", 1)[-1]
            output_key = f"{RELATIONSHIP_PREFIX}{name}"
            write_parquet_s3(client, output_key, enriched)
            if (i + 1) % 10 == 0 or i + 1 == len(staging_keys):
                print(f"Finalized {i+1:,}/{len(staging_keys):,} staging batches")

        summary = {
            "status": "complete",
            "staging_file_count": len(staging_keys),
            "relationship_row_count": total_rows,
            "missing_subject_both_languages": missing_subject,
            "missing_property_both_languages": missing_property,
            "missing_object_both_languages": missing_object,
            "output_prefix": RELATIONSHIP_PREFIX,
            "pipeline_version": PIPELINE_VERSION,
        }
        put_json_s3(client, OUTPUT_PREFIX + "checkpoints/finalization.json", summary)
        print(json.dumps(summary, indent=2))
    finally:
        conn.close()

if __name__ == "__main__":
    main()
