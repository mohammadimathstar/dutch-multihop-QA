"""Incrementally enrich newly available staging batches using labels uploaded so far."""
from __future__ import annotations

import argparse
import sqlite3

from .wikidata_pipeline_common import *

def init_label_db(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS labels (
            entity_id TEXT PRIMARY KEY,
            label_en TEXT,
            label_nl TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS loaded_files (
            s3_key TEXT PRIMARY KEY
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS processed_staging (
            s3_key TEXT PRIMARY KEY
        )
    """)
    conn.commit()

def update_labels(client, conn):
    keys = list_parquet_keys(client, LABELS_PREFIX)
    for key in keys:
        exists = conn.execute("SELECT 1 FROM loaded_files WHERE s3_key=?", (key,)).fetchone()
        if exists:
            continue
        table = read_parquet_s3(client, key)
        rows = zip(
            table["entity_id"].to_pylist(),
            table["label_en"].to_pylist(),
            table["label_nl"].to_pylist()
        )
        conn.executemany(
            "INSERT OR REPLACE INTO labels VALUES (?,?,?)", rows
        )
        conn.execute("INSERT OR IGNORE INTO loaded_files VALUES (?)", (key,))
        conn.commit()
    print(f"Label batches indexed: {conn.execute('SELECT COUNT(*) FROM loaded_files').fetchone()[0]:,}")

def enrich_table(table, conn):
    rows = table.to_pylist()
    out = []
    cache = {}
    def get_labels(entity_id):
        if entity_id not in cache:
            row = conn.execute(
                "SELECT label_en,label_nl FROM labels WHERE entity_id=?",
                (entity_id,)
            ).fetchone()
            cache[entity_id] = row or (None, None)
        return cache[entity_id]
    for row in rows:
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
    parser.add_argument("--db", default=str(ENRICH_DB), help="Local SQLite label index")
    args = parser.parse_args()

    ensure_local_dir()
    client = s3_client()
    conn = sqlite3.connect(args.db)
    try:
        init_label_db(conn)
        update_labels(client, conn)
        staging_keys = list_parquet_keys(client, STAGING_PREFIX)
        done = {
            row[0] for row in conn.execute("SELECT s3_key FROM processed_staging")
        }
        todo = [key for key in staging_keys if key not in done]
        print(f"New staging batches to enrich: {len(todo):,}")
        for i, key in enumerate(todo, 1):
            table = read_parquet_s3(client, key)
            enriched = enrich_table(table, conn)
            name = key.rsplit("/", 1)[-1]
            output_key = f"{PROVISIONAL_PREFIX}{name}"
            write_parquet_s3(client, output_key, enriched)
            conn.execute("INSERT OR REPLACE INTO processed_staging VALUES (?)", (key,))
            conn.commit()
            if i % 10 == 0 or i == len(todo):
                print(f"Enriched {i:,}/{len(todo):,} new batches")
        print("Incremental enrichment pass complete.")
        print("Provisional outputs may contain null labels; run finalization after extraction completes.")
    finally:
        conn.close()

if __name__ == "__main__":
    main()
