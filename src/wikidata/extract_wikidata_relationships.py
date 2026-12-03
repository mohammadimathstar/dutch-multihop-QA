"""Extract all Wikidata entity-to-entity statements matching directed Wikipedia candidate pairs."""
from __future__ import annotations

import bz2
import os
import json
import sqlite3
import sys
from pathlib import Path

import ijson

from .wikidata_pipeline_common import *


LOCAL_DUMP_PATH = Path(
    os.environ.get(
        "WIKIDATA_DUMP_PATH",
        "/data/latest-all.json.bz2"
    )
)


def init_db(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candidate_pairs (
            source_qid TEXT NOT NULL,
            target_qid TEXT NOT NULL,
            mention_count INTEGER NOT NULL,
            PRIMARY KEY (source_qid, target_qid)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candidate_qids (
            qid TEXT PRIMARY KEY
        )
    """)
    conn.execute("CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT)")
    conn.commit()

def meta_get(conn, key):
    row = conn.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    return row[0] if row else None

def meta_set(conn, key, value):
    conn.execute("INSERT OR REPLACE INTO metadata(key,value) VALUES (?,?)", (key, str(value)))
    conn.commit()

def load_candidate_pairs(client, conn):
    init_db(conn)
    if meta_get(conn, "candidate_pairs_loaded") == "1":
        count = conn.execute("SELECT COUNT(*) FROM candidate_pairs").fetchone()[0]
        if count == EXPECTED_CANDIDATE_PAIR_COUNT:
            print(f"Candidate pairs already loaded: {count:,}")
            return

    keys = list_parquet_keys(client, CANDIDATE_PREFIX)
    if not keys:
        raise RuntimeError(f"No candidate Parquet files found under s3://{BUCKET}/{CANDIDATE_PREFIX}")

    for n, key in enumerate(keys, 1):
        table = read_parquet_s3(client, key)
        required = {"source_qid", "target_qid", "mention_count"}
        missing = required - set(table.column_names)
        if missing:
            raise ValueError(f"{key} missing columns: {sorted(missing)}")
        rows = zip(
            table["source_qid"].to_pylist(),
            table["target_qid"].to_pylist(),
            table["mention_count"].to_pylist()
        )
        conn.executemany(
            "INSERT OR IGNORE INTO candidate_pairs VALUES (?,?,?)", rows
        )
        conn.commit()
        if n % 10 == 0:
            print(f"Loaded candidate files: {n:,}/{len(keys):,}")

    count = conn.execute("SELECT COUNT(*) FROM candidate_pairs").fetchone()[0]
    if count != EXPECTED_CANDIDATE_PAIR_COUNT:
        raise RuntimeError(
            f"Candidate pair count mismatch: expected {EXPECTED_CANDIDATE_PAIR_COUNT:,}, "
            f"loaded {count:,}. Check candidate dataset and EXPECTED_CANDIDATE_PAIR_COUNT."
        )

    conn.execute("""
        INSERT OR IGNORE INTO candidate_qids(qid)
        SELECT source_qid FROM candidate_pairs
        UNION
        SELECT target_qid FROM candidate_pairs
    """)
    conn.commit()
    meta_set(conn, "candidate_pairs_loaded", "1")
    qcount = conn.execute("SELECT COUNT(*) FROM candidate_qids").fetchone()[0]
    print(f"Candidate pairs: {count:,}; unique QIDs: {qcount:,}")

def get_dump_identity(client):
    head = client.head_object(Bucket=BUCKET, Key=WIKIDATA_KEY)
    return {"etag": head.get("ETag", "").strip('"'), "size": head["ContentLength"]}

def claim_entity_id(statement):
    snak = (statement.get("mainsnak") or {})
    if snak.get("snaktype") != "value":
        return None
    dv = (snak.get("datavalue") or {}).get("value")
    if not isinstance(dv, dict):
        return None
    if dv.get("entity-type") not in ("item", "property"):
        return None
    return dv.get("id")

def make_relationship(candidate_source, candidate_target, mention_count,
                      direction, subject, prop, obj, statement):
    return {
        "candidate_source_qid": candidate_source,
        "candidate_target_qid": candidate_target,
        "candidate_mention_count": int(mention_count),
        "relationship_direction": direction,
        "subject_qid": subject,
        "property_id": prop,
        "object_qid": obj,
        "statement_id": statement.get("id"),
        "rank": statement.get("rank"),
        "qualifiers_json": json_compact(statement.get("qualifiers") or {}),
        "references_json": json_compact(statement.get("references") or []),
    }

def flush_outputs(client, relationship_buffer, label_buffer,
                  relationship_index, label_index):
    if relationship_buffer:
        key = f"{STAGING_PREFIX}part-{relationship_index:08d}.parquet"
        write_records_s3(client, key, relationship_buffer, STAGING_SCHEMA)
        print(f"Uploaded {len(relationship_buffer):,} statements -> {key}")
        relationship_index += 1
    if label_buffer:
        key = f"{LABELS_PREFIX}part-{label_index:08d}.parquet"
        write_records_s3(client, key, label_buffer, LABEL_SCHEMA)
        print(f"Uploaded {len(label_buffer):,} labels -> {key}")
        label_index += 1
    return relationship_index, label_index

def main():
    ensure_local_dir()
    client = s3_client()
    conn = sqlite3.connect(EXTRACT_DB)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=FILE")
    load_candidate_pairs(client, conn)

    identity = get_dump_identity(client)
    checkpoint = get_json_s3(client, CHECKPOINT_KEY)
    if checkpoint:
        if checkpoint.get("dump_identity") != identity:
            raise RuntimeError("The Wikidata dump ETag/size differs from the checkpoint. Use a fresh output prefix.")
        if checkpoint.get("pipeline_version") != PIPELINE_VERSION:
            raise RuntimeError("Pipeline version differs from checkpoint. Use a fresh output prefix.")
        entity_count = int(checkpoint["entity_count"])
        relationship_index = int(checkpoint["relationship_batch_index"])
        label_index = int(checkpoint["label_batch_index"])
        print(f"Resuming after {entity_count:,} Wikidata entities")
    else:
        entity_count = relationship_index = label_index = 0
        print("Starting extraction from the beginning")

    if not LOCAL_DUMP_PATH.is_file():
        raise FileNotFoundError(
            f"Local Wikidata dump not found: {LOCAL_DUMP_PATH}"
        )

    local_size = LOCAL_DUMP_PATH.stat().st_size

    if local_size != identity["size"]:
        raise RuntimeError(
            f"Local dump size mismatch: expected {identity['size']:,} bytes, "
            f"found {local_size:,} bytes."
        )

    print(f"Reading local Wikidata dump: {LOCAL_DUMP_PATH}")
    print(f"Dump size: {local_size:,} bytes")

    decompressed = bz2.BZ2File(LOCAL_DUMP_PATH, "rb")

    relationship_buffer = []
    label_buffer = []
    processed = 0

    try:
        for entity in ijson.items(decompressed, "item"):
            processed += 1

            # Report progress while replaying previously processed entities.
            if processed <= entity_count:
                if processed % 100_000 == 0:
                    print(
                        f"Resuming: skipping previously processed entities "
                        f"{processed:,}/{entity_count:,}",
                        flush=True,
                    )
                continue

            # Normal extraction starts here.

            qid = entity.get("id")
            if not isinstance(qid, str):
                continue

            is_candidate = conn.execute(
                "SELECT 1 FROM candidate_qids WHERE qid=?", (qid,)
            ).fetchone() is not None

            # Candidate item labels plus labels for every property entity.
            if (qid.startswith("Q") and is_candidate) or qid.startswith("P"):
                label_row = extract_labels(entity)
                if label_row["entity_id"]:
                    label_buffer.append(label_row)

            # Only item subjects can match our QID-to-QID candidate pairs.
            if qid.startswith("Q") and is_candidate:
                claims = entity.get("claims") or {}
                for prop, statements in claims.items():
                    if not prop.startswith("P"):
                        continue
                    for statement in statements or []:
                        object_qid = claim_entity_id(statement)
                        if not object_qid or not object_qid.startswith("Q"):
                            continue

                        outgoing = conn.execute(
                            "SELECT target_qid, mention_count FROM candidate_pairs "
                            "WHERE source_qid=? AND target_qid=?",
                            (qid, object_qid)
                        ).fetchone()
                        if outgoing:
                            relationship_buffer.append(make_relationship(
                                qid, object_qid, outgoing[1], "same",
                                qid, prop, object_qid, statement
                            ))

                        incoming = conn.execute(
                            "SELECT source_qid, mention_count FROM candidate_pairs "
                            "WHERE source_qid=? AND target_qid=?",
                            (object_qid, qid)
                        ).fetchone()
                        if incoming:
                            relationship_buffer.append(make_relationship(
                                object_qid, qid, incoming[1], "reverse",
                                qid, prop, object_qid, statement
                            ))

            if processed % 10_000 == 0:
                print(
                    f"Entities scanned: {processed:,}; "
                    f"new relationships buffered: {len(relationship_buffer):,}; "
                    f"labels buffered: {len(label_buffer):,}"
                )

            if processed % ENTITY_CHECKPOINT_INTERVAL == 0:
                relationship_index, label_index = flush_outputs(
                    client, relationship_buffer, label_buffer,
                    relationship_index, label_index
                )
                relationship_buffer.clear()
                label_buffer.clear()
                checkpoint = {
                    "pipeline_version": PIPELINE_VERSION,
                    "dump_identity": identity,
                    "entity_count": processed,
                    "relationship_batch_index": relationship_index,
                    "label_batch_index": label_index,
                }
                put_json_s3(client, CHECKPOINT_KEY, checkpoint)
                print(f"Checkpoint saved at entity {processed:,}")

        # Final partial batch
        relationship_index, label_index = flush_outputs(
            client, relationship_buffer, label_buffer,
            relationship_index, label_index
        )
        final_checkpoint = {
            "pipeline_version": PIPELINE_VERSION,
            "dump_identity": identity,
            "entity_count": processed,
            "relationship_batch_index": relationship_index,
            "label_batch_index": label_index,
        }
        put_json_s3(client, CHECKPOINT_KEY, final_checkpoint)
        put_json_s3(client, COMPLETE_KEY, {
            **final_checkpoint,
            "status": "complete",
            "staging_files": len(list_parquet_keys(client, STAGING_PREFIX)),
            "label_files": len(list_parquet_keys(client, LABELS_PREFIX)),
        })
        print("Extraction completed successfully.")
    finally:
        decompressed.close()
        conn.close()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nInterrupted. Restarting will resume from the last saved checkpoint.")
        sys.exit(130)
