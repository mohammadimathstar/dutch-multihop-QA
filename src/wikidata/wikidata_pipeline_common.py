"""Shared configuration and utilities for the Dutch Wikipedia/Wikidata pipeline."""
from __future__ import annotations
import json
import os
from pathlib import Path
import json
from pathlib import Path
from typing import Iterable

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import simplejson

BUCKET = "dump-download-wikimedia-bucket"
AWS_REGION = "eu-central-1"

WIKIDATA_KEY = "raw/wikidata/latest-all.json.bz2"
CANDIDATE_PREFIX = (
    "processed/wikidata/nl/"
    "wikipedia-candidates-20261001/candidate-pairs/"
)
# Use a new prefix while testing. Change this only when you are ready.
OUTPUT_PREFIX = (
    "processed/wikidata/nl/"
    "wikidata-relationships-20261001-v2/"
)

STAGING_PREFIX = OUTPUT_PREFIX + "staging/"
LABELS_PREFIX = OUTPUT_PREFIX + "labels/"
PROVISIONAL_PREFIX = OUTPUT_PREFIX + "enriched-provisional/"
RELATIONSHIP_PREFIX = OUTPUT_PREFIX + "relationships/"
CHECKPOINT_KEY = OUTPUT_PREFIX + "checkpoints/extraction.json"
COMPLETE_KEY = OUTPUT_PREFIX + "checkpoints/extraction-complete.json"

LOCAL_DIR = Path(
    os.environ.get(
        "WIKIDATA_PIPELINE_DIR",
        "data/temp/wikidata_relationship_pipeline",
    )
)
EXTRACT_DB = LOCAL_DIR / "extract.sqlite"
ENRICH_DB = LOCAL_DIR / "enrich.sqlite"

EXPECTED_CANDIDATE_PAIR_COUNT = 22_150_777
CANDIDATE_LOAD_BATCH_SIZE = 100_000
ENTITY_CHECKPOINT_INTERVAL = 100_000
PIPELINE_VERSION = "3.0"

STAGING_SCHEMA = pa.schema([
    ("candidate_source_qid", pa.string()),
    ("candidate_target_qid", pa.string()),
    ("candidate_mention_count", pa.int64()),
    ("relationship_direction", pa.string()),
    ("subject_qid", pa.string()),
    ("property_id", pa.string()),
    ("object_qid", pa.string()),
    ("statement_id", pa.string()),
    ("rank", pa.string()),
    ("qualifiers_json", pa.string()),
    ("references_json", pa.string()),
])

LABEL_SCHEMA = pa.schema([
    ("entity_id", pa.string()),
    ("label_en", pa.string()),
    ("label_nl", pa.string()),
])

FINAL_SCHEMA = pa.schema(list(STAGING_SCHEMA) + [
    pa.field("subject_label_en", pa.string()),
    pa.field("subject_label_nl", pa.string()),
    pa.field("property_label_en", pa.string()),
    pa.field("property_label_nl", pa.string()),
    pa.field("object_label_en", pa.string()),
    pa.field("object_label_nl", pa.string()),
])

from botocore.config import Config

def s3_client():
    config = Config(
        connect_timeout=30,
        read_timeout=600,
        retries={
            "max_attempts": 10,
            "mode": "adaptive",
        },
        tcp_keepalive=True,
        max_pool_connections=20,
    )

    return boto3.client(
        "s3",
        region_name=AWS_REGION,
        config=config,
    )

def list_parquet_keys(client, prefix: str) -> list[str]:
    paginator = client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                keys.append(key)
    return sorted(keys)

def read_parquet_s3(client, key: str) -> pa.Table:
    import io
    response = client.get_object(Bucket=BUCKET, Key=key)
    # boto3 StreamingBody is not seekable; Parquet readers need a seekable stream.
    return pq.read_table(io.BytesIO(response["Body"].read()))

def write_parquet_s3(client, key: str, table: pa.Table):
    import io
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd")
    buf.seek(0)
    client.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())

def write_records_s3(client, key: str, records: list[dict], schema: pa.Schema):
    if not records:
        return False
    table = pa.Table.from_pylist(records, schema=schema)
    write_parquet_s3(client, key, table)
    return True

def get_json_s3(client, key: str):
    try:
        obj = client.get_object(Bucket=BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except client.exceptions.NoSuchKey:
        return None
    except Exception as exc:
        # S3 returns a generic ClientError for missing keys.
        if "NoSuchKey" in str(exc) or "404" in str(exc):
            return None
        raise

def put_json_s3(client, key: str, value: dict):
    body = json.dumps(value, ensure_ascii=False, indent=2).encode("utf-8")
    client.put_object(
        Bucket=BUCKET, Key=key, Body=body,
        ContentType="application/json"
    )

def label_for_language(labels: dict, language: str):
    value = labels.get(language)
    if isinstance(value, dict):
        return value.get("value")
    return None

def extract_labels(entity: dict) -> dict:
    labels = entity.get("labels") or {}
    return {
        "entity_id": entity.get("id"),
        "label_en": label_for_language(labels, "en"),
        "label_nl": label_for_language(labels, "nl"),
    }

def json_compact(value) -> str:
    return simplejson.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        use_decimal=True,
    )

def ensure_local_dir():
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)

def iter_s3_parquet(client, prefix: str):
    for key in list_parquet_keys(client, prefix):
        yield key, read_parquet_s3(client, key)
