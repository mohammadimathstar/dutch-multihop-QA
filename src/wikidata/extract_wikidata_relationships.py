
import bz2
import json
import logging
import sqlite3
from collections import defaultdict
from pathlib import Path

import boto3
import ijson
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pyarrow.fs as pafs
from decimal import Decimal


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET = "dump-download-wikimedia-bucket"
AWS_REGION = "eu-central-1"

# Full Wikidata dump
WIKIDATA_KEY = "raw/wikidata/latest-all.json.bz2"

# Wikipedia-derived candidate pairs
CANDIDATE_PREFIX = (
    "processed/wikidata/nl/"
    "wikipedia-candidates-20261001/candidate-pairs/"
)

# Output
OUTPUT_PREFIX = (
    "processed/wikidata/nl/"
    "wikidata-relationships-20261001/"
)

STAGING_PREFIX = OUTPUT_PREFIX + "staging/"
RELATIONSHIP_PREFIX = OUTPUT_PREFIX + "relationships/"
CHECKPOINT_KEY = OUTPUT_PREFIX + "_checkpoint.json"

# Local storage
LOCAL_DIR = Path("data/temp/wikidata")
SQLITE_PATH = LOCAL_DIR / "relationship-extraction.sqlite"
TEMP_DIR = LOCAL_DIR / "temp"

# Processing parameters
CANDIDATE_BATCH_SIZE = 100_000
OUTPUT_BATCH_SIZE = 10_000
ENTITY_CHECKPOINT_INTERVAL = 50_000
LABEL_COMMIT_INTERVAL = 10_000

# S3 streaming
S3_READ_CHUNK_SIZE = 8 * 1024 * 1024

# Start from scratch only when explicitly requested.
# If False, an existing checkpoint will be used.
RESET_RUN = False


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# AWS
# ============================================================

s3 = boto3.client(
    "s3",
    region_name=AWS_REGION,
)

s3fs = pafs.S3FileSystem(
    region=AWS_REGION,
)


# ============================================================
# LOCAL STORAGE
# ============================================================

def prepare_local_storage():
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    TEMP_DIR.mkdir(parents=True, exist_ok=True)


def cleanup_file(path):
    try:
        if path.exists():
            path.unlink()
    except OSError as exc:
        logger.warning(
            "Could not delete temporary file %s: %s",
            path,
            exc,
        )


def cleanup_database_files():
    for path in LOCAL_DIR.glob(
        SQLITE_PATH.name + "*"
    ):
        cleanup_file(path)


def cleanup_temp_directory():
    for path in TEMP_DIR.iterdir():
        if path.is_file():
            cleanup_file(path)


# ============================================================
# S3 UTILITIES
# ============================================================

def list_s3_parquet_files(prefix):
    paginator = s3.get_paginator("list_objects_v2")

    result = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if key.endswith(".parquet"):
                result.append(key)

    return sorted(result)


def delete_s3_prefix(prefix):
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix,
    ):
        objects = [
            {"Key": obj["Key"]}
            for obj in page.get("Contents", [])
        ]

        if objects:
            s3.delete_objects(
                Bucket=BUCKET,
                Delete={"Objects": objects},
            )


def upload_file(local_path, key):
    s3.upload_file(
        str(local_path),
        BUCKET,
        key,
    )


def save_checkpoint(data):
    s3.put_object(
        Bucket=BUCKET,
        Key=CHECKPOINT_KEY,
        Body=json.dumps(data).encode("utf-8"),
        ContentType="application/json",
    )


def load_checkpoint():
    try:
        response = s3.get_object(
            Bucket=BUCKET,
            Key=CHECKPOINT_KEY,
        )

        return json.loads(
            response["Body"].read().decode("utf-8")
        )

    except s3.exceptions.NoSuchKey:
        return None

    except Exception as exc:
        # Some S3-compatible responses expose a missing key
        # through a generic ClientError.
        if getattr(exc, "response", {}).get(
            "Error", {}
        ).get("Code") in ("NoSuchKey", "404"):
            return None

        raise


def open_wikidata_stream():
    """
    Open the compressed Wikidata dump directly from S3.

    The entire dump is never downloaded to local storage.
    """

    response = s3.get_object(
        Bucket=BUCKET,
        Key=WIKIDATA_KEY,
    )

    compressed_stream = response["Body"]

    decompressed_stream = bz2.BZ2File(
        compressed_stream,
        mode="rb",
    )

    return compressed_stream, decompressed_stream


# ============================================================
# SQLITE DATABASE
# ============================================================

def initialize_database():
    """
    Create:
      candidate_pairs:
          Original directed Wikipedia candidate pairs.

      labels:
          English and Dutch labels for candidate entities
          and Wikidata properties.
    """

    conn = sqlite3.connect(SQLITE_PATH)

    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=FILE")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS candidate_pairs (
            source_qid TEXT NOT NULL,
            target_qid TEXT NOT NULL,
            mention_count INTEGER NOT NULL,
            PRIMARY KEY (source_qid, target_qid)
        )
    """)

    conn.execute("""
        CREATE INDEX IF NOT EXISTS
        idx_candidate_target
        ON candidate_pairs(target_qid)
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS labels (
            entity_id TEXT PRIMARY KEY,
            label_en TEXT,
            label_nl TEXT
        )
    """)

    conn.commit()

    return conn


def load_candidate_pairs(conn):
    """
    Load the Wikipedia candidate-pair dataset into SQLite.

    This operation is performed only once per run.
    The database is retained locally for checkpoint recovery.
    """

    count = conn.execute(
        "SELECT COUNT(*) FROM candidate_pairs"
    ).fetchone()[0]

    if count > 0:
        logger.info(
            "Candidate pairs already loaded: %d",
            count,
        )
        return

    logger.info("Loading candidate pairs from S3...")

    dataset_path = f"{BUCKET}/{CANDIDATE_PREFIX}"

    dataset = ds.dataset(
        dataset_path,
        filesystem=s3fs,
        format="parquet",
    )

    scanner = dataset.scanner(
        columns=[
            "source_qid",
            "target_qid",
            "mention_count",
        ],
        batch_size=CANDIDATE_BATCH_SIZE,
    )

    cursor = conn.cursor()

    total = 0

    for batch in scanner.to_batches():

        rows = list(zip(
            batch.column("source_qid").to_pylist(),
            batch.column("target_qid").to_pylist(),
            batch.column("mention_count").to_pylist(),
        ))

        cursor.executemany("""
            INSERT OR IGNORE INTO candidate_pairs
            VALUES (?, ?, ?)
        """, rows)

        conn.commit()

        total += len(rows)

        logger.info(
            "Loaded %d candidate-pair rows",
            total,
        )

    logger.info(
        "Finished loading candidate pairs."
    )


def load_candidate_qids(conn):
    """
    Load unique candidate QIDs into a Python set.

    This allows us to avoid querying SQLite for labels
    of every entity in the full Wikidata dump.
    """

    logger.info("Loading candidate entity IDs...")

    result = set()

    cursor = conn.execute("""
        SELECT source_qid FROM candidate_pairs
        UNION
        SELECT target_qid FROM candidate_pairs
    """)

    while True:
        rows = cursor.fetchmany(100_000)

        if not rows:
            break

        result.update(row[0] for row in rows)

    logger.info(
        "Loaded %d unique candidate entities",
        len(result),
    )

    return result


# ============================================================
# LABEL EXTRACTION
# ============================================================

def extract_label(entity, language):
    labels = entity.get("labels", {})

    language_data = labels.get(language)

    if not language_data:
        return None

    return language_data.get("value")


def save_labels(conn, entity, entity_id, label_buffer):
    """
    Store labels only for:
      - Candidate Q entities.
      - Wikidata P properties.

    We do not need labels for unrelated entities.
    """

    if not (
        entity_id.startswith("Q")
        or entity_id.startswith("P")
    ):
        return

    label_en = extract_label(entity, "en")
    label_nl = extract_label(entity, "nl")

    if label_en is None and label_nl is None:
        return

    label_buffer.append((
        entity_id,
        label_en,
        label_nl,
    ))


def flush_labels(conn, label_buffer):
    if not label_buffer:
        return

    conn.executemany("""
        INSERT INTO labels (
            entity_id,
            label_en,
            label_nl
        )
        VALUES (?, ?, ?)

        ON CONFLICT(entity_id)
        DO UPDATE SET
            label_en = excluded.label_en,
            label_nl = excluded.label_nl
    """, label_buffer)

    conn.commit()

    label_buffer.clear()


# ============================================================
# CANDIDATE LOOKUPS
# ============================================================

def get_candidate_neighbors(conn, qid):
    """
    For a current Wikidata subject QID, retrieve:

      outgoing:
          Candidate pairs where current QID is source.

      incoming:
          Candidate pairs where current QID is target.

    The mention count is retained for each original
    Wikipedia candidate direction.
    """

    outgoing = {
        row[0]: row[1]
        for row in conn.execute("""
            SELECT target_qid, mention_count
            FROM candidate_pairs
            WHERE source_qid = ?
        """, (qid,))
    }

    incoming = {
        row[0]: row[1]
        for row in conn.execute("""
            SELECT source_qid, mention_count
            FROM candidate_pairs
            WHERE target_qid = ?
        """, (qid,))
    }

    return outgoing, incoming


# ============================================================
# STATEMENT EXTRACTION
# ============================================================

def get_object_qid(statement):
    """
    Return the QID of a Wikidata entity-valued main snak.

    Literal values and non-entity values are ignored.
    """

    mainsnak = statement.get("mainsnak", {})

    if mainsnak.get("snaktype") != "value":
        return None

    datavalue = mainsnak.get("datavalue")

    if not datavalue:
        return None

    value = datavalue.get("value", {})

    if not isinstance(value, dict):
        return None

    object_id = value.get("id")

    if (
        isinstance(object_id, str)
        and object_id.startswith("Q")
        and object_id[1:].isdigit()
    ):
        return object_id

    return None


def json_default(obj):
    if isinstance(obj, Decimal):
        if obj == obj.to_integral_value():
            return int(obj)
        return float(obj)

    raise TypeError(
        f"Object of type {obj.__class__.__name__} "
        "is not JSON serializable"
    )


def json_string(value):
    if value is None:
        return None

    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=json_default,
    )


def create_relationship_record(
    candidate_source,
    candidate_target,
    mention_count,
    direction,
    subject_qid,
    property_id,
    object_qid,
    statement,
):
    """
    Preserve the original Wikidata statement structure
    while connecting it to the Wikipedia candidate pair.
    """

    return {
        "candidate_source_qid": candidate_source,
        "candidate_target_qid": candidate_target,
        "candidate_mention_count": mention_count,

        "relationship_direction": direction,

        "subject_qid": subject_qid,
        "property_id": property_id,
        "object_qid": object_qid,

        "statement_id": statement.get("id"),
        "rank": statement.get("rank"),

        "qualifiers_json": json_string(
            statement.get("qualifiers")
        ),

        "references_json": json_string(
            statement.get("references")
        ),
    }


def extract_entity_relationships(
    entity,
    conn,
    candidate_qids,
    records,
    label_buffer,
):
    """
    Process one Wikidata entity.

    Only candidate entities are inspected for statements.
    """

    entity_id = entity.get("id")

    if not isinstance(entity_id, str):
        return

    save_labels(
        conn,
        entity,
        entity_id,
        label_buffer,
    )

    if not entity_id.startswith("Q"):
        return

    if entity_id not in candidate_qids:
        return

    outgoing, incoming = get_candidate_neighbors(
        conn,
        entity_id,
    )

    if not outgoing and not incoming:
        return

    claims = entity.get("claims", {})

    for property_id, statements in claims.items():

        if not property_id.startswith("P"):
            continue

        for statement in statements:

            object_qid = get_object_qid(statement)

            if object_qid is None:
                continue

            # ----------------------------------------------
            # Direction 1:
            # Original Wikipedia candidate direction
            #
            # Candidate: current subject -> object
            # Wikidata:  current subject -> object
            # ----------------------------------------------

            if object_qid in outgoing:

                records.append(
                    create_relationship_record(
                        candidate_source=entity_id,
                        candidate_target=object_qid,
                        mention_count=outgoing[object_qid],
                        direction="same",
                        subject_qid=entity_id,
                        property_id=property_id,
                        object_qid=object_qid,
                        statement=statement,
                    )
                )

            # ----------------------------------------------
            # Direction 2:
            # Reverse of the original Wikipedia direction
            #
            # Candidate: object -> current subject
            # Wikidata:  current subject -> object
            # ----------------------------------------------

            if object_qid in incoming:

                records.append(
                    create_relationship_record(
                        candidate_source=object_qid,
                        candidate_target=entity_id,
                        mention_count=incoming[object_qid],
                        direction="reverse",
                        subject_qid=entity_id,
                        property_id=property_id,
                        object_qid=object_qid,
                        statement=statement,
                    )
                )


# ============================================================
# STAGING OUTPUT
# ============================================================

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


def flush_relationship_records(
    records,
    batch_index,
):
    """
    Write one intermediate Parquet batch, upload to S3,
    and delete the local file.

    Deterministic filenames make reprocessing after an
    interrupted upload safe: the same batch is overwritten.
    """

    if not records:
        return batch_index

    table = pa.Table.from_pylist(
        records,
        schema=STAGING_SCHEMA,
    )

    local_path = (
        TEMP_DIR /
        f"staging-{batch_index:08d}.parquet"
    )

    output_key = (
        STAGING_PREFIX +
        f"part-{batch_index:08d}.parquet"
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
        cleanup_file(local_path)

    logger.info(
        "Uploaded staging batch %d (%d statements)",
        batch_index,
        len(records),
    )

    records.clear()

    return batch_index + 1


# ============================================================
# CHECKPOINTED DUMP PROCESSING
# ============================================================

def process_wikidata_dump(
    conn,
    candidate_qids,
    checkpoint,
):
    """
    Stream the full compressed Wikidata dump.

    Resume behavior:
      - Reopens the dump from the beginning.
      - Skips entities already covered by the checkpoint.
      - Continues with the next staging batch.

    Completed S3 staging batches are not duplicated.
    """

    entity_count = 0
    batch_index = 0

    if checkpoint:
        entity_count = checkpoint.get(
            "entity_count",
            0,
        )

        batch_index = checkpoint.get(
            "batch_index",
            0,
        )

    logger.info(
        "Starting dump processing. "
        "Entities to skip: %d. Next batch: %d",
        entity_count,
        batch_index,
    )

    records = []
    label_buffer = []

    processed_since_checkpoint = 0

    compressed_stream, decompressed_stream = (
        open_wikidata_stream()
    )

    try:

        for entity in ijson.items(
            decompressed_stream,
            "item",
        ):

            # ----------------------------------------------
            # Resume from previous checkpoint
            # ----------------------------------------------

            if entity_count < (
                checkpoint.get("entity_count", 0)
                if checkpoint else 0
            ):
                entity_count += 1
                continue

            entity_count += 1
            processed_since_checkpoint += 1

            extract_entity_relationships(
                entity=entity,
                conn=conn,
                candidate_qids=candidate_qids,
                records=records,
                label_buffer=label_buffer,
            )

            # ----------------------------------------------
            # Flush relationship records
            # ----------------------------------------------

            if len(records) >= OUTPUT_BATCH_SIZE:

                batch_index = flush_relationship_records(
                    records,
                    batch_index,
                )

            # ----------------------------------------------
            # Periodic checkpoint
            # ----------------------------------------------

            if (
                processed_since_checkpoint
                >= ENTITY_CHECKPOINT_INTERVAL
            ):

                flush_labels(
                    conn,
                    label_buffer,
                )

                batch_index = flush_relationship_records(
                    records,
                    batch_index,
                )

                checkpoint_data = {
                    "phase": "extract",
                    "entity_count": entity_count,
                    "batch_index": batch_index,
                }

                save_checkpoint(checkpoint_data)

                processed_since_checkpoint = 0

                logger.info(
                    "Checkpoint saved. "
                    "Entities processed: %d; "
                    "staging batches: %d",
                    entity_count,
                    batch_index,
                )

            # ----------------------------------------------
            # Periodic label commits
            # ----------------------------------------------

            elif (
                len(label_buffer)
                >= LABEL_COMMIT_INTERVAL
            ):

                flush_labels(
                    conn,
                    label_buffer,
                )

            # ----------------------------------------------
            # Progress
            # ----------------------------------------------

            if entity_count % 100_000 == 0:

                logger.info(
                    "Processed %d Wikidata entities; "
                    "%d relationship batches uploaded",
                    entity_count,
                    batch_index,
                )

        # --------------------------------------------------
        # Final flush
        # --------------------------------------------------

        flush_labels(
            conn,
            label_buffer,
        )

        batch_index = flush_relationship_records(
            records,
            batch_index,
        )

        save_checkpoint({
            "phase": "enrich",
            "entity_count": entity_count,
            "batch_index": batch_index,
            "enrich_index": 0,
        })

        logger.info(
            "Wikidata dump processing completed. "
            "Entities: %d; relationship batches: %d",
            entity_count,
            batch_index,
        )

    finally:
        decompressed_stream.close()
        compressed_stream.close()


# ============================================================
# LABEL LOOKUP
# ============================================================

def lookup_labels(conn, entity_ids):
    """
    Retrieve labels in batches to stay within SQLite's
    SQL variable limit.
    """

    unique_ids = list(set(
        entity_id
        for entity_id in entity_ids
        if entity_id
    ))

    result = {}

    for start in range(0, len(unique_ids), 500):

        chunk = unique_ids[start:start + 500]

        placeholders = ",".join(
            "?" for _ in chunk
        )

        query = f"""
            SELECT entity_id, label_en, label_nl
            FROM labels
            WHERE entity_id IN ({placeholders})
        """

        for entity_id, label_en, label_nl in conn.execute(
            query,
            chunk,
        ):

            result[entity_id] = (
                label_en,
                label_nl,
            )

    return result


# ============================================================
# FINAL OUTPUT ENRICHMENT
# ============================================================

def enrich_staging_file(
    conn,
    staging_key,
    output_index,
):
    """
    Add English and Dutch labels to a staging Parquet file.
    Upload the enriched final dataset to S3.
    """

    s3_path = f"{BUCKET}/{staging_key}"

    table = pq.read_table(
        s3_path,
        filesystem=s3fs,
    )

    subjects = table["subject_qid"].to_pylist()
    properties = table["property_id"].to_pylist()
    objects = table["object_qid"].to_pylist()

    entity_ids = (
        subjects +
        properties +
        objects
    )

    labels = lookup_labels(
        conn,
        entity_ids,
    )

    subject_en = []
    subject_nl = []

    property_en = []
    property_nl = []

    object_en = []
    object_nl = []

    for qid in subjects:
        en, nl = labels.get(qid, (None, None))
        subject_en.append(en)
        subject_nl.append(nl)

    for pid in properties:
        en, nl = labels.get(pid, (None, None))
        property_en.append(en)
        property_nl.append(nl)

    for qid in objects:
        en, nl = labels.get(qid, (None, None))
        object_en.append(en)
        object_nl.append(nl)

    table = table.append_column(
        "subject_label_en",
        pa.array(subject_en, type=pa.string()),
    )

    table = table.append_column(
        "subject_label_nl",
        pa.array(subject_nl, type=pa.string()),
    )

    table = table.append_column(
        "property_label_en",
        pa.array(property_en, type=pa.string()),
    )

    table = table.append_column(
        "property_label_nl",
        pa.array(property_nl, type=pa.string()),
    )

    table = table.append_column(
        "object_label_en",
        pa.array(object_en, type=pa.string()),
    )

    table = table.append_column(
        "object_label_nl",
        pa.array(object_nl, type=pa.string()),
    )

    local_path = (
        TEMP_DIR /
        f"relationships-{output_index:08d}.parquet"
    )

    output_key = (
        RELATIONSHIP_PREFIX +
        f"part-{output_index:08d}.parquet"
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
        cleanup_file(local_path)

    logger.info(
        "Uploaded enriched relationship part %d (%d records)",
        output_index,
        table.num_rows,
    )


def enrich_all_staging_files(conn, checkpoint):
    """
    Read intermediate files, add bilingual labels,
    and upload final relationship Parquet files.

    Enrichment is checkpointed separately.
    """

    staging_files = list_s3_parquet_files(
        STAGING_PREFIX
    )

    logger.info(
        "Found %d staging files",
        len(staging_files),
    )

    start_index = 0

    if checkpoint:
        start_index = checkpoint.get(
            "enrich_index",
            0,
        )

    for index in range(
        start_index,
        len(staging_files),
    ):

        enrich_staging_file(
            conn=conn,
            staging_key=staging_files[index],
            output_index=index,
        )

        # The output filename is deterministic.
        # If interrupted before this checkpoint, the
        # corresponding output file is safely overwritten.

        save_checkpoint({
            "phase": "enrich",
            "entity_count": checkpoint.get(
                "entity_count", 0
            ),
            "batch_index": len(staging_files),
            "enrich_index": index + 1,
        })

        cleanup_temp_directory()

    logger.info(
        "All relationship files enriched successfully."
    )


# ============================================================
# INITIALIZATION AND RESET
# ============================================================

def reset_everything():
    logger.warning("RESET_RUN=True: starting from scratch.")

    delete_s3_prefix(STAGING_PREFIX)
    delete_s3_prefix(RELATIONSHIP_PREFIX)

    s3.delete_object(
        Bucket=BUCKET,
        Key=CHECKPOINT_KEY,
    )

    cleanup_database_files()
    cleanup_temp_directory()


def check_resume_state(checkpoint):
    """
    A checkpoint is useful only if its local SQLite database
    is still available.
    """

    if checkpoint and not SQLITE_PATH.exists():
        raise RuntimeError(
            "An S3 checkpoint exists, but the local SQLite "
            "database is missing. The run cannot resume safely. "
            "Set RESET_RUN=True to restart from scratch."
        )

    if not checkpoint:

        existing_stage = list_s3_parquet_files(
            STAGING_PREFIX
        )

        existing_output = list_s3_parquet_files(
            RELATIONSHIP_PREFIX
        )

        if existing_stage or existing_output:
            raise RuntimeError(
                "Output files exist but no checkpoint was found. "
                "Inspect the previous run or set RESET_RUN=True."
            )


# ============================================================
# MAIN
# ============================================================

def main():

    prepare_local_storage()
    cleanup_temp_directory()

    logger.info("=" * 60)
    logger.info("WIKIDATA RELATIONSHIP EXTRACTION")
    logger.info("=" * 60)

    logger.info(
        "Input: s3://%s/%s",
        BUCKET,
        WIKIDATA_KEY,
    )

    logger.info(
        "Candidates: s3://%s/%s",
        BUCKET,
        CANDIDATE_PREFIX,
    )

    logger.info(
        "Output: s3://%s/%s",
        BUCKET,
        RELATIONSHIP_PREFIX,
    )

    # --------------------------------------------------------
    # 1. Optional reset
    # --------------------------------------------------------

    if RESET_RUN:
        reset_everything()

    # --------------------------------------------------------
    # 2. Load checkpoint
    # --------------------------------------------------------

    checkpoint = load_checkpoint()

    if checkpoint and checkpoint.get("phase") == "complete":
        logger.info(
            "This extraction has already completed."
        )
        return

    check_resume_state(checkpoint)

    # --------------------------------------------------------
    # 3. Initialize database
    # --------------------------------------------------------

    conn = initialize_database()

    try:

        load_candidate_pairs(conn)

        candidate_qids = load_candidate_qids(conn)

        # ----------------------------------------------------
        # 4. Extract matching statements
        # ----------------------------------------------------

        if not checkpoint or checkpoint.get("phase") == "extract":

            process_wikidata_dump(
                conn=conn,
                candidate_qids=candidate_qids,
                checkpoint=checkpoint,
            )

            checkpoint = load_checkpoint()

        # ----------------------------------------------------
        # 5. Enrich labels
        # ----------------------------------------------------

        if checkpoint.get("phase") == "enrich":

            enrich_all_staging_files(
                conn=conn,
                checkpoint=checkpoint,
            )

        # ----------------------------------------------------
        # 6. Mark completion
        # ----------------------------------------------------

        save_checkpoint({
            "phase": "complete",
        })

        logger.info("=" * 60)
        logger.info("PROCESSING COMPLETED SUCCESSFULLY")
        logger.info("=" * 60)

        logger.info(
            "Final output: s3://%s/%s",
            BUCKET,
            RELATIONSHIP_PREFIX,
        )

        # ----------------------------------------------------
        # 7. Remove intermediate S3 staging data
        # ----------------------------------------------------

        delete_s3_prefix(STAGING_PREFIX)

    finally:
        conn.close()

    # --------------------------------------------------------
    # 8. Remove local database after successful completion
    # --------------------------------------------------------

    if load_checkpoint().get("phase") == "complete":
        cleanup_database_files()
        cleanup_temp_directory()

        logger.info(
            "Local SQLite database and temporary files removed."
        )


if __name__ == "__main__":
    main()
