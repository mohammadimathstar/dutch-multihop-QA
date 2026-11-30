
from __future__ import annotations

import bz2
import gzip
import json
import os
from functools import lru_cache
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import boto3
from boto3.s3.transfer import TransferConfig
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from lxml import etree

from .parser import (
    HyperlinkCandidate,
    SentenceSegmenter,
    WikipediaParser,
    normalize_wikipedia_title,
)


# ============================================================
# Configuration
# ============================================================

AWS_REGION = "eu-central-1"
BUCKET = "dump-download-wikimedia-bucket"

# Input dumps
WIKIPEDIA_XML_KEY = (
    "raw/wikipedia/nl/"
    "nlwiki-20261001-pages-articles-multistream.xml.bz2"
)

WIKIPEDIA_DUMP_LOCAL = Path(
    "data/raw/wikipedia/nl/"
    "nlwiki-20261001-pages-articles-multistream.xml.bz2"
)

PAGE_PROPS_KEY = (
    "raw/wikipedia/nl/"
    "nlwiki-20261001-page_props.sql.gz"
)

# Output locations
OUTPUT_PREFIX = "processed/wikipedia/nl/links-20261001-v2"

TITLE_INDEX_LOCAL = Path(
    "data/temp/nlwiki-20261001-title-index-v2.sqlite"
)

TITLE_INDEX_S3_KEY = (
    "processed/indexes/wikipedia/nl/"
    "nlwiki-20261001-title-index-v2.sqlite"
)



CHECKPOINT_DIR = Path("checkpoints/wikipedia_nl_links_v2")

# Processing settings
SPACY_MODEL = "nl_core_news_sm"
BATCH_SIZE = 100_000  # Lower memory use; adjust after measuring RAM.
PROGRESS_INTERVAL = 100_000
INDEX_COMMIT_SIZE = 100_000
CHECKPOINT_EVERY_PAGES = 10_000

MEDIAWIKI_NS = "{http://www.mediawiki.org/xml/export-0.11/}"


# ============================================================
# S3 client
# ============================================================

def get_s3_client():
    """Create the S3 client used by the processing pipeline."""
    return boto3.client(
        "s3",
        region_name=AWS_REGION,
    )


# ============================================================
# QID mapping
# ============================================================

# Matches page_props rows of the form:
# (page_id, 'wikibase_item', 'Q123', NULL)
#
# This handles whitespace variations but assumes the SQL dump
# retains this four-field tuple structure.
QID_RE = re.compile(
    rb"\(\s*(\d+)\s*,\s*"
    rb"'wikibase_item'\s*,\s*"
    rb"'(Q[1-9]\d*)'\s*,\s*"
    rb"NULL\s*\)"
)


@dataclass
class QIDMappingStats:
    """Statistics collected while extracting page-to-QID mappings."""

    matched_rows: int = 0
    unique_page_ids: int = 0
    duplicate_rows: int = 0


def load_qid_mapping(
    s3,
    bucket: str,
    key: str,
    min_expected_mappings: int = 1,
) -> dict[int, str]:
    """
    Load the Wikipedia page ID -> Wikidata QID mapping.

    The compressed page_props SQL dump is streamed directly from S3.
    Identical duplicate rows are counted; conflicting QIDs for the
    same page ID cause an error.
    """

    print(f"Loading QID mapping from s3://{bucket}/{key}")

    response = s3.get_object(Bucket=bucket, Key=key)
    body = response["Body"]

    page_id_to_qid: dict[int, str] = {}
    stats = QIDMappingStats()

    try:
        with gzip.GzipFile(fileobj=body, mode="rb") as gz:
            for line_number, line in enumerate(gz, start=1):
                for match in QID_RE.finditer(line):
                    page_id = int(match.group(1))
                    qid = match.group(2).decode("ascii")

                    stats.matched_rows += 1
                    previous_qid = page_id_to_qid.get(page_id)

                    if previous_qid is not None:
                        if previous_qid != qid:
                            raise ValueError(
                                f"Conflicting QIDs for page ID {page_id}: "
                                f"{previous_qid} vs {qid}; SQL line {line_number}"
                            )

                        stats.duplicate_rows += 1
                        continue

                    page_id_to_qid[page_id] = qid

    finally:
        body.close()

    stats.unique_page_ids = len(page_id_to_qid)

    print("\nQID mapping statistics")
    print("-" * 50)
    print(f"Matched SQL rows     : {stats.matched_rows:,}")
    print(f"Unique page IDs      : {stats.unique_page_ids:,}")
    print(f"Identical duplicates: {stats.duplicate_rows:,}")

    if stats.unique_page_ids < min_expected_mappings:
        raise RuntimeError(
            f"Only {stats.unique_page_ids:,} QID mappings found; "
            f"expected at least {min_expected_mappings:,}. "
            "Check the S3 key and SQL dump format."
        )

    return page_id_to_qid


def download_wikipedia_dump(
    s3,
    bucket: str,
    key: str,
    local_path: Path,
) -> Path:
    """To download wikipedia dump in your local machine."""
    
    local_path.parent.mkdir(parents=True, exist_ok=True)

    # Get the expected size from S3.
    response = s3.head_object(
        Bucket=bucket,
        Key=key,
    )
    expected_size = response["ContentLength"]

    # Reuse an existing complete download.
    if local_path.exists():
        actual_size = local_path.stat().st_size

        if actual_size == expected_size:
            print(
                f"Using existing Wikipedia dump: "
                f"{local_path} ({actual_size:,} bytes)"
            )
            return local_path

        print(
            "Existing local dump has an incorrect size. "
            "Downloading again..."
        )
        local_path.unlink()

    transfer_config = TransferConfig(
        multipart_threshold=64 * 1024 * 1024,
        multipart_chunksize=64 * 1024 * 1024,
        max_concurrency=4,
        use_threads=True,
    )

    print("Downloading Wikipedia dump from S3...")
    print(f"Expected size: {expected_size / (1024**3):.2f} GB")

    s3.download_file(
        bucket,
        key,
        str(local_path),
        Config=transfer_config,
    )

    actual_size = local_path.stat().st_size

    if actual_size != expected_size:
        raise RuntimeError(
            f"Downloaded file size mismatch: "
            f"expected {expected_size:,}, got {actual_size:,}"
        )

    print(
        f"Download completed successfully: "
        f"{actual_size / (1024**3):.2f} GB"
    )

    return local_path


# ============================================================
# Wikipedia XML streaming
# ============================================================

def iter_wikipedia_pages(
    s3,
    bucket: str,
    key: str,
) -> Iterator:
    local_path = download_wikipedia_dump(
        s3=s3,
        bucket=bucket,
        key=key,
        local_path=WIKIPEDIA_DUMP_LOCAL,
    )

    print(f"Reading local Wikipedia dump: {local_path}")

    with bz2.open(local_path, mode="rb") as compressed_file:

        context = etree.iterparse(
            compressed_file,
            events=("end",),
            tag=f"{MEDIAWIKI_NS}page",
            huge_tree=True,
        )

        for _, page in context:
            yield page

            # Free memory after the consumer finishes processing.
            page.clear()

            while page.getprevious() is not None:
                del page.getparent()[0]

def iter_wikipedia_pages_s3(
    s3,
    bucket: str,
    key: str,
) -> Iterator[etree._Element]:
    """
    Stream individual page elements from a compressed Wikipedia XML dump.

    The S3 object is decompressed incrementally. Processed XML elements
    are cleared to keep memory usage under control.

    The yielded page must be processed before requesting the next page,
    because it is cleared when iteration resumes.
    """

    print(f"Streaming Wikipedia dump: s3://{bucket}/{key}")

    response = s3.get_object(Bucket=bucket, Key=key)
    body = response["Body"]
    bz2_stream = bz2.BZ2File(body, mode="rb")

    try:
        context = etree.iterparse(
            bz2_stream,
            events=("end",),
            tag=f"{MEDIAWIKI_NS}page",
            huge_tree=True,
        )

        for _, page in context:
            yield page

            # Release the processed page and preceding siblings.
            page.clear()

            parent = page.getparent()
            if parent is not None:
                while page.getprevious() is not None:
                    del parent[0]

    finally:
        bz2_stream.close()
        body.close()


# ============================================================
# Wikipedia page metadata
# ============================================================

def extract_page_metadata(page):
    """
    Extract metadata from a Wikipedia XML page.

    Returns:
        (page_id, title, wikitext, revision_id)

    Only main-namespace articles (namespace 0) are included.
    Returns None for pages without the required metadata.
    """

    ns = page.find(f"{MEDIAWIKI_NS}ns")
    page_id_el = page.find(f"{MEDIAWIKI_NS}id")
    title_el = page.find(f"{MEDIAWIKI_NS}title")

    if (
        ns is None
        or ns.text != "0"
        or page_id_el is None
        or title_el is None
        or not title_el.text
    ):
        return None

    revision = page.find(f"{MEDIAWIKI_NS}revision")
    if revision is None:
        return None

    revision_id_el = revision.find(f"{MEDIAWIKI_NS}id")
    text_el = revision.find(f"{MEDIAWIKI_NS}text")

    page_id = int(page_id_el.text)
    title = title_el.text

    revision_id = (
        int(revision_id_el.text)
        if revision_id_el is not None and revision_id_el.text
        else None
    )

    wikitext = (
        text_el.text
        if text_el is not None and text_el.text
        else ""
    )

    return page_id, title, wikitext, revision_id


# ============================================================
# SQLite title index
# ============================================================

TITLE_INDEX_SCHEMA_VERSION = 2
REDIRECT_MAX_HOPS = 20
REDIRECT_RESOLUTION_COMMIT_SIZE = 10_000


def lookup_page_id(
    conn: sqlite3.Connection,
    title: str,
) -> int | None:
    """Find the original Wikipedia page ID for a normalized title."""

    normalized_title = normalize_wikipedia_title(title)

    if not normalized_title:
        return None

    result = conn.execute(
        """
        SELECT page_id
        FROM pages
        WHERE title_key = ?
        """,
        (normalized_title,),
    ).fetchone()

    return result[0] if result else None


def lookup_target_info(
    conn: sqlite3.Connection,
    title: str,
) -> tuple[int, int | None, str | None, str] | None:
    """
    Return original and precomputed canonical page information.

    Result:
        (original_page_id, canonical_page_id,
         canonical_title_key, resolution_status)

    A row is returned even if the target exists but its redirect
    could not be resolved. A missing title returns None.
    """

    normalized_title = normalize_wikipedia_title(title)

    if not normalized_title:
        return None

    return conn.execute(
        """
        SELECT
            page_id,
            canonical_page_id,
            canonical_title_key,
            resolution_status
        FROM pages
        WHERE title_key = ?
        """,
        (normalized_title,),
    ).fetchone()


def resolve_redirect(
    conn: sqlite3.Connection,
    page_id: int,
    max_hops: int = REDIRECT_MAX_HOPS,
) -> tuple[int, str] | None:
    """
    Read the precomputed canonical destination for a page.

    Kept for compatibility with the redirect test and other callers.
    Redirect traversal is performed once during index construction.
    """

    result = conn.execute(
        """
        SELECT canonical_page_id, canonical_title_key, resolution_status
        FROM pages
        WHERE page_id = ?
        """,
        (page_id,),
    ).fetchone()

    if result is None:
        return None

    canonical_page_id, canonical_title, status = result

    if status != "resolved":
        return None

    return canonical_page_id, canonical_title


def precompute_canonical_pages(
    conn: sqlite3.Connection,
    max_hops: int = REDIRECT_MAX_HOPS,
    commit_size: int = REDIRECT_RESOLUTION_COMMIT_SIZE,
) -> dict[str, int]:
    """
    Resolve every redirect once and store its canonical destination.

    Normal pages point to themselves. Redirect pages point directly
    to their final non-redirect destination. Missing targets, cycles,
    and overlong chains remain explicitly marked as unresolved.

    Uses the unique index on pages.page_id and the primary keys on
    redirects.source_page_id and pages.title_key.
    """

    print("Precomputing canonical destinations...")

    # Normal, non-redirect pages are canonical destinations themselves.
    conn.execute(
        """
        UPDATE pages
        SET
            canonical_page_id = page_id,
            canonical_title_key = title_key,
            resolution_status = 'resolved'
        WHERE NOT EXISTS (
            SELECT 1
            FROM redirects
            WHERE redirects.source_page_id = pages.page_id
        )
        """
    )
    conn.commit()

    counts = {
        "resolved_redirects": 0,
        "missing_target": 0,
        "cycle": 0,
        "max_hops": 0,
    }

    cursor = conn.execute(
        "SELECT source_page_id FROM redirects ORDER BY source_page_id"
    )

    processed = 0

    while True:
        rows = cursor.fetchmany(10_000)
        if not rows:
            break

        for (source_page_id,) in rows:
            # Another chain may already have resolved this redirect.
            existing = conn.execute(
                """
                SELECT resolution_status
                FROM pages
                WHERE page_id = ?
                """,
                (source_page_id,),
            ).fetchone()

            if existing and existing[0] != "pending":
                continue

            path: list[int] = []
            visited: set[int] = set()
            current_page_id = source_page_id
            final_result: tuple[int, str] | None = None
            failure_status: str | None = None

            for hop in range(max_hops + 1):
                if current_page_id in visited:
                    failure_status = "cycle"
                    break

                visited.add(current_page_id)
                path.append(current_page_id)

                current = conn.execute(
                    """
                    SELECT
                        canonical_page_id,
                        canonical_title_key,
                        resolution_status
                    FROM pages
                    WHERE page_id = ?
                    """,
                    (current_page_id,),
                ).fetchone()

                if current is None:
                    failure_status = "missing_target"
                    break

                canonical_id, canonical_title, status = current

                # Reuse a result already computed for another redirect chain.
                if status == "resolved":
                    final_result = (canonical_id, canonical_title)
                    break

                redirect = conn.execute(
                    """
                    SELECT target_title_key
                    FROM redirects
                    WHERE source_page_id = ?
                    """,
                    (current_page_id,),
                ).fetchone()

                if redirect is None:
                    # A non-redirect page should already have been initialized.
                    # This branch protects against inconsistent index contents.
                    failure_status = "missing_target"
                    break

                target = conn.execute(
                    """
                    SELECT page_id
                    FROM pages
                    WHERE title_key = ?
                    """,
                    (redirect[0],),
                ).fetchone()

                if target is None:
                    failure_status = "missing_target"
                    break

                current_page_id = target[0]

                if hop == max_hops:
                    failure_status = "max_hops"
                    break

            if final_result is not None:
                canonical_id, canonical_title = final_result
                conn.executemany(
                    """
                    UPDATE pages
                    SET
                        canonical_page_id = ?,
                        canonical_title_key = ?,
                        resolution_status = 'resolved'
                    WHERE page_id = ?
                    """,
                    [
                        (canonical_id, canonical_title, path_page_id)
                        for path_page_id in path
                    ],
                )
                counts["resolved_redirects"] += len(path)
            else:
                status = failure_status or "max_hops"
                conn.executemany(
                    """
                    UPDATE pages
                    SET
                        canonical_page_id = NULL,
                        canonical_title_key = NULL,
                        resolution_status = ?
                    WHERE page_id = ?
                    """,
                    [(status, path_page_id) for path_page_id in path],
                )
                counts[status] += len(path)

            processed += 1

            if processed % commit_size == 0:
                conn.commit()
                print(
                    f"Redirects examined: {processed:,} | "
                    f"Resolved: {counts['resolved_redirects']:,} | "
                    f"Unresolved: "
                    f"{counts['missing_target'] + counts['cycle'] + counts['max_hops']:,}"
                )

    conn.commit()

    # Any remaining pending rows indicate a malformed or incomplete index.
    pending = conn.execute(
        """
        SELECT COUNT(*)
        FROM pages
        WHERE resolution_status = 'pending'
        """
    ).fetchone()[0]

    if pending:
        raise RuntimeError(
            f"{pending:,} pages still have pending redirect resolution."
        )

    print("\nRedirect resolution statistics")
    print("-" * 50)
    print(f"Resolved redirect paths : {counts['resolved_redirects']:,}")
    print(f"Missing targets         : {counts['missing_target']:,}")
    print(f"Redirect cycles         : {counts['cycle']:,}")
    print(f"Exceeded maximum hops   : {counts['max_hops']:,}")

    return counts


def validate_title_index(path: Path) -> int:
    """Validate schema version, required tables, indexes and database integrity."""

    conn = sqlite3.connect(path)

    try:
        integrity = conn.execute("PRAGMA integrity_check").fetchone()

        if integrity is None or integrity[0] != "ok":
            raise RuntimeError("SQLite index failed integrity check.")

        schema_version = conn.execute("PRAGMA user_version").fetchone()[0]
        if schema_version != TITLE_INDEX_SCHEMA_VERSION:
            raise RuntimeError(
                f"Unsupported title-index schema version: {schema_version}; "
                f"expected {TITLE_INDEX_SCHEMA_VERSION}."
            )

        tables = {
            row[0]
            for row in conn.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type = 'table'
                """
            ).fetchall()
        }

        required_tables = {"pages", "redirects"}
        if not required_tables.issubset(tables):
            raise RuntimeError(
                f"SQLite index is missing tables: {required_tables - tables}"
            )

        page_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(pages)")
        }
        required_columns = {
            "title_key",
            "page_id",
            "canonical_page_id",
            "canonical_title_key",
            "resolution_status",
        }

        if not required_columns.issubset(page_columns):
            raise RuntimeError(
                f"Pages table is missing columns: "
                f"{required_columns - page_columns}"
            )

        page_count = conn.execute(
            "SELECT COUNT(*) FROM pages"
        ).fetchone()[0]

        if page_count == 0:
            raise RuntimeError("SQLite title index is empty.")

        unresolved_pending = conn.execute(
            """
            SELECT COUNT(*)
            FROM pages
            WHERE resolution_status = 'pending'
            """
        ).fetchone()[0]

        if unresolved_pending:
            raise RuntimeError(
                f"Index contains {unresolved_pending:,} pending pages."
            )

        return page_count

    finally:
        conn.close()


def build_title_index(
    s3,
    bucket: str,
    xml_key: str,
    sqlite_path: Path,
    batch_size: int = INDEX_COMMIT_SIZE,
) -> int:
    """
    Build a version-2 SQLite index.

    pages:
        original title -> original page ID + precomputed canonical page

    redirects:
        redirect source page ID -> destination title

    Redirect chains are resolved after all pages and redirects are loaded.
    """

    sqlite_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = sqlite_path.with_suffix(
        sqlite_path.suffix + ".building"
    )

    if temporary_path.exists():
        temporary_path.unlink()

    conn = sqlite3.connect(temporary_path)

    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA temp_store = MEMORY")

        conn.execute(
            f"PRAGMA user_version = {TITLE_INDEX_SCHEMA_VERSION}"
        )

        conn.execute(
            """
            CREATE TABLE pages (
                title_key TEXT PRIMARY KEY,
                page_id INTEGER NOT NULL UNIQUE,
                canonical_page_id INTEGER,
                canonical_title_key TEXT,
                resolution_status TEXT NOT NULL DEFAULT 'pending'
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE redirects (
                source_page_id INTEGER PRIMARY KEY,
                target_title_key TEXT NOT NULL
            )
            """
        )

        page_batch = []
        redirect_batch = []

        pages_processed = 0
        redirects_processed = 0

        print("Building SQLite title and redirect indexes...")

        for page in iter_wikipedia_pages(s3, bucket, xml_key):
            metadata = extract_page_metadata(page)

            if metadata is None:
                continue

            page_id, title, _, _ = metadata
            title_key = normalize_wikipedia_title(title)

            if not title_key:
                continue

            page_batch.append((title_key, page_id))
            pages_processed += 1

            redirect_el = page.find(f"{MEDIAWIKI_NS}redirect")

            if redirect_el is not None:
                redirect_title = redirect_el.get("title")
                target_title_key = normalize_wikipedia_title(
                    redirect_title
                )

                if target_title_key:
                    redirect_batch.append(
                        (page_id, target_title_key)
                    )
                    redirects_processed += 1

            if len(page_batch) >= batch_size:
                conn.executemany(
                    """
                    INSERT OR REPLACE INTO pages (
                        title_key,
                        page_id
                    )
                    VALUES (?, ?)
                    """,
                    page_batch,
                )

                if redirect_batch:
                    conn.executemany(
                        """
                        INSERT OR REPLACE INTO redirects (
                            source_page_id,
                            target_title_key
                        )
                        VALUES (?, ?)
                        """,
                        redirect_batch,
                    )

                conn.commit()
                page_batch.clear()
                redirect_batch.clear()

            if pages_processed % 100_000 == 0:
                print(
                    f"Pages indexed: {pages_processed:,} | "
                    f"Redirects found: {redirects_processed:,}"
                )

        if page_batch:
            conn.executemany(
                """
                INSERT OR REPLACE INTO pages (
                    title_key,
                    page_id
                )
                VALUES (?, ?)
                """,
                page_batch,
            )

        if redirect_batch:
            conn.executemany(
                """
                INSERT OR REPLACE INTO redirects (
                    source_page_id,
                    target_title_key
                )
                VALUES (?, ?)
                """,
                redirect_batch,
            )

        conn.commit()

        # Redirect resolution requires efficient page_id lookups.
        # page_id is UNIQUE, so SQLite has already created its index.
        precompute_canonical_pages(conn)

        indexed_count = conn.execute(
            "SELECT COUNT(*) FROM pages"
        ).fetchone()[0]

        redirect_count = conn.execute(
            "SELECT COUNT(*) FROM redirects"
        ).fetchone()[0]

        conn.execute("PRAGMA optimize")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("PRAGMA journal_mode = DELETE")

    except Exception:
        conn.close()

        for suffix in ("", "-wal", "-shm"):
            candidate = Path(str(temporary_path) + suffix)
            if candidate.exists():
                candidate.unlink()

        raise

    else:
        conn.close()

    # Publish only a completely built database.
    os.replace(temporary_path, sqlite_path)

    print("\nTitle index statistics")
    print("-" * 50)
    print(f"Pages processed      : {pages_processed:,}")
    print(f"Unique titles indexed: {indexed_count:,}")
    print(f"Redirects indexed    : {redirect_count:,}")

    return indexed_count


def load_title_index(
    s3,
    bucket: str,
    xml_key: str,
    index_key: str,
    local_path: Path,
) -> sqlite3.Connection:
    """
    Load a schema-v2 title index.

    Priority:
      1. Valid local index.
      2. Valid S3 index.
      3. Build a new index from the XML dump.

    Older schema versions are rejected and rebuilt.
    """

    local_path.parent.mkdir(parents=True, exist_ok=True)

    if local_path.exists():
        try:
            count = validate_title_index(local_path)
            print(
                f"Using local title index v{TITLE_INDEX_SCHEMA_VERSION} "
                f"({count:,} titles)."
            )
            return sqlite3.connect(local_path)

        except (sqlite3.Error, RuntimeError):
            print("Local index is outdated or invalid; replacing it.")
            local_path.unlink()

    temporary_path = local_path.with_suffix(
        local_path.suffix + ".download"
    )

    try:
        s3.head_object(Bucket=bucket, Key=index_key)
        print("Found title index in S3. Downloading...")

        try:
            s3.download_file(
                bucket,
                index_key,
                str(temporary_path),
            )

            count = validate_title_index(temporary_path)
            os.replace(temporary_path, local_path)

            print(
                f"Downloaded valid title index v{TITLE_INDEX_SCHEMA_VERSION} "
                f"({count:,} titles)."
            )

            return sqlite3.connect(local_path)

        except (sqlite3.Error, RuntimeError):
            print(
                "S3 index is outdated or invalid. "
                "A new index will be built."
            )

    except ClientError as error:
        status = error.response.get(
            "ResponseMetadata", {}
        ).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")

        if status != 404 and code not in ("404", "NoSuchKey"):
            raise

        print("No title index found in S3.")

    finally:
        if temporary_path.exists():
            temporary_path.unlink()

    build_title_index(
        s3=s3,
        bucket=bucket,
        xml_key=xml_key,
        sqlite_path=local_path,
    )

    count = validate_title_index(local_path)

    print("Uploading new title index to S3...")
    s3.upload_file(
        str(local_path),
        bucket,
        index_key,
    )

    print(f"Title index ready: {count:,} titles")

    return sqlite3.connect(local_path)


# ============================================================
# Candidate serialization and Parquet output
# ============================================================


def candidate_to_dict(
    candidate: HyperlinkCandidate,
) -> dict:
    """Convert a hyperlink candidate into a Parquet-compatible dictionary."""

    return {
        "source_page_id": candidate.source_page_id,
        "source_title": candidate.source_title,
        "source_qid": candidate.source_qid,

        # Original link destination
        "target_title": candidate.target_title,
        "target_page_id": candidate.target_page_id,

        # Canonical destination after redirect resolution
        "resolved_target_title": candidate.resolved_target_title,
        "resolved_target_page_id": candidate.resolved_target_page_id,

        # QID of canonical destination
        "target_qid": candidate.target_qid,

        "anchor_text": candidate.anchor_text,

        "paragraph_id": candidate.paragraph_id,
        "paragraph_text": candidate.paragraph_text,

        "sentence_id": candidate.sentence_id,
        "sentence_text": candidate.sentence_text,

        "mention_start": candidate.mention_start,
        "mention_end": candidate.mention_end,

        "sentence_start": candidate.sentence_start,
        "sentence_end": candidate.sentence_end,

        "revision_id": candidate.revision_id,
    }


def write_candidates_to_s3(
    s3,
    candidates: list[HyperlinkCandidate],
    bucket: str,
    output_prefix: str,
    part_number: int,
) -> None:
    """
    Write a candidate batch to a local Parquet checkpoint and upload it.

    The local file is deleted only after a successful S3 upload.
    """

    if not candidates:
        return

    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    filename = f"part-{part_number:06d}.parquet"
    local_path = CHECKPOINT_DIR / filename

    rows = [candidate_to_dict(candidate) for candidate in candidates]
    table = pa.Table.from_pylist(rows)

    pq.write_table(
        table,
        local_path,
        compression="zstd",
    )

    # Read the file back to catch basic write problems before upload.
    verified_rows = pq.read_metadata(local_path).num_rows

    if verified_rows != len(candidates):
        raise RuntimeError(
            f"Parquet verification failed for {filename}: "
            f"expected {len(candidates)}, found {verified_rows}."
        )

    output_key = f"{output_prefix}/{filename}"

    print(
        f"Uploading {filename} ({verified_rows:,} rows) "
        f"to s3://{bucket}/{output_key}"
    )

    try:
        s3.upload_file(
            str(local_path),
            bucket,
            output_key,
        )

    except Exception:
        print(f"Upload failed. Local checkpoint retained: {local_path}")
        raise

    local_path.unlink()
    print(f"Upload successful; removed local file {filename}.")


# ============================================================
# Wikipedia parsing and candidate extraction
# ============================================================

def _checkpoint_key(output_prefix: str) -> str:
    return f"{output_prefix.rstrip('/')}/_checkpoint.json"


def _output_has_parquet_parts(s3, bucket: str, output_prefix: str) -> bool:
    """Return True if this output prefix already contains Parquet parts."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{output_prefix.rstrip('/')}/"):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".parquet"):
                return True
    return False


def load_processing_checkpoint(
    s3,
    bucket: str,
    output_prefix: str,
    wikipedia_key: str,
) -> dict:
    """Load the S3 checkpoint, or initialize a clean run.

    Existing Parquet parts without a checkpoint are rejected deliberately:
    the old pipeline uploaded batches in the middle of a page, so a safe
    resume position cannot be inferred from the part number alone.
    """
    key = _checkpoint_key(output_prefix)

    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        state = json.loads(response["Body"].read().decode("utf-8"))
        response["Body"].close()

        if state.get("wikipedia_key") != wikipedia_key:
            raise RuntimeError(
                "Checkpoint belongs to a different Wikipedia dump. "
                f"Expected {wikipedia_key!r}, found {state.get('wikipedia_key')!r}."
            )
        if state.get("output_prefix") != output_prefix:
            raise RuntimeError("Checkpoint output prefix does not match this run.")
        if state.get("checkpoint_version") != 1:
            raise RuntimeError("Unsupported checkpoint version.")

        print(
            "Resuming from S3 checkpoint: "
            f"last_page_id={state.get('last_completed_page_id')}, "
            f"next_part={state.get('next_part_number')}"
        )
        return state

    except ClientError as error:
        code = error.response.get("Error", {}).get("Code")
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status != 404 and code not in ("404", "NoSuchKey", "NotFound"):
            raise

    if _output_has_parquet_parts(s3, bucket, output_prefix):
        raise RuntimeError(
            f"Found existing Parquet files under s3://{bucket}/{output_prefix}, "
            "but no S3 checkpoint exists. The previous implementation did not "
            "save page-level progress, so automatically resuming those files "
            "could skip or duplicate records. Do not append from a guessed part "
            "number. Use a new output prefix for a clean run, or perform a "
            "one-time recovery of the old output before enabling resume."
        )

    print("No checkpoint found. Starting a new extraction run.")
    return {
        "checkpoint_version": 1,
        "wikipedia_key": wikipedia_key,
        "output_prefix": output_prefix,
        "last_completed_page_id": None,
        "next_part_number": 0,
        "pages_processed": 0,
        "pages_with_links": 0,
        "links_processed": 0,
        "pages_failed": 0,
        "completed": False,
    }


def save_processing_checkpoint(
    s3,
    bucket: str,
    output_prefix: str,
    state: dict,
) -> None:
    """Persist progress only after all data for the page is uploaded."""
    key = _checkpoint_key(output_prefix)
    payload = json.dumps(state, ensure_ascii=False, indent=2).encode("utf-8")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        ContentType="application/json",
    )
    print(
        "Checkpoint saved: "
        f"page_id={state['last_completed_page_id']}, "
        f"pages={state['pages_processed']:,}, "
        f"next_part={state['next_part_number']}"
    )


def parse_wikipedia(
    s3,
    bucket: str,
    wikipedia_key: str,
    title_index_conn: sqlite3.Connection,
    page_id_to_qid: dict[int, str],
    output_prefix: str,
    batch_size: int = BATCH_SIZE,
) -> None:
    """Extract hyperlink candidates with page-level, S3-backed resumption.

    A checkpoint is committed only at a page boundary and only after the
    current Parquet batch (if any) has uploaded successfully. The batch is
    never split across pages, so changing batch_size between restarts is safe.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be a positive integer")

    print("\nParsing Wikipedia and enriching candidates with QIDs.")
    print(f"Input : s3://{bucket}/{wikipedia_key}")
    print(f"Output: s3://{bucket}/{output_prefix}")

    state = load_processing_checkpoint(
        s3=s3,
        bucket=bucket,
        output_prefix=output_prefix,
        wikipedia_key=wikipedia_key,
    )

    if state.get("completed"):
        print("This extraction is already marked complete in S3. Nothing to do.")
        return

    last_completed_page_id = state.get("last_completed_page_id")
    resume_marker_found = last_completed_page_id is None

    segmenter = SentenceSegmenter(
        model_name=SPACY_MODEL,
        use_parser=False,
    )
    parser = WikipediaParser(sentence_segmenter=segmenter)

    batch: list[HyperlinkCandidate] = []
    part_number = int(state.get("next_part_number", 0))

    pages_processed = int(state.get("pages_processed", 0))
    pages_with_links = int(state.get("pages_with_links", 0))
    links_processed = int(state.get("links_processed", 0))
    pages_failed = int(state.get("pages_failed", 0))
    pages_since_checkpoint = 0

    @lru_cache(maxsize=100_000)
    def cached_target_lookup(normalized_title: str):
        if not normalized_title:
            return None
        return title_index_conn.execute(
            """
            SELECT page_id, canonical_page_id, canonical_title_key,
                   resolution_status
            FROM pages
            WHERE title_key = ?
            """,
            (normalized_title,),
        ).fetchone()

    for page in iter_wikipedia_pages(s3, bucket, wikipedia_key):
        metadata = extract_page_metadata(page)
        if metadata is None:
            continue

        page_id, title, wikitext, revision_id = metadata

        # Find the exact checkpoint page in dump order. Do not assume page IDs
        # are monotonically ordered in the XML dump.
        if not resume_marker_found:
            if page_id == last_completed_page_id:
                resume_marker_found = True
                print(
                    f"Found checkpoint page {page_id} ({title}); "
                    "continuing with the next article."
                )
            continue

        pages_processed += 1
        pages_since_checkpoint += 1
        source_qid = page_id_to_qid.get(page_id)

        try:
            candidates = parser.parse_page(
                page_id=page_id,
                title=title,
                wikitext=wikitext,
                source_qid=source_qid,
                revision_id=revision_id,
            )
        except Exception as exc:
            pages_failed += 1
            print(
                f"Error parsing page {page_id} ({title}): "
                f"{type(exc).__name__}: {exc}"
            )
            candidates = []

        if candidates:
            pages_with_links += 1

        # Process the entire article before deciding whether to flush. This
        # keeps each Parquet part boundary at a page boundary.
        for candidate in candidates:
            normalized_target_title = normalize_wikipedia_title(
                candidate.target_title
            )
            target_info = cached_target_lookup(normalized_target_title)

            if target_info is not None:
                (
                    original_page_id,
                    canonical_page_id,
                    canonical_title,
                    resolution_status,
                ) = target_info
                candidate.target_page_id = original_page_id

                if resolution_status == "resolved":
                    candidate.resolved_target_page_id = canonical_page_id
                    candidate.resolved_target_title = canonical_title
                    candidate.target_qid = page_id_to_qid.get(canonical_page_id)
                else:
                    candidate.resolved_target_page_id = None
                    candidate.resolved_target_title = None
                    candidate.target_qid = None
            else:
                candidate.target_page_id = None
                candidate.resolved_target_page_id = None
                candidate.resolved_target_title = None
                candidate.target_qid = None

            batch.append(candidate)
            links_processed += 1

        last_completed_page_id = page_id

        should_checkpoint = (
            len(batch) >= batch_size
            or pages_since_checkpoint >= CHECKPOINT_EVERY_PAGES
        )

        if should_checkpoint:
            # Upload first. If the checkpoint write then fails, the old
            # checkpoint remains authoritative and this part number is reused
            # (overwritten) when the same pages are replayed.
            if batch:
                write_candidates_to_s3(
                    s3=s3,
                    candidates=batch,
                    bucket=bucket,
                    output_prefix=output_prefix,
                    part_number=part_number,
                )
                part_number += 1
                batch.clear()

            state.update({
                "last_completed_page_id": last_completed_page_id,
                "next_part_number": part_number,
                "pages_processed": pages_processed,
                "pages_with_links": pages_with_links,
                "links_processed": links_processed,
                "pages_failed": pages_failed,
                "completed": False,
            })
            save_processing_checkpoint(s3, bucket, output_prefix, state)
            pages_since_checkpoint = 0

        if pages_processed % PROGRESS_INTERVAL == 0:
            print(
                f"Pages processed: {pages_processed:,} | "
                f"Links: {links_processed:,} | "
                f"Failed pages: {pages_failed:,}"
            )

    if not resume_marker_found:
        raise RuntimeError(
            f"Checkpoint page ID {last_completed_page_id} was not found in "
            "the current Wikipedia dump. The dump may have changed, or the "
            "checkpoint may belong to another dump."
        )

    # Upload final remainder before marking the run complete.
    if batch:
        write_candidates_to_s3(
            s3=s3,
            candidates=batch,
            bucket=bucket,
            output_prefix=output_prefix,
            part_number=part_number,
        )
        part_number += 1
        batch.clear()

    state.update({
        "last_completed_page_id": last_completed_page_id,
        "next_part_number": part_number,
        "pages_processed": pages_processed,
        "pages_with_links": pages_with_links,
        "links_processed": links_processed,
        "pages_failed": pages_failed,
        "completed": True,
    })
    save_processing_checkpoint(s3, bucket, output_prefix, state)

    print("\nWikipedia processing finished")
    print("-" * 50)
    print(f"Pages processed      : {pages_processed:,}")
    print(f"Pages with links     : {pages_with_links:,}")
    print(f"Pages failed         : {pages_failed:,}")
    print(f"Links extracted      : {links_processed:,}")
    print(f"Parquet parts written: {part_number:,}")
    print(f"Target lookup cache  : {cached_target_lookup.cache_info()}")
    print(f"Output: s3://{bucket}/{output_prefix}")


# ============================================================
# Tests
# ============================================================


def test_lookup_query_plan(conn: sqlite3.Connection) -> None:
    """Verify that title and page-ID lookups use indexes."""

    print("\nSQLite query-plan checks")
    print("-" * 60)

    queries = [
        (
            "Title lookup",
            """
            EXPLAIN QUERY PLAN
            SELECT page_id
            FROM pages
            WHERE title_key = ?
            """,
            ("Amsterdam",),
        ),
        (
            "Page-ID lookup",
            """
            EXPLAIN QUERY PLAN
            SELECT canonical_page_id, canonical_title_key
            FROM pages
            WHERE page_id = ?
            """,
            (975,),
        ),
    ]

    for label, sql, params in queries:
        print(f"\n{label}:")
        for row in conn.execute(sql, params).fetchall():
            print("  ", row)



def test_qid_regex() -> None:
    """Test the QID extraction regex against representative SQL rows."""

    sample_sql = b"""
    INSERT INTO `page_props` VALUES
    (123,'wikibase_item','Q42',NULL),
    (456, 'wikibase_item', 'Q90', NULL),
    (789,  'wikibase_item' ,  'Q1234' , NULL);
    """

    result = {
        int(match.group(1)): match.group(2).decode("ascii")
        for match in QID_RE.finditer(sample_sql)
    }

    expected = {
        123: "Q42",
        456: "Q90",
        789: "Q1234",
    }

    assert result == expected, f"Unexpected result: {result}"
    print("QID regex test passed.")


def test_title_index(s3) -> None:
    """Test title-index loading and lookups for several known articles."""

    conn = load_title_index(
        s3=s3,
        bucket=BUCKET,
        xml_key=WIKIPEDIA_XML_KEY,
        index_key=TITLE_INDEX_S3_KEY,
        local_path=TITLE_INDEX_LOCAL,
    )

    try:
        test_titles = [
            "Nederland",
            "Amsterdam",
            "België",
            "Duitsland",
        ]

        print("\nTitle lookup tests:")

        for title in test_titles:
            page_id = lookup_page_id(conn, title)
            print(f"{title}: {page_id}")

    finally:
        conn.close()


def test_redirect_resolution(
    conn: sqlite3.Connection,
    page_id_to_qid: dict[int, str],
) -> None:
    """
    Test whether a known redirect and its destination
    resolve to the same canonical page.
    """

    test_titles = [
        "Londen (hoofdbetekenis)",
        "Londen",
    ]

    print("\nRedirect resolution test")
    print("-" * 60)

    for title in test_titles:

        original_page_id = lookup_page_id(conn, title)

        resolved = (
            resolve_redirect(conn, original_page_id)
            if original_page_id is not None
            else None
        )

        if resolved is None:
            status = conn.execute(
                """
                SELECT resolution_status
                FROM pages
                WHERE page_id = ?
                """,
                (original_page_id,),
            ).fetchone() if original_page_id is not None else None

            print(
                f"{title}: Could not resolve "
                f"(status={status[0] if status else 'not_found'})"
            )
            continue

        canonical_page_id, canonical_title = resolved
        qid = page_id_to_qid.get(canonical_page_id)

        print(f"Original title : {title}")
        print(f"Original ID    : {original_page_id}")
        print(f"Canonical title: {canonical_title}")
        print(f"Canonical ID   : {canonical_page_id}")
        print(f"QID            : {qid}")
        print("-" * 60)


# ============================================================
# Main pipeline
# ============================================================

def main() -> None:
    """Run the complete Dutch Wikipedia hyperlink extraction pipeline."""

    print("Dutch Wikipedia -> hyperlink candidates + QIDs")

    s3 = get_s3_client()

    # 1. Load the Wikipedia page ID -> Wikidata QID mapping.
    page_id_to_qid = load_qid_mapping(
        s3=s3,
        bucket=BUCKET,
        key=PAGE_PROPS_KEY,
    )

    # 2. Load or build the persistent title -> page ID index.
    title_index_conn = load_title_index(
        s3=s3,
        bucket=BUCKET,
        xml_key=WIKIPEDIA_XML_KEY,
        index_key=TITLE_INDEX_S3_KEY,
        local_path=TITLE_INDEX_LOCAL,
    )

    test_redirect_resolution(
        title_index_conn,
        page_id_to_qid,
    )
    test_lookup_query_plan(title_index_conn)

    try:
        # 3. Extract hyperlink candidates and enrich with QIDs.
        parse_wikipedia(
            s3=s3,
            bucket=BUCKET,
            wikipedia_key=WIKIPEDIA_XML_KEY,
            title_index_conn=title_index_conn,
            page_id_to_qid=page_id_to_qid,
            output_prefix=OUTPUT_PREFIX,
            batch_size=BATCH_SIZE,
        )

    finally:
        title_index_conn.close()


if __name__ == "__main__":
    # s3_client = get_s3_client()

    # Run individual tests while developing:
    # test_qid_regex()
    # test_title_index(s3_client)

    

    # Run the complete pipeline:
    main()

