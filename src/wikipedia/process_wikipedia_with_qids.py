
from __future__ import annotations

import bz2
import gzip
import os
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
OUTPUT_PREFIX = "processed/wikipedia/nl/links-20261001"

TITLE_INDEX_LOCAL = Path(
    "data/temp/nlwiki-20261001-title-index.sqlite"
)

TITLE_INDEX_S3_KEY = (
    "processed/indexes/wikipedia/nl/"
    "nlwiki-20261001-title-index.sqlite"
)



CHECKPOINT_DIR = Path("checkpoints/wikipedia_nl_links")

# Processing settings
SPACY_MODEL = "nl_core_news_sm"
BATCH_SIZE = 100_000
PROGRESS_INTERVAL = 100_000
INDEX_COMMIT_SIZE = 100_000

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


def lookup_page_id(
    conn: sqlite3.Connection,
    title: str,
) -> int | None:
    """
    Find the original Wikipedia page ID for a title.
    Does not resolve redirects.
    """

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


def resolve_redirect(
    conn: sqlite3.Connection,
    page_id: int,
    max_hops: int = 20,
) -> tuple[int, str] | None:
    """
    Follow redirects until reaching a non-redirect page.

    Returns:
        (canonical_page_id, canonical_title)

    Returns None if:
        - a redirect destination cannot be found;
        - a redirect cycle is detected;
        - the maximum redirect depth is exceeded.
    """

    current_page_id = page_id
    visited = set()

    for _ in range(max_hops + 1):

        if current_page_id in visited:
            return None

        visited.add(current_page_id)

        redirect = conn.execute(
            """
            SELECT target_title_key
            FROM redirects
            WHERE source_page_id = ?
            """,
            (current_page_id,),
        ).fetchone()

        # We have reached a non-redirect page.
        if redirect is None:

            result = conn.execute(
                """
                SELECT title_key
                FROM pages
                WHERE page_id = ?
                LIMIT 1
                """,
                (current_page_id,),
            ).fetchone()

            if result is None:
                return None

            return current_page_id, result[0]

        target_title = redirect[0]

        result = conn.execute(
            """
            SELECT page_id
            FROM pages
            WHERE title_key = ?
            """,
            (target_title,),
        ).fetchone()

        if result is None:
            return None

        current_page_id = result[0]

    return None


def validate_title_index(path: Path) -> int:
    """
    Validate the SQLite title and redirect indexes.

    Returns the number of indexed titles.
    """

    conn = sqlite3.connect(path)

    try:
        integrity = conn.execute(
            "PRAGMA integrity_check"
        ).fetchone()

        if integrity is None or integrity[0] != "ok":
            raise RuntimeError(
                "SQLite index failed integrity check."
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
                f"SQLite index is missing tables: "
                f"{required_tables - tables}"
            )

        page_count = conn.execute(
            "SELECT COUNT(*) FROM pages"
        ).fetchone()[0]

        if page_count == 0:
            raise RuntimeError("SQLite title index is empty.")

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
    Build SQLite tables:

    pages:
        normalized title -> Wikipedia page ID

    redirects:
        redirect source page ID -> destination title

    Both tables are built from the same XML dump.
    """

    sqlite_path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = sqlite_path.with_suffix(
        sqlite_path.suffix + ".building"
    )

    if temporary_path.exists():
        temporary_path.unlink()

    conn = sqlite3.connect(temporary_path)

    try:
        conn.execute("""
            CREATE TABLE pages (
                title_key TEXT PRIMARY KEY,
                page_id INTEGER NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE redirects (
                source_page_id INTEGER PRIMARY KEY,
                target_title_key TEXT NOT NULL
            )
        """)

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

            # Extract redirect destination from XML.
            redirect_el = page.find(
                f"{MEDIAWIKI_NS}redirect"
            )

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

            # Flush both batches.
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

        # Flush remaining records.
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

        indexed_count = conn.execute(
            "SELECT COUNT(*) FROM pages"
        ).fetchone()[0]

        redirect_count = conn.execute(
            "SELECT COUNT(*) FROM redirects"
        ).fetchone()[0]

    except Exception:
        conn.close()

        if temporary_path.exists():
            temporary_path.unlink()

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
    Load a valid title + redirect index.

    Priority:
      1. Valid local index.
      2. Valid S3 index.
      3. Build a new index from the XML dump.

    Invalid old indexes are replaced.
    """

    local_path.parent.mkdir(parents=True, exist_ok=True)

    # 1. Try local index.
    if local_path.exists():
        try:
            count = validate_title_index(local_path)
            print(
                f"Using local title index "
                f"({count:,} titles)."
            )
            return sqlite3.connect(local_path)

        except (sqlite3.Error, RuntimeError):
            print("Local index is outdated or invalid.")
            local_path.unlink()

    # 2. Try downloading the S3 index.
    temporary_path = local_path.with_suffix(
        local_path.suffix + ".download"
    )

    try:
        s3.head_object(
            Bucket=bucket,
            Key=index_key,
        )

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
                f"Downloaded valid title index "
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

        code = error.response.get(
            "Error", {}
        ).get("Code")

        if status != 404 and code not in ("404", "NoSuchKey"):
            raise

        print("No title index found in S3.")

    finally:
        if temporary_path.exists():
            temporary_path.unlink()

    # 3. Build a new index.
    build_title_index(
        s3=s3,
        bucket=bucket,
        xml_key=xml_key,
        sqlite_path=local_path,
    )

    # Validate before uploading.
    count = validate_title_index(local_path)

    print("Uploading new title + redirect index to S3...")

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

def parse_wikipedia(
    s3,
    bucket: str,
    wikipedia_key: str,
    title_index_conn: sqlite3.Connection,
    page_id_to_qid: dict[int, str],
    output_prefix: str,
    batch_size: int = BATCH_SIZE,
) -> None:
    """
    Parse Dutch Wikipedia articles and extract hyperlink candidates.

    Each candidate is enriched with:
      - source page QID;
      - target page ID;
      - target page QID, when available.

    Candidates are written to S3 in Parquet batches.
    """

    print("\nParsing Wikipedia and enriching candidates with QIDs.")
    print(f"Input : s3://{bucket}/{wikipedia_key}")
    print(f"Output: s3://{bucket}/{output_prefix}")

    segmenter = SentenceSegmenter(
        model_name=SPACY_MODEL,
        use_parser=False,
    )

    parser = WikipediaParser(
        sentence_segmenter=segmenter,
    )

    batch: list[HyperlinkCandidate] = []

    part_number = 0
    pages_processed = 0
    pages_with_links = 0
    links_processed = 0
    pages_failed = 0

    for page in iter_wikipedia_pages(s3, bucket, wikipedia_key):
        metadata = extract_page_metadata(page)
        if metadata is None:
            continue

        page_id, title, wikitext, revision_id = metadata
        pages_processed += 1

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
            continue

        if candidates:
            pages_with_links += 1

        for candidate in candidates:
            # Step 1: Resolve the original hyperlink title.
            original_page_id = lookup_page_id(
                title_index_conn,
                candidate.target_title,
            )
            candidate.target_page_id = original_page_id

            # Step 2: Follow redirects, if any.
            resolved = (
                resolve_redirect(
                    title_index_conn,
                    original_page_id,
                )
                if original_page_id is not None
                else None
            )

            # Step 3: Store canonical information and retrieve QID.
            if resolved is not None:

                resolved_page_id, resolved_title = resolved

                candidate.resolved_target_page_id = resolved_page_id
                candidate.resolved_target_title = resolved_title

                candidate.target_qid = page_id_to_qid.get(
                    resolved_page_id
                )

            else:
                candidate.resolved_target_page_id = None
                candidate.resolved_target_title = None
                candidate.target_qid = None

            batch.append(candidate)
            links_processed += 1

            if len(batch) >= batch_size:

                write_candidates_to_s3(
                    s3=s3,
                    candidates=batch,
                    bucket=bucket,
                    output_prefix=output_prefix,
                    part_number=part_number,
                )

                part_number += 1
                batch.clear()

        if pages_processed % PROGRESS_INTERVAL == 0:
            print(
                f"Pages: {pages_processed:,} | "
                f"Links: {links_processed:,} | "
                f"Failed pages: {pages_failed:,}"
            )

    # Write any remaining candidates.
    if batch:
        write_candidates_to_s3(
            s3=s3,
            candidates=batch,
            bucket=bucket,
            output_prefix=output_prefix,
            part_number=part_number,
        )
        part_number += 1

    print("\nWikipedia processing finished")
    print("-" * 50)
    print(f"Pages processed      : {pages_processed:,}")
    print(f"Pages with links     : {pages_with_links:,}")
    print(f"Pages failed         : {pages_failed:,}")
    print(f"Links extracted      : {links_processed:,}")
    print(f"Parquet parts written: {part_number:,}")
    print(f"Output: s3://{bucket}/{output_prefix}")


# ============================================================
# Tests
# ============================================================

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
            print(f"{title}: Could not resolve")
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

