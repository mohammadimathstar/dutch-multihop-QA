from __future__ import annotations

import bz2
import gzip
import re
from pathlib import Path
from typing import Iterator
from dataclasses import dataclass

import boto3
import mwparserfromhell
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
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

BUCKET = "dump-download-wikimedia-bucket"

WIKIPEDIA_XML_KEY = (
    "raw/wikipedia/nl/"
    "nlwiki-20261001-pages-articles-multistream.xml.bz2"
)

PAGE_PROPS_KEY = (
    "raw/wikipedia/nl/"
    "nlwiki-20261001-page_props.sql.gz"
)

OUTPUT_PREFIX = (
    "processed/wikipedia/nl/links-20261001"
)

BATCH_SIZE = 50_000

SPACY_MODEL = "nl_core_news_sm"


# ============================================================
# S3
# ============================================================

def get_s3_client():
    return boto3.client(
        "s3",
        region_name="eu-central-1",
    )


# ============================================================
# QID mapping
# ============================================================

QID_RE = re.compile(
    rb"\(\s*(\d+)\s*,\s*"
    rb"'wikibase_item'\s*,\s*"
    rb"'(Q[1-9]\d*)'\s*,\s*"
    rb"NULL\s*\)"
)


@dataclass
class QIDMappingStats:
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
    Load the page_id -> Wikidata QID mapping from the compressed
    MediaWiki page_props SQL dump.

    Raises an error if:
      - no mappings are found;
      - fewer than min_expected_mappings are found;
      - one page ID is associated with conflicting QIDs.

    Identical duplicate rows are counted but do not cause failure.
    """

    print("=" * 80)
    print("Loading page_id -> Wikidata QID mapping")
    print("=" * 80)
    print(f"s3://{bucket}/{key}")

    response = s3.get_object(
        Bucket=bucket,
        Key=key,
    )

    body = response["Body"]

    page_id_to_qid: dict[int, str] = {}
    stats = QIDMappingStats()

    try:
        with gzip.GzipFile(
            fileobj=body,
            mode="rb",
        ) as gz:

            for line_number, line in enumerate(gz, start=1):

                for match in QID_RE.finditer(line):

                    page_id = int(match.group(1))
                    qid = match.group(2).decode("ascii")

                    stats.matched_rows += 1

                    previous_qid = page_id_to_qid.get(page_id)

                    if previous_qid is not None:

                        if previous_qid != qid:
                            raise ValueError(
                                "Conflicting QIDs found for page ID "
                                f"{page_id}: {previous_qid} vs {qid}. "
                                f"SQL line: {line_number}"
                            )

                        stats.duplicate_rows += 1
                        continue

                    page_id_to_qid[page_id] = qid

    finally:
        body.close()

    stats.unique_page_ids = len(page_id_to_qid)

    print()
    print("QID mapping statistics")
    print("-" * 50)
    print(f"Matched SQL rows       : {stats.matched_rows:,}")
    print(f"Unique page IDs        : {stats.unique_page_ids:,}")
    print(f"Identical duplicates   : {stats.duplicate_rows:,}")

    if stats.unique_page_ids < min_expected_mappings:
        raise RuntimeError(
            "QID mapping validation failed. "
            f"Found {stats.unique_page_ids:,} mappings, but expected "
            f"at least {min_expected_mappings:,}. "
            "Check the S3 key and SQL dump format."
        )

    print()
    print("QID mapping loaded and basic validation passed.")
    print("=" * 80)

    return page_id_to_qid

# ============================================================
# Wikipedia XML streaming
# ============================================================

MEDIAWIKI_NS = (
    "{http://www.mediawiki.org/xml/export-0.11/}"
)


def iter_wikipedia_pages(
    s3,
    bucket: str,
    key: str,
) -> Iterator[etree._Element]:
    """
    Stream pages from the Wikipedia XML dump.

    IMPORTANT:
    Uses bz2.BZ2File rather than BZ2Decompressor.

    This fixes:
        EOFError: End of stream already reached
    """

    print(
        f"Opening "
        f"s3://{bucket}/{key}"
    )

    response = s3.get_object(
        Bucket=bucket,
        Key=key,
    )

    body = response["Body"]

    bz2_stream = bz2.BZ2File(
        body,
        mode="rb",
    )

    context = etree.iterparse(
        bz2_stream,
        events=("end",),
        tag=f"{MEDIAWIKI_NS}page",
    )

    try:

        for _, page in context:
            yield page

            # Free processed XML memory.
            page.clear()

            parent = page.getparent()

            if parent is not None:
                while page.getprevious() is not None:
                    del parent[0]

    finally:

        try:
            bz2_stream.close()
        finally:
            body.close()


# ============================================================
# Extract page metadata
# ============================================================

def extract_page_metadata(page):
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

    page_id = int(page_id_el.text)
    title = title_el.text

    revision = page.find(
        f"{MEDIAWIKI_NS}revision"
    )

    if revision is None:
        return None

    revision_id_el = revision.find(
        f"{MEDIAWIKI_NS}id"
    )

    text_el = revision.find(
        f"{MEDIAWIKI_NS}text"
    )

    revision_id = None

    if (
        revision_id_el is not None
        and revision_id_el.text
    ):
        revision_id = int(
            revision_id_el.text
        )

    wikitext = ""

    if (
        text_el is not None
        and text_el.text
    ):
        wikitext = text_el.text

    return (
        page_id,
        title,
        wikitext,
        revision_id,
    )


# ============================================================
# Title -> page_id index
# ============================================================

def build_title_index(
    s3,
    bucket: str,
    key: str,
) -> dict[str, int]:

    print()
    print("=" * 80)
    print("Building Wikipedia title -> page_id index")
    print("=" * 80)

    title_to_page_id: dict[str, int] = {}

    count = 0

    for page in iter_wikipedia_pages(
        s3,
        bucket,
        key,
    ):

        metadata = extract_page_metadata(page)

        if metadata is None:
            continue

        page_id, title, _, _ = metadata

        normalized = normalize_wikipedia_title(
            title
        )

        if normalized is None:
            continue

        title_to_page_id[normalized] = page_id

        count += 1

        if count % 100_000 == 0:
            print(
                f"Indexed {count:,} pages"
            )

    print()
    print(
        f"Finished title index: "
        f"{len(title_to_page_id):,} pages"
    )

    return title_to_page_id


# ============================================================
# Candidate -> dictionary
# ============================================================

def candidate_to_dict(
    candidate: HyperlinkCandidate,
) -> dict:

    return {
        "source_page_id": candidate.source_page_id,
        "source_title": candidate.source_title,
        "source_qid": candidate.source_qid,

        "target_page_id": candidate.target_page_id,
        "target_title": candidate.target_title,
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


# ============================================================
# Write Parquet to S3
# ============================================================

import os
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


CHECKPOINT_DIR = Path("./checkpoints/wikipedia_nl_links")


def write_candidates_to_s3(
    candidates: list[HyperlinkCandidate],
    bucket: str,
    output_prefix: str,
    part_number: int,
):
    if not candidates:
        return

    # --------------------------------------------------------
    # 1. Convert candidates to dataframe
    # --------------------------------------------------------

    rows = [
        candidate_to_dict(candidate)
        for candidate in candidates
    ]

    df = pd.DataFrame(rows)

    # --------------------------------------------------------
    # 2. Local checkpoint
    # --------------------------------------------------------

    CHECKPOINT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    filename = (
        f"part-{part_number:06d}.parquet"
    )

    local_path = CHECKPOINT_DIR / filename

    print()
    print("=" * 80)
    print(f"CHECKPOINT: {filename}")
    print("=" * 80)

    print(
        f"Candidates : {len(df):,}"
    )

    print(
        f"Local file : {local_path}"
    )

    table = pa.Table.from_pandas(
        df,
        preserve_index=False,
    )

    pq.write_table(
        table,
        local_path,
        compression="zstd",
    )

    file_size_mb = (
        local_path.stat().st_size
        / 1024
        / 1024
    )

    print(
        f"Parquet size: {file_size_mb:.2f} MB"
    )

    # --------------------------------------------------------
    # 3. Verify the parquet file
    # --------------------------------------------------------

    check = pq.read_table(
        local_path,
        columns=[
            "source_title",
            "source_qid",
            "target_title",
            "target_qid",
            "sentence_text",
        ],
    )

    print(
        f"Verified   : {check.num_rows:,} rows"
    )

    # --------------------------------------------------------
    # 4. Upload using boto3
    # --------------------------------------------------------

    s3 = boto3.client("s3")

    output_key = (
        f"{output_prefix}/"
        f"{filename}"
    )

    print(
        f"Uploading to:"
        f"\n  s3://{bucket}/{output_key}"
    )

    try:

        s3.upload_file(
            str(local_path),
            bucket,
            output_key,
        )

    except Exception:

        print()
        print(
            "ERROR uploading checkpoint."
        )

        print(
            "The local Parquet file has been kept:"
        )

        print(
            f"  {local_path}"
        )

        raise

    print(
        "Upload successful."
    )

    # --------------------------------------------------------
    # 5. Delete local checkpoint only AFTER successful upload
    # --------------------------------------------------------

    local_path.unlink()

    print(
        "Local checkpoint deleted."
    )

    print("=" * 80)


# ============================================================
# Main Wikipedia parsing
# ============================================================

def parse_wikipedia(
    s3,
    bucket: str,
    wikipedia_key: str,
    title_to_page_id: dict[str, int],
    page_id_to_qid: dict[int, str],
    output_prefix: str,
    batch_size: int = BATCH_SIZE,
):

    print()
    print("=" * 80)
    print("Parsing Wikipedia and enriching with QIDs")
    print("=" * 80)

    print(
        f"Input : "
        f"s3://{bucket}/{wikipedia_key}"
    )

    print(
        f"Output: "
        f"s3://{bucket}/{output_prefix}"
    )

    print()

    # --------------------------------------------------------
    # NLP
    # --------------------------------------------------------

    print(
        f"Loading spaCy model: "
        f"{SPACY_MODEL}"
    )

    segmenter = SentenceSegmenter(
        model_name=SPACY_MODEL,
        use_parser=False,
    )

    parser = WikipediaParser(
        sentence_segmenter=segmenter,
    )

    # --------------------------------------------------------
    # Processing
    # --------------------------------------------------------

    batch: list[HyperlinkCandidate] = []

    part_number = 0
    pages_processed = 0
    links_processed = 0

    pages_with_links = 0

    for page in iter_wikipedia_pages(
        s3,
        bucket,
        wikipedia_key,
    ):

        metadata = extract_page_metadata(page)

        if metadata is None:
            continue

        (
            page_id,
            title,
            wikitext,
            revision_id,
        ) = metadata

        pages_processed += 1

        # ----------------------------------------------------
        # Source QID
        # ----------------------------------------------------

        source_qid = page_id_to_qid.get(
            page_id
        )

        # ----------------------------------------------------
        # Parse page
        # ----------------------------------------------------

        try:

            candidates = parser.parse_page(
                page_id=page_id,
                title=title,
                wikitext=wikitext,
                source_qid=source_qid,
                revision_id=revision_id,
            )

        except Exception as exc:

            print()
            print(
                f"ERROR parsing page "
                f"{page_id}: {title}"
            )

            print(
                f"{type(exc).__name__}: {exc}"
            )

            # Continue with next page rather than killing
            # a multi-hour dump processing job.
            continue

        if candidates:
            pages_with_links += 1

        # ----------------------------------------------------
        # Resolve target page IDs and QIDs
        # ----------------------------------------------------

        for candidate in candidates:

            normalized_target = (
                normalize_wikipedia_title(
                    candidate.target_title
                )
            )

            if normalized_target is None:
                continue

            target_page_id = (
                title_to_page_id.get(
                    normalized_target
                )
            )

            candidate.target_page_id = (
                target_page_id
            )

            if target_page_id is not None:

                candidate.target_qid = (
                    page_id_to_qid.get(
                        target_page_id
                    )
                )

            else:

                candidate.target_qid = None

            batch.append(candidate)

            links_processed += 1

            # ------------------------------------------------
            # Write batch
            # ------------------------------------------------

            if len(batch) >= batch_size:

                write_candidates_to_s3(
                    candidates=batch,
                    bucket=bucket,
                    output_prefix=output_prefix,
                    part_number=part_number,
                )

                print(
                    f"Pages processed: "
                    f"{pages_processed:,}"
                )

                print(
                    f"Total links: "
                    f"{links_processed:,}"
                )

                batch = []

                part_number += 1

        # ----------------------------------------------------
        # Progress
        # ----------------------------------------------------

        if pages_processed % 10_000 == 0:

            print(
                f"Processed "
                f"{pages_processed:,} pages | "
                f"{links_processed:,} links"
            )

    # ========================================================
    # Final batch
    # ========================================================

    if batch:

        write_candidates_to_s3(
            candidates=batch,
            bucket=bucket,
            output_prefix=output_prefix,
            part_number=part_number,
        )

        part_number += 1

    # ========================================================
    # Summary
    # ========================================================

    print()
    print("=" * 80)
    print("Wikipedia processing finished")
    print("=" * 80)

    print(
        f"Pages processed       : "
        f"{pages_processed:,}"
    )

    print(
        f"Pages with links      : "
        f"{pages_with_links:,}"
    )

    print(
        f"Links extracted       : "
        f"{links_processed:,}"
    )

    print(
        f"Parquet parts written : "
        f"{part_number:,}"
    )

    print(
        f"Output                 : "
        f"s3://{bucket}/{output_prefix}"
    )


# ============================================================
# Main
# ============================================================

def main():

    print("=" * 80)
    print("Dutch Wikipedia → links + QIDs")
    print("=" * 80)

    print(
        f"Bucket: {BUCKET}"
    )

    print(
        f"Wikipedia XML:"
        f"\n  s3://{BUCKET}/{WIKIPEDIA_XML_KEY}"
    )

    print(
        f"Page props:"
        f"\n  s3://{BUCKET}/{PAGE_PROPS_KEY}"
    )

    print(
        f"Output:"
        f"\n  s3://{BUCKET}/{OUTPUT_PREFIX}"
    )

    # --------------------------------------------------------
    # S3
    # --------------------------------------------------------

    s3 = get_s3_client()

    # --------------------------------------------------------
    # 1. Load page_id -> QID
    # --------------------------------------------------------

    page_id_to_qid = load_qid_mapping(
        s3=s3,
        bucket=BUCKET,
        key=PAGE_PROPS_KEY,
    )

    # --------------------------------------------------------
    # 2. Build title -> page_id
    # --------------------------------------------------------

    title_to_page_id = build_title_index(
        s3=s3,
        bucket=BUCKET,
        key=WIKIPEDIA_XML_KEY,
    )

    # --------------------------------------------------------
    # 3. Parse Wikipedia + enrich
    # --------------------------------------------------------

    parse_wikipedia(
        s3=s3,
        bucket=BUCKET,
        wikipedia_key=WIKIPEDIA_XML_KEY,
        title_to_page_id=title_to_page_id,
        page_id_to_qid=page_id_to_qid,
        output_prefix=OUTPUT_PREFIX,
        batch_size=BATCH_SIZE,
    )


if __name__ == "__main__":
    main()