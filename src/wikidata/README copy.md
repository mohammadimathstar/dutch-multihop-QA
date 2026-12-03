# Dutch Wikipedia–Wikidata relationship extraction

This project extracts Wikidata entity-to-entity statements that match directed
candidate QID pairs discovered from Dutch Wikipedia hyperlinks.

## Files

- `extract_wikidata_relationships.py`: scans the Wikidata dump; writes raw matching
  statements to `staging/`, multilingual labels to `labels/`, and checkpoints.
- `enrich_wikidata_relationships.py`: can be run repeatedly while extraction is
  running. It enriches newly available staging batches into `enriched-provisional/`.
  These rows can have null labels because extraction may not have encountered the
  relevant entity/property yet.
- `finalize_wikidata_relationships.py`: after extraction completes, rebuilds a
  complete label index and enriches every staging batch into the authoritative
  `relationships/` prefix.
- `wikidata_pipeline_common.py`: shared settings and S3/Parquet helpers.

## Setup

Use Python 3.10+ and install:

```bash
python -m pip install -r requirements.txt
```

Configure AWS credentials using your normal AWS profile/environment. The IAM
identity needs `s3:GetObject`, `s3:PutObject`, `s3:ListBucket`, and `s3:HeadObject`
for the relevant bucket/prefixes.

## Before running

1. Stop the old extraction process.
2. Keep the candidate pair and evidence prefixes unchanged.
3. This version writes to a new prefix:
   `processed/wikidata/nl/wikidata-relationships-20261001-v2/`
4. Check `EXPECTED_CANDIDATE_PAIR_COUNT` in the common module. It must equal the
   actual number of unique directed candidate pairs (currently 22,150,777).
5. Confirm the S3 dump key and candidate prefix in the common module.

## Run

From this directory:

```bash
python extract_wikidata_relationships.py
```

To incrementally enrich batches while extraction continues, run this in another
terminal (or after some staging batches have appeared; repeat as often as useful):

```bash
python enrich_wikidata_relationships.py
```

After extraction reports completion:

```bash
python finalize_wikidata_relationships.py
```

The final authoritative dataset is under:

`s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/relationships/`

## Resume and restart

The extractor resumes from its last checkpoint by reparsing the dump from the
beginning and skipping the already-scanned entity count. This is safe but means
resume time includes the skip scan. It validates the dump ETag and size.

A checkpoint is written only after both relationship and label buffers are uploaded.
If the process stops between upload and checkpoint, the next run replays from the
previous checkpoint. The output batch names are deterministic and are overwritten
on replay.

Do not change pipeline version or output prefix mid-run. To intentionally start
from scratch, use a fresh output prefix and remove the local extraction database
(`data/temp/wikidata_relationship_pipeline/extract.sqlite` plus any `-wal`/`-shm`
sidecars).

## Important semantics

- Candidate pairs are directed. A→B and B→A are distinct.
- Both directions are checked against actual Wikidata statements.
- `relationship_direction` is `same` when Wikidata subject/object align with the
  candidate pair, and `reverse` when the actual statement runs opposite to it.
- No inverse property is fabricated.
- Every matching statement is retained, including multiple properties/statements.
- Only main statement values that are Wikidata items (`Q...`) are retained.
- Qualifiers and references are serialized as JSON strings.
- The six English/Dutch label columns are added in finalization.
- Wikipedia evidence records remain in their separate evidence dataset. A
  candidate hyperlink or paragraph co-occurrence is not proof that the paragraph
  supports the Wikidata relationship; evidence verification is a separate stage.

## Caveats

The local SQLite database for extraction stores the candidate pairs and a unique
QID index. It can be large and requires substantial free disk space. Keep the
database on a fast local SSD. The extractor reads the large compressed dump
sequentially; resuming from a checkpoint requires scanning and skipping earlier
entities again.

The provisional enrichment script processes each staging batch once. If a batch
was enriched before all its labels were available, its provisional version can
contain null labels. The finalizer always rebuilds the label index from every
label batch and re-enriches every staging file, so use `relationships/` as the
authoritative output.

```
wikidata-relationships-20261001/
│
├── staging/
│   ├── part-00000000.parquet
│   ├── part-00000001.parquet
│   └── ...
│
├── labels/
│   ├── part-00000000.parquet
│   ├── part-00000001.parquet
│   └── ...
│
├── enriched-provisional/
│   └── ...
│
├── relationships/
│   └── ...
│
└── checkpoints/
```