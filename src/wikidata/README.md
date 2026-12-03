# Dutch Multi-hop QA Dataset: Wikidata Extraction Pipeline

## 1. Project Overview

This project extracts structured relationships between entities that are linked from Dutch Wikipedia articles.

The main objective is to build a dataset that can support the generation of Dutch multi-hop question-answering (QA) pairs.

The pipeline combines two information sources:

1. **Dutch Wikipedia**: provides hyperlinks, entity mentions, and textual evidence.
2. **Wikidata**: provides structured relationships between entities.

An important principle of this project is:

> A Wikidata statement is a candidate relationship, not automatically a verified fact for the QA dataset. The relationship must eventually be supported by Dutch Wikipedia text.

The pipeline therefore preserves the original Wikipedia evidence alongside the extracted Wikidata statements.

### Overall workflow

```text
Dutch Wikipedia XML dump
          |
          v
Extract Wikipedia hyperlinks
          |
          v
Resolve Wikipedia pages to Wikidata QIDs
          |
          v
Generate candidate entity pairs
          |
          +--------------------------+
          |                          |
          v                          v
Candidate pairs              Wikipedia evidence
          |                          |
          +------------+-------------+
                       |
                       v
             Extract Wikidata
               relationships
                 (EC2 only)
                       |
                       v
              Extract labels
             (English and Dutch)
                       |
                       v
             Finalize relationships
                       |
                       v
              Merge Parquet files
                       |
                       v
             Final analytical dataset
                       |
                       v
             Evidence verification
                       |
                       v
              Multi-hop QA generation
```

## 2. Infrastructure and Environment

### 2.1 AWS configuration

| Setting | Value |
|---|---|
| S3 bucket | `dump-download-wikimedia-bucket` |
| AWS region | `eu-central-1` |
| EC2 instance | `i-0c16bab652f69d618` |
| EC2 instance type | `c7i.2xlarge` |
| EC2 operating system | Ubuntu 24.04 |
| EC2 RAM | 16 GiB |
| EBS volume | 300 GB gp3 |
| EBS mount point | `/data` |
| Local development machine | Fedora |
| Python | 3.12 |

### 2.2 Processing locations

The pipeline uses two execution environments.

**Local Fedora machine**

The following operations are performed locally:

- Extracting Wikipedia hyperlinks.
- Resolving Wikipedia pages to Wikidata QIDs.
- Generating candidate entity pairs and evidence records.
- Finalizing Wikidata relationships.
- Merging finalized Parquet files.
- Validating the resulting datasets.

**EC2 instance**

Only the large Wikidata dump extraction is performed on EC2.

This decision is based on the size of the Wikidata dump, which is approximately 102 GB compressed.

The dump is stored on the persistent EBS volume rather than being repeatedly downloaded from S3 during extraction.

### 2.3 Local project environment

The project uses `uv` for Python dependency management.

From the project directory:

```bash
uv sync
```

Run Python modules using:

```bash
uv run python -m MODULE_NAME
```

The local project directory is:

```text
~/Desktop/github/dutch-multihop-qa
```

### 2.4 AWS authentication

On the local machine, AWS CLI credentials are configured separately from the EC2 instance role.

Check the active identity:

```bash
aws sts get-caller-identity
```

The local identity should be the configured IAM user, `terraform-user`.

On EC2, the application uses the instance IAM role:

```bash
aws sts get-caller-identity
```

The EC2 role is:

```text
wikidata-extraction-ec2-role
```

The EC2 role has restricted permissions for accessing the required S3 data. It does not have permission to stop or start EC2 instances.

**Important:** Manage EC2 lifecycle operations from the local Fedora machine, using the local AWS credentials.

---

# 3. S3 Data Organization

The S3 bucket contains the raw Wikimedia dumps and the outputs of the processing pipeline.

## 3.1 Raw input data

### Dutch Wikipedia

Wikipedia XML dump:

```text
raw/wikipedia/nl/nlwiki-20261001-pages-articles-multistream.xml.bz2
```

Wikipedia page properties:

```text
raw/wikipedia/nl/nlwiki-20261001-page_props.sql.gz
```

The page properties data is used to associate Wikipedia pages with Wikidata entity identifiers.

### Wikidata

Wikidata JSON dump:

```text
raw/wikidata/latest-all.json.bz2
```

Approximate compressed size:

```text
101,994,354,514 bytes
```

The dump is downloaded to EC2:

```text
/data/wikidata_relationship_pipeline/latest-all.json.bz2
```

## 3.2 Processed data

The main processed data structure is:

```text
processed/
|
+-- wikipedia/
|   |
|   +-- nl/
|       |
|       +-- links-20261001-v2/
|
+-- wikidata/
    |
    +-- nl/
        |
        +-- wikipedia-candidates-20261001/
        |   |
        |   +-- candidate-pairs/
        |   |
        |   +-- evidence/
        |
        +-- wikidata-relationships-20261001-v2/
            |
            +-- staging/
            |
            +-- labels/
            |
            +-- enriched-provisional/
            |
            +-- relationships/
            |
            +-- relationships-merged/
            |
            +-- checkpoints/
```

The following sections explain each output.

---

# 4. Step 1: Extract Wikipedia Hyperlinks

**Execution location: Local Fedora**

The first stage processes the Dutch Wikipedia XML dump and extracts hyperlinks between Wikipedia pages.

The extracted data contains information about the source article, linked target article, hyperlink anchor, and the associated page identifiers.

The output is stored in:

```text
s3://dump-download-wikimedia-bucket/processed/wikipedia/nl/links-20261001-v2/
```

This stage establishes the entity-link structure of Dutch Wikipedia.

The page properties data is used to resolve Wikipedia pages to Wikidata QIDs.

The important result is a collection of directed links:

```text
Source Wikipedia page -> Target Wikipedia page
```

The direction is important and must be preserved.

For example:

```text
Article A -> Article B
```

is not automatically equivalent to:

```text
Article B -> Article A
```

---

# 5. Step 2: Generate Candidate Entity Pairs and Evidence

**Execution location: Local Fedora**

Script:

```text
src/wikidata/extract_wikipedia_candidates.py
```

This stage reads the extracted Wikipedia hyperlinks and generates two datasets.

### 5.1 Dataset A: Candidate entity pairs

Output:

```text
processed/wikidata/nl/wikipedia-candidates-20261001/candidate-pairs/
```

This dataset contains one record per unique directed entity pair.

Conceptually:

| Source QID | Target QID | Mention count |
|---|---|---:|
| Q100 | Q200 | 5 |
| Q100 | Q300 | 2 |
| Q400 | Q500 | 1 |

The `mention_count` represents the number of occurrences of the corresponding hyperlink pair.

It is not a measure of relationship strength or evidence quality.

Only pairs where both source and target have valid Wikidata QIDs are retained.

### 5.2 Dataset B: Wikipedia evidence records

Output:

```text
processed/wikidata/nl/wikipedia-candidates-20261001/evidence/
```

This dataset preserves the original Wikipedia hyperlink records for all valid candidate pairs.

Important fields include:

- Source and target Wikipedia page identifiers.
- Source and target QIDs.
- Anchor text.
- Paragraph text.
- Sentence text.
- Page and revision identifiers.
- Text offsets.

The evidence dataset is essential for later relationship verification.

**Important methodological distinction:**

The presence of two entities in the same paragraph does not prove a relationship between them.

These records are candidate evidence. The actual relationship must be verified against the text.

### 5.3 Extraction statistics

The completed candidate generation produced:

| Metric | Count |
|---|---:|
| Input hyperlink records | 26,997,442 |
| Valid evidence records | 24,628,408 |
| Unique directed candidate pairs | 22,150,777 |
| Excluded records with invalid/missing QIDs | 2,369,034 |

A useful consistency check is:

```text
SUM(candidate_pairs.mention_count)
=
NUMBER_OF_EVIDENCE_RECORDS
```

For the completed run:

```text
24,628,408 = 24,628,408
```

Do not discard pairs with only one mention. They may still represent useful candidate relationships.

---

# 6. Step 3: Extract Wikidata Relationships

**Execution location: EC2 ONLY**

Script:

```text
src/wikidata/extract_wikidata_relationships.py
```

This is the most computationally intensive stage.

The script processes the full Wikidata JSON dump and identifies statements connecting candidate entity pairs.

The input candidate-pair dataset is read from S3.

The Wikidata dump is read locally from the EC2 EBS volume.

## 6.1 Why EC2 is used

The compressed Wikidata dump is approximately 102 GB.

The local laptop has limited free disk space and RAM, so processing the complete dump locally is not appropriate.

The EC2 machine provides:

- 8 vCPUs.
- 16 GiB RAM.
- A persistent 300 GB EBS volume.
- IAM-based access to S3.

## 6.2 Download the dump to EC2

Connect from Fedora:

```bash
ssh -i ~/.ssh/wikidata-ec2 ubuntu@EC2_PUBLIC_IP
```

The public IP can be retrieved using:

```bash
aws ec2 describe-instances \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1 \
  --query "Reservations[0].Instances[0].PublicIpAddress" \
  --output text
```

On EC2, set the environment:

```bash
source "$HOME/.local/bin/env"

export WIKIDATA_DUMP_PATH=/data/wikidata_relationship_pipeline/latest-all.json.bz2

export WIKIDATA_PIPELINE_DIR=/data/wikidata_relationship_pipeline
```

The repository is located at:

```text
~/projects/dutch-multihop-QA
```

Install or synchronize dependencies if necessary:

```bash
cd ~/projects/dutch-multihop-QA
uv sync
```

Download the dump if it is not already present:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/raw/wikidata/latest-all.json.bz2 \
  /data/wikidata_relationship_pipeline/latest-all.json.bz2
```

Check its size:

```bash
ls -lh /data/wikidata_relationship_pipeline/latest-all.json.bz2
```

Do not download the dump again if the existing file is intact.

## 6.3 Run relationship extraction

From the repository directory:

```bash
uv run python -m src.wikidata.extract_wikidata_relationships
```

The extraction process scans Wikidata entities and searches for statements matching the candidate pairs.

### Relationship directions

For every candidate pair A and B, both directions are checked:

1. A → B
2. B → A

This is important because Wikidata statements are directed.

For example:

```text
Q100 --P26--> Q200
```

is a different statement from:

```text
Q200 --P26--> Q100
```

The pipeline preserves actual Wikidata subject/property/object directions. It does not invent inverse statements.

### Multiple relationships

Two entities can have multiple relationships.

For example:

```text
Q100 --P22--> Q200
Q100 --P3373--> Q200
Q200 --P26--> Q100
```

All matching statements must be retained.

The pipeline does not collapse them into one relationship per entity pair.

### Extracted statement information

The staging dataset preserves:

- Candidate source QID.
- Candidate target QID.
- Candidate mention count.
- Relationship direction.
- Wikidata subject QID.
- Property ID.
- Object QID.
- Statement ID.
- Rank.
- Qualifiers.
- References.

At this stage, the extraction focuses on statements whose main value is another Wikidata entity (`Q...`), rather than literal values.

## 6.4 Extraction output

The extraction writes two types of output to S3.

Staging statements:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/staging/
```

Entity labels:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/labels/
```

Labels are stored separately and contain English and Dutch values.

## 6.5 Checkpoints and resuming

The extraction uses a checkpoint:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/extraction.json
```

A completion marker is written to:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/extraction-complete.json
```

The checkpoint tracks:

- Pipeline version.
- Wikidata dump identity.
- Number of scanned entities.
- Relationship batch index.
- Label batch index.

The dump identity includes its S3 ETag and size.

This helps ensure that a resumed extraction uses the same source dump.

The extraction can replay the dump from the beginning and skip entities already processed. This avoids duplicate output batches, although replaying takes additional time.

**Never delete the staging files, labels, or checkpoints when resuming an extraction.**

## 6.6 Verify extraction completion

From Fedora:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/extraction-complete.json \
  -
```

A successful run should contain:

```json
{
  "pipeline_version": "3.0",
  "entity_count": 120761993,
  "relationship_batch_index": 1208,
  "label_batch_index": 1208,
  "status": "complete",
  "staging_files": 1208,
  "label_files": 1208
}
```

The exact dump identity should also match the source dump.

The completed extraction produced:

- 120,761,993 scanned entities.
- 1,208 staging files.
- 1,208 label files.

### 6.7 Stop EC2 after extraction

Once extraction is complete, EC2 can be stopped.

Run the following commands from the local Fedora terminal, not from inside EC2:

```bash
aws ec2 stop-instances \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1
```

Wait until the instance is stopped:

```bash
aws ec2 wait instance-stopped \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1
```

Verify:

```bash
aws ec2 describe-instances \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1 \
  --query "Reservations[0].Instances[0].State.Name" \
  --output text
```

Expected:

```text
stopped
```

The EBS volume and its files remain available after stopping the instance.

EC2 compute charges stop while the instance is stopped, but EBS storage charges continue.

Do not run `terraform destroy` or delete the persistent EBS volume if you want to preserve the downloaded dump and processing files.

---

# 7. Step 4: Enrich Wikidata Relationships with Labels

**Execution location: Local Fedora**

The extracted staging records contain entity and property identifiers.

For easier interpretation and downstream QA generation, the pipeline enriches each statement with English and Dutch labels.

The label fields are:

| Entity | English | Dutch |
|---|---|---|
| Subject | `subject_label_en` | `subject_label_nl` |
| Property | `property_label_en` | `property_label_nl` |
| Object | `object_label_en` | `object_label_nl` |

Missing labels are represented by null values.

### 7.1 Label extraction

The extraction stage already creates label files in S3.

The label dataset includes both candidate entity labels and property labels where available.

Examples verified in the completed label dataset:

| Property | English | Dutch |
|---|---|---|
| P31 | instance of | is een |
| P17 | country | land |
| P106 | occupation | beroep |
| P19 | place of birth | geboorteplaats |
| P22 | father | vader |
| P26 | spouse | huwelijkspartner |
| P27 | country of citizenship | land van nationaliteit |
| P3373 | sibling | broer of zus |
| P569 | date of birth | geboortedatum |
| P570 | date of death | overlijdensdatum |

### 7.2 Optional incremental enrichment

The project also contains:

```text
src/wikidata/enrich_wikidata_relationships.py
```

This script creates provisional enriched files in:

```text
enriched-provisional/
```

It is designed for incremental enrichment while extraction is still running.

For a fully completed extraction, the authoritative finalization script below is sufficient. The provisional enrichment stage is not required.

---

# 8. Step 5: Finalize Wikidata Relationships

**Execution location: Local Fedora**

Script:

```text
src/wikidata/finalize_wikidata_relationships.py
```

This stage produces the authoritative fully enriched relationship dataset.

Run:

```bash
uv run python -m src.wikidata.finalize_wikidata_relationships
```

The script performs the following operations:

1. Checks the extraction completion marker.
2. Reads all staging Parquet files from S3.
3. Reads all label Parquet files from S3.
4. Builds a local SQLite label index.
5. Looks up English and Dutch labels for subjects, properties, and objects.
6. Writes the enriched relationship records to S3.
7. Counts missing labels.
8. Writes a finalization summary.

The local SQLite database is stored under:

```text
data/temp/wikidata_relationship_pipeline/
```

unless `WIKIDATA_PIPELINE_DIR` is configured differently.

The final output prefix is:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/relationships/
```

This stage creates one finalized Parquet file for each staging batch.

### 8.1 Finalization checkpoint

The script writes:

```text
processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/finalization.json
```

The summary includes:

- Finalization status.
- Number of source staging files.
- Total relationship rows.
- Missing subject labels.
- Missing property labels.
- Missing object labels.
- Output prefix.
- Pipeline version.

Inspect it using:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/finalization.json \
  -
```

Expected status:

```json
{
  "status": "complete"
}
```

The total relationship row count is the reference value for validating the subsequent merge.

---

# 9. Step 6: Merge Finalized Parquet Files

**Execution location: Local Fedora**

Script:

```text
src/wikidata/merge_wikidata_relationships.py
```

The finalization stage preserves the original batch structure, resulting in 1,208 relatively small Parquet files.

For analytical workloads, many small files are less efficient than fewer larger files.

Therefore, the merge stage creates a compacted copy.

### 9.1 Why merging is separate

The original batch-level files are valuable for traceability and debugging.

They should not be deleted or replaced.

The merging stage creates a second representation of the same data, optimized for analytical access.

### 9.2 Output structure

```text
wikidata-relationships-20261001-v2/
|
+-- relationships/
|   |
|   +-- part-00000000.parquet
|   +-- part-00000001.parquet
|   +-- ...
|
+-- relationships-merged/
    |
    +-- part-00000.parquet
    +-- part-00001.parquet
    +-- ...
    |
    +-- manifest.json
```

### 9.3 Run the merge script

From the project directory:

```bash
uv run python -m src.wikidata.merge_wikidata_relationships
```

The default target size is:

```text
256 MB
```

The target is based on approximate uncompressed Arrow data size. The resulting compressed Parquet files will generally be smaller.

To use another target:

```bash
uv run python -m src.wikidata.merge_wikidata_relationships \
  --target-size-mb 256
```

The script:

1. Checks that finalization is complete.
2. Lists all finalized Parquet files.
3. Reads the source files one at a time.
4. Writes larger Parquet files using Zstandard compression.
5. Uploads the files to the merged output prefix.
6. Creates a manifest.

The original `relationships/` prefix remains unchanged.

### 9.4 Merge manifest

The manifest is stored at:

```text
relationships-merged/manifest.json
```

It records:

- Source prefix.
- Output prefix.
- Number of source files.
- Total source size.
- Number of output files.
- Total relationship rows.
- Output sizes.
- Individual output file names and row counts.
- Pipeline version.
- Creation timestamp.

Inspect it using:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/relationships-merged/manifest.json \
  -
```

**Important:** The merge script should be rerun from the beginning if interrupted. Its deterministic output filenames overwrite the same output objects. If the number of output files changes between runs, remove obsolete output objects only after verifying that the new merge completed successfully. Do not remove the original `relationships/` files.

---

# 10. Final Dataset Schema

The final enriched relationship dataset contains the following fields.

| Field | Description |
|---|---|
| `candidate_source_qid` | Source QID from the Wikipedia candidate pair |
| `candidate_target_qid` | Target QID from the Wikipedia candidate pair |
| `candidate_mention_count` | Number of corresponding Wikipedia hyperlink occurrences |
| `relationship_direction` | Direction of the Wikidata relationship relative to the candidate pair |
| `subject_qid` | Actual Wikidata statement subject |
| `property_id` | Wikidata property identifier |
| `object_qid` | Actual Wikidata statement object |
| `statement_id` | Wikidata statement identifier |
| `rank` | Wikidata statement rank |
| `qualifiers_json` | Serialized qualifiers |
| `references_json` | Serialized references |
| `subject_label_en` | English subject label |
| `subject_label_nl` | Dutch subject label |
| `property_label_en` | English property label |
| `property_label_nl` | Dutch property label |
| `object_label_en` | English object label |
| `object_label_nl` | Dutch object label |

The final dataset retains the original statement direction and statement-level information.

It does not collapse different properties between the same entity pair.

---

# 11. Validation and Quality Checks

Validation should be performed before using the dataset for QA generation.

## 11.1 Extraction validation

Check the extraction completion marker:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/extraction-complete.json \
  -
```

Verify:

- Status is `complete`.
- Dump identity matches the expected dump.
- Staging and label file counts match the checkpoint.

## 11.2 Finalization validation

Check:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/finalization.json \
  -
```

Verify:

- Status is `complete`.
- The source file count matches the extraction output.
- Missing labels are measured and understood.

Missing labels are not necessarily extraction errors. Some Wikidata entities or properties may not have labels in one or both languages.

## 11.3 Merged dataset validation

Check:

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/relationships-merged/manifest.json \
  -
```

The critical consistency condition is:

```text
manifest.total_relationship_rows
==
finalization.relationship_row_count
```

Also verify:

- All output files can be read as Parquet.
- The schema is consistent.
- Every output file has a positive row count.
- The sum of output file row counts equals the finalization row count.

## 11.4 Preserve provenance

The following data should always be retained:

1. Original Wikipedia hyperlink records.
2. Candidate entity pairs.
3. Wikipedia evidence records.
4. Original Wikidata staging statements.
5. Original label files.
6. Finalized relationship files.
7. Compacted relationship files and their manifest.

These datasets provide the provenance needed to trace a relationship back to its candidate Wikipedia evidence and original Wikidata statement.

---

# 12. Important Design Principles

The following decisions are intentional and should be preserved in future pipeline versions.

### 12.1 Directed candidate pairs

The source and target QIDs are not interchangeable.

A → B and B → A must remain distinct candidate pairs.

### 12.2 Preserve all candidate evidence

Do not retain only the strongest or most frequent Wikipedia mentions.

All valid evidence records should be retained for later evidence verification.

### 12.3 Preserve all matching Wikidata statements

Do not reduce the data to one relationship per entity pair.

Different properties, statements, ranks, qualifiers, and references are potentially important.

### 12.4 Do not invent inverse relationships

Only actual Wikidata statements are retained.

An inverse relationship should not be generated unless it exists as an actual statement in Wikidata.

### 12.5 Keep English and Dutch labels separate

Do not replace missing Dutch labels with English labels.

A missing language-specific label should remain null.

### 12.6 Separate relationship extraction from evidence verification

Wikidata provides candidate structured relationships.

Dutch Wikipedia provides textual evidence.

The evidence-verification stage must determine whether the text directly supports the relationship.

Co-occurrence alone is insufficient.

### 12.7 Preserve the original datasets

Compaction is an optimization, not a replacement for the original batch-level outputs.

---

# 13. Common Operational Commands

### Check S3 output sizes

```bash
aws s3 ls \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/ \
  --recursive --summarize
```

### Check extraction completion

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/extraction-complete.json \
  -
```

### Check finalization

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/checkpoints/finalization.json \
  -
```

### Check merge manifest

```bash
aws s3 cp \
  s3://dump-download-wikimedia-bucket/processed/wikidata/nl/wikidata-relationships-20261001-v2/relationships-merged/manifest.json \
  -
```

### Start EC2

Run from Fedora:

```bash
aws ec2 start-instances \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1

aws ec2 wait instance-running \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1
```

Retrieve the current public IP and connect using SSH.

### Stop EC2

Run from Fedora:

```bash
aws ec2 stop-instances \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1

aws ec2 wait instance-stopped \
  --instance-ids i-0c16bab652f69d618 \
  --region eu-central-1
```

Do not attempt to stop the instance using the EC2 instance role.

---

# 14. Current Pipeline Status

The following stages have been completed:

| Stage | Status | Execution location |
|---|---|---|
| Wikipedia hyperlink extraction | Completed | Local |
| Candidate entity pair generation | Completed | Local |
| Wikipedia evidence extraction | Completed | Local |
| Wikidata relationship extraction | Completed | EC2 |
| Wikidata label extraction | Completed | EC2 |
| Relationship finalization | Completed | Local |
| Relationship compaction | In progress / validate final output | Local |

Completed extraction statistics:

| Metric | Value |
|---|---:|
| Wikipedia hyperlink input records | 26,997,442 |
| Valid Wikipedia evidence records | 24,628,408 |
| Unique directed candidate pairs | 22,150,777 |
| Wikidata entities scanned | 120,761,993 |
| Staging files | 1,208 |
| Label files | 1,208 |
| Label dataset size | 63,590,503 bytes |

The final relationship row count should be taken from `checkpoints/finalization.json`, and the merged dataset should be validated against that value.

---

# 15. Next Research and Development Stage

After the relationship dataset is finalized and validated, the next stage is to connect Wikidata relationships with the preserved Dutch Wikipedia evidence.

The intended process is:

1. Identify candidate relationships from the finalized Wikidata dataset.
2. Retrieve the corresponding Wikipedia evidence records.
3. Evaluate whether the text directly supports the relationship.
4. Preserve the supporting sentence or paragraph and its provenance.
5. Distinguish direct evidence from mere entity co-occurrence.
6. Generate Dutch multi-hop QA examples from verified relationships.
7. Evaluate question quality, answer correctness, and evidence sufficiency.

The final goal is not simply to create a large collection of Wikidata facts, but to build a traceable Dutch multi-hop QA dataset in which every accepted relationship and answer has supporting textual evidence.

---
