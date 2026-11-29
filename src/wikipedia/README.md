# Dutch Wikipedia Processing Pipeline

## 1. Overview

This module processes the Dutch Wikipedia XML dump and extracts hyperlinks between Wikipedia articles.

The main objective is to create a structured dataset that connects:

- Wikipedia articles
- Hyperlinked entities mentioned in those articles
- Wikipedia page IDs
- Wikidata entity identifiers (QIDs)
- Paragraphs and sentences containing the hyperlinks

This dataset will serve as an intermediate resource for building a **Dutch multi-hop question-answering (QA) dataset**.

The pipeline uses:
- **Dutch Wikipedia** as the textual source of information and evidence.
- **Wikidata** as a source of structured entity identifiers and relationships.
- **Amazon S3** for storing the original dumps and processed data.
- **Local Python processing** to avoid requiring cloud computing infrastructure.

The processing is performed on the local computer. Input files are streamed from S3, and processed results are uploaded back to S3.

---

## 2. Why are we processing Wikipedia?

A multi-hop question requires combining information from multiple facts or relationships to reach an answer.

For example:

1. A person was born in a particular city.
2. That city is located in a particular country.
3. The question asks which country the person was born in.

To construct such questions, we need to connect entities and relationships while retaining the original textual evidence.

Wikipedia hyperlinks provide useful connections between articles. For example, an article about a person may contain a hyperlink to the city where that person was born.

This pipeline extracts these hyperlink connections and associates them with Wikidata QIDs whenever possible.

**Important:** A hyperlink indicates an entity mention or navigational connection. It does not automatically prove a particular semantic relationship. The extracted sentences and paragraphs will be used in later stages to verify whether the text supports a relationship.

---

## 3. Pipeline architecture

The processing workflow consists of the following stages:

```text
                  Amazon S3
                      |
          +-----------+-----------+
          |                       |
   Wikipedia XML dump       page_props SQL dump
          |                       |
          |                       |
          v                       v
   Stream Wikipedia XML    Extract page_id -> QID
          |                       |
          v                       |
   Build SQLite title index       |
   title -> page_id               |
          |                       |
          |                       |
          +-----------+-----------+
                      |
                      v
             Parse Wikipedia pages
                      |
                      v
             Extract hyperlinks
                      |
                      v
          Extract sentence and paragraph
                      |
                      v
          Resolve target page IDs using
               SQLite title index
                      |
                      v
          Attach source and target QIDs
                      |
                      v
             Create Parquet batches
                      |
                      v
                Amazon S3
```

### Main processing steps

#### Step 1: Load the Wikidata QID mapping

The Wikipedia `page_props` SQL dump contains Wikidata identifiers associated with Wikipedia pages.

The pipeline extracts the following mapping:

```text
Wikipedia page ID -> Wikidata QID
```

Example:

| Wikipedia page ID | Wikidata QID |
|---:|---|
| 123 | Q42 |
| 456 | Q90 |
| 789 | Q1234 |

This mapping allows the pipeline to identify the Wikidata entity corresponding to a Wikipedia article.

The mapping is loaded into a Python dictionary:

```python
page_id_to_qid = {
    123: "Q42",
    456: "Q90",
    789: "Q1234",
}
```

The SQL dump is compressed with gzip and streamed directly from S3 rather than downloaded completely before processing.

#### Step 2: Build the SQLite title index

The Wikipedia XML dump contains article titles and page IDs.

For example:

| Wikipedia title | Page ID |
|---|---:|
| Nederland | 123 |
| Amsterdam | 456 |
| België | 789 |

We need this information to resolve hyperlinks.

Suppose an article contains a link to `Amsterdam`. The hyperlink parser identifies the target title, but we need its Wikipedia page ID to retrieve its Wikidata QID.

This is why we build a title index:

```text
Wikipedia title -> Wikipedia page ID
```

##### Why do we use SQLite?

The Dutch Wikipedia dump contains a large number of articles. Storing all titles in a Python dictionary is possible, but it requires memory proportional to the number of entries.

SQLite provides a more persistent and memory-efficient alternative.

SQLite is a lightweight relational database that stores data in a local file. It does not require a separate database server.

In this project, SQLite is used for four main reasons:

1. **Memory efficiency:** We do not need to keep every Wikipedia title in a large Python dictionary.
2. **Fast lookups:** An indexed SQLite table can efficiently retrieve a page ID using a title.
3. **Persistence:** The database remains available after the Python program finishes.
4. **Reusability:** We can build the index once and reuse it in future processing runs.

The database contains a table called `pages`:

```sql
CREATE TABLE pages (
    title_key TEXT PRIMARY KEY,
    page_id INTEGER NOT NULL
);
```

The `title_key` column stores the normalized Wikipedia title. It is the primary key, allowing efficient lookups.

Example lookup:

```python
page_id = lookup_page_id(
    title_index_conn,
    "Amsterdam"
)
```

The database is stored locally at:

```text
data/temp/nlwiki-20261001-title-index.sqlite
```

A copy is also stored in S3:

```text
processed/indexes/wikipedia/nl/
    nlwiki-20261001-title-index.sqlite
```

The first execution builds the index from the XML dump and uploads it to S3.

Subsequent executions can reuse the local database or download it from S3.

**Why not use SQLite for the QID mapping as well?**

Currently, the QID mapping is stored in a Python dictionary because it contains approximately 2.4 million entries and is manageable as an initial implementation.

We may move it into SQLite or another storage system later if memory measurements show that this is necessary.

#### Step 3: Stream and parse Wikipedia XML

The Wikipedia XML dump is compressed using bzip2.

The function `iter_wikipedia_pages()` streams the dump directly from S3 and uses `lxml.etree.iterparse()` to process individual pages.

This approach avoids loading the entire XML dump into memory.

After each page is processed, its XML elements are cleared to reduce memory consumption.

Only pages in the main article namespace (`namespace 0`) are considered.

The function `extract_page_metadata()` extracts:

- `page_id`: Wikipedia page identifier
- `title`: Article title
- `wikitext`: Raw article content
- `revision_id`: Revision identifier

#### Step 4: Extract hyperlinks and textual evidence

The actual wikitext parsing is implemented in the separate `parser.py` module.

The `WikipediaParser` class processes each article and extracts hyperlink candidates.

For each candidate, the pipeline retains information such as:

- Source article title and page ID
- Source article QID, if available
- Target article title
- Hyperlink anchor text
- Paragraph containing the hyperlink
- Sentence containing the hyperlink
- Character offsets of the mention
- Wikipedia revision ID

The sentence and paragraph are important because they preserve the textual context of the entity mention.

For example, a candidate might contain:

```text
Source article: Example person
Target article: Amsterdam
Anchor text: Amsterdam

Sentence:
"Example person was born in Amsterdam."

Paragraph:
"Example person was born in Amsterdam and later moved..."
```

The extracted sentence is a candidate evidence unit. It still needs to be checked to determine whether it supports a specific relationship.

#### Step 5: Resolve target entities

The hyperlink parser extracts target article titles, but the target page ID and QID are not necessarily known at that stage.

The pipeline resolves them using SQLite:

```text
Target title
     |
     v
SQLite title index
     |
     v
Target page ID
     |
     v
QID mapping dictionary
     |
     v
Target QID
```

If a target title cannot be resolved, its page ID and QID remain `None`.

This is intentional: we retain unresolved hyperlink candidates rather than silently discarding them.

#### Step 6: Save results as Parquet

Extracted candidates are converted into dictionaries and written as Parquet files.

Parquet is a columnar file format designed for efficient storage and analytical processing.

It is useful for this project because:

- It supports structured data.
- It provides compression.
- It is efficient for reading selected columns.
- It integrates with tools such as DuckDB, Pandas and PyArrow.

The pipeline uses Zstandard compression (`zstd`).

Before uploading a Parquet file, the pipeline verifies that the file can be read and that its row count matches the number of candidates.

Files are temporarily saved locally and uploaded to S3. The local checkpoint is deleted only after a successful upload.

---

## 4. Project structure

The relevant project structure is:

```text
dutch-multihop-qa/
│
├── src/
│   └── wikipedia/
│       ├── __init__.py
│       ├── parser.py
│       ├── process_wikipedia_with_qids.py
│       └── README.md
│
├── data/
│   └── temp/
│       └── nlwiki-20261001-title-index.sqlite
│
├── checkpoints/
│   └── wikipedia_nl_links/
│
└── ...
```

### Main files

| File | Responsibility |
|---|---|
| `parser.py` | Parses wikitext and extracts hyperlink candidates with sentence and paragraph context. |
| `process_wikipedia_with_qids.py` | Streams Wikipedia XML, resolves QIDs, manages the SQLite index and writes Parquet output. |
| `README.md` | Documents the pipeline and its implementation. |

The SQLite database and Parquet checkpoints are generated during execution. They do not need to be committed to Git.

---

## 5. Input and output data

### Input files

The input files are stored in the following S3 bucket:

```text
s3://dump-download-wikimedia-bucket/
```

| File | S3 key | Purpose |
|---|---|---|
| Dutch Wikipedia XML | `raw/wikipedia/nl/nlwiki-20261001-pages-articles-multistream.xml.bz2` | Article content and hyperlinks |
| Wikipedia page properties | `raw/wikipedia/nl/nlwiki-20261001-page_props.sql.gz` | Mapping between Wikipedia page IDs and Wikidata QIDs |

### Generated files

| File | Location | Purpose |
|---|---|---|
| SQLite title index | `processed/indexes/wikipedia/nl/nlwiki-20261001-title-index.sqlite` | Maps article titles to page IDs |
| Parquet candidate files | `processed/wikipedia/nl/links-20261001/` | Stores extracted hyperlink candidates |

The Parquet output is divided into multiple files:

```text
links-20261001/
    part-000000.parquet
    part-000001.parquet
    part-000002.parquet
    ...
```

Each file contains one batch of extracted candidates.

---

## 6. Output schema

Each Parquet record represents one hyperlink candidate.

| Column | Description |
|---|---|
| `source_page_id` | Wikipedia page ID of the source article |
| `source_title` | Title of the source article |
| `source_qid` | Wikidata QID of the source article, if available |
| `target_page_id` | Wikipedia page ID of the linked article, if resolved |
| `target_title` | Title of the linked article |
| `target_qid` | Wikidata QID of the linked article, if available |
| `anchor_text` | Visible text of the hyperlink |
| `paragraph_id` | Paragraph identifier within the article |
| `paragraph_text` | Text of the paragraph containing the hyperlink |
| `sentence_id` | Sentence identifier within the article |
| `sentence_text` | Sentence containing the hyperlink |
| `mention_start` | Start character offset of the hyperlink mention |
| `mention_end` | End character offset of the hyperlink mention |
| `sentence_start` | Start character offset of the sentence |
| `sentence_end` | End character offset of the sentence |
| `revision_id` | Wikipedia revision ID used during extraction |

The offsets and revision ID help preserve provenance and make it possible to trace extracted evidence back to the original Wikipedia article.

---

## 7. Requirements and installation

The pipeline requires Python and the following main libraries:

```bash
pip install boto3 botocore lxml mwparserfromhell spacy pyarrow
```

Install the Dutch spaCy model:

```bash
python -m spacy download nl_core_news_sm
```

The AWS CLI should also be configured with credentials that allow access to the relevant S3 bucket.

For example:

```bash
aws configure
```

The required permissions include reading the input objects and reading/writing the generated output objects.

The Python code currently uses the default AWS credential chain and the `eu-central-1` region.

---

## 8. Running the pipeline

Run commands from the project root so that the relative Python imports work correctly.

### Test the QID extraction regex

The test checks whether the SQL regex correctly extracts page IDs and QIDs from representative SQL rows.

```bash
python -c "from src.wikipedia.process_wikipedia_with_qids import test_qid_regex; test_qid_regex()"
```

### Test the SQLite title index

```bash
python -c "from src.wikipedia.process_wikipedia_with_qids import test_title_index, get_s3_client; test_title_index(get_s3_client())"
```

The first execution builds the index if no valid local or S3 copy exists.

Later executions reuse the existing index.

The test checks the following example titles:

- Nederland
- Amsterdam
- België
- Duitsland

### Run the complete pipeline

The main processing function is:

```python
main()
```

It performs the following operations:

1. Loads the page ID-to-QID mapping.
2. Loads or builds the SQLite title index.
3. Streams the Wikipedia XML dump.
4. Extracts hyperlink candidates.
5. Resolves target page IDs and QIDs.
6. Writes Parquet batches.
7. Uploads the generated files to S3.

The pipeline can be invoked from the project root with:

```bash
python -c "from src.wikipedia.process_wikipedia_with_qids import main; main()"
```

**Important:** The current implementation is not yet restartable. A new execution starts parsing the Wikipedia dump from the beginning. Do not assume that previously uploaded Parquet parts will be preserved if a new run uses the same output prefix.

---

## 9. Important implementation considerations

### Memory management

The Wikipedia XML dump is streamed instead of loaded entirely into RAM.

The SQLite title index avoids storing the full title-to-page-ID mapping in a Python dictionary.

The QID mapping is currently stored in a dictionary.

Candidate extraction is performed in batches. The batch size is controlled by:

```python
BATCH_SIZE = 10_000
```

This value can be adjusted based on available RAM and processing performance.

### Processing time

The first execution requires a complete scan of the Wikipedia XML dump to build the SQLite index.

Candidate extraction requires another scan of the XML dump.

Subsequent executions can reuse the index and therefore avoid rebuilding it.

### Data provenance

The pipeline retains the Wikipedia revision ID, source article ID, paragraph and sentence information, and mention offsets.

This information is important for later evidence verification and reproducibility.

### Hyperlinks are not verified relationships

The pipeline extracts hyperlinks as candidate entity connections.

It does not establish that the surrounding text supports a particular Wikidata property.

Relationship extraction and evidence verification are separate stages of the larger multi-hop QA project.

### Index versioning

The SQLite index must correspond to the same Wikipedia dump version being processed.

When the Wikipedia dump changes, create a new index with a new version-specific filename and S3 key.

---

## 10. Current limitations and planned improvements

The current module is an initial implementation of the Wikipedia hyperlink extraction stage.

The following improvements are planned:

- [ ] Add restartable processing with persistent checkpoints.
- [ ] Prevent accidental overwriting of previously generated Parquet files.
- [ ] Add a manifest recording completed batches and processing statistics.
- [ ] Validate that the SQLite index corresponds to the expected Wikipedia dump version.
- [ ] Evaluate moving the QID mapping into SQLite if memory usage becomes excessive.
- [ ] Add detailed statistics for resolved and unresolved target titles and QIDs.
- [ ] Evaluate the handling of Wikipedia templates that contain meaningful textual information.
- [ ] Add automated tests for wikitext parsing, title normalization and entity resolution.
- [ ] Add evidence verification to determine whether extracted sentences support specific relationships.

---

## 11. Role in the larger MultiHop QA project

This module is responsible for producing the initial structured connections between Dutch Wikipedia articles.

It does not generate questions or answers directly.

Its output will be used in subsequent stages:

```text
Wikidata statements
       +
Wikipedia hyperlink candidates
       |
       v
Entity and relationship alignment
       |
       v
Evidence verification
       |
       v
Multi-hop path construction
       |
       v
Question and answer generation
       |
       v
Dutch MultiHop QA dataset
```

The central design principle is to retain the connection between structured knowledge and its textual evidence.

This makes it possible to build a dataset in which multi-hop questions are not only answerable, but also traceable to supporting Wikipedia text.


### Example: Understanding `anchor_text` and `target_title`

Consider this sentence in a Dutch Wikipedia article:

> De Nederlandse schilder de beroemde kunstenaar werd geboren in Zundert.

The actual Wikipedia wikitext could look like this:

```text
De Nederlandse schilder [[Vincent van Gogh|de beroemde kunstenaar]] werd geboren in [[Zundert]].
```

Wikipedia uses the syntax `[[target_title|anchor_text]]` when the displayed text differs from the destination article title.

Our parser extracts the following information:

| Field | First hyperlink | Second hyperlink |
|---|---|---|
| `anchor_text` | de beroemde kunstenaar | Zundert |
| `target_title` | Vincent van Gogh | Zundert |
| `target_qid` | Q5582 (if resolved) | Q10281 (if resolved) |

**What is the difference?**

- `anchor_text`: The visible, clickable text in the source article. It tells us how the destination entity is mentioned.
- `target_title`: The title of the Wikipedia article that the hyperlink points to. It tells us which page is the destination.
- `target_qid`: The Wikidata identifier associated with the destination page, when available.

**Important:** `anchor_text` and `target_title` are not necessarily identical. Wikipedia editors can use alternative names, descriptions, abbreviations, or other expressions as link text.

For example:

```text
[[Amsterdam|the Dutch capital]]
```

produces:

```python
anchor_text = "the Dutch capital"
target_title = "Amsterdam"
```

This distinction is useful for our multi-hop QA dataset because it allows us to preserve the exact wording used in the source article while also identifying the entity to which the hyperlink refers.

A hyperlink is a useful candidate for identifying an entity mention, but it does not automatically prove a relationship between that entity and the source article's subject. The surrounding sentence and paragraph must still be examined as evidence.