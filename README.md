# Local Vector Search for Jira, Confluence & Files (with MCP support)

- [Overview](#overview)
- [Updates](#updates)
- [How it works](#how-it-works)
  - [Collection structure](#collection-structure)
  - [Indexers configuration](#indexers-configuration)
- [Setup](#setup)
  - [Authentication](#authentication)
- [CLI usage](#cli-usage)
  - [Commands](#commands)
  - [Create collection for Confluence](#create-collection-for-confluence)
  - [Create collection for Jira](#create-collection-for-jira)
  - [Create collection for local files](#create-collection-for-local-files)
  - [Update collection](#update-collection)
  - [Search](#search)
    - [Filtering by metafields](#filtering-by-metafields)
  - [Fetch](#fetch)
  - [Evaluate](#evaluate)
- [Set up MCP](#set-up-mcp)
  - [Unified MCP (recommended)](#unified-mcp-recommended)
  - [Simple MCP](#simple-mcp)
- [Web UI](#web-ui)
- [Running with Docker (optional)](#running-with-docker-optional)
- [Development](#development)
  - [Run unit tests](#run-unit-tests)
  - [Evaluate files parsing](#evaluate-files-parsing)
- [Good to know](#good-to-know)

## Overview

Index documents from Jira, Confluence, or local files into a local vector database and search them. All data stays on your machine.

**Key features:**
- Jira & Confluence (Server/Data Center and Cloud). Jira ticket = document, Confluence page = document
- Local files (.pdf, .pptx, .docx, etc.) via [Unstructured](https://github.com/Unstructured-IO/unstructured)
- **No data goes to third parties** (except when a remote AI agent uses the MCP server)
- Hybrid search: vector search + BM25 keyword search, Reciprocal Rank Fusion, and an optional cross-encoder reranker
- Incremental updates: no need to rebuild the full index each time
- Filter results by metafields (space, project, date, etc.)
- Extensible design: add more data sources, search engines, or embedding models

**Technologies:** SQLite ([sqlite-vec](https://github.com/asg017/sqlite-vec) and BM25), [ChromaDB](https://github.com/chroma-core/chroma), [sentence-transformers](https://pypi.org/project/sentence-transformers/), [Unstructured](https://github.com/Unstructured-IO/unstructured), [LangChain](https://python.langchain.com/docs/introduction/)

More context: [Medium article](https://medium.com/@shnax0210/mcp-tool-for-vector-search-in-confluence-and-jira-6beeade658ba)

**Contacts:**
- Like it? Star the repository
- Found a bug? [Open an issue](https://github.com/shnax0210/documents-vector-search/issues)
- Want to contribute? Fork the repository and open a pull request
- Want to chat? [LinkedIn](https://www.linkedin.com/in/oleksii-shnepov-841447158/)

## Updates

- See [UPDATES.md](UPDATES.md) for major updates.
- [UPDATES.md](UPDATES.md) may omit minor updates. See the git history for all changes.

## How it works

```mermaid
flowchart TD
    A[1. Create collection] -->|loads & indexes documents| B["Collection stored in ./data/collections/${name}"]
    B --> C{What next?}
    C --> D[2. Update collection]
    C --> E[3. Search via CLI]
    C --> F[4. Search via MCP]
    D -->|indexes only new/changed docs| B
    E -->|search| B
    F -->|search| B
```

1. **Create** a collection — load and index documents from Jira, Confluence, or local files into `./data/collections/{name}`
2. **Update** — re-index only new or changed documents (faster than a full rebuild)
3. **Search** — find documents by text query from the CLI
4. **MCP** — expose search as a tool for AI agents

### Collection structure

```mermaid
graph TD
    A["./data/collections/${name}/"] --> B["documents/"]
    A --> C["indexes/"]
    A --> D["manifest.json"]
    B --- B1["Loaded and converted documents"]
    C --- C1["Vector and keyword index files"]
    D --- D1["Collection metadata: name, last update time, reader config, index list"]
```

See `./main/core/documents_collection_creator.py` for creation and update details. See `./main/core/documents_collection_searcher.py` for search details.

### Indexers configuration

When you create a collection, you can pass a list of `indexers` such as `--indexers "indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5" "indexer_SqlLiteBM25"` (the default value). Each indexer name specifies the vector or keyword database and the embedding model. A double underscore (`__`) separates the database part and the embedding model part:
- `indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5` uses SQLite with the [`sqlite-vec`](https://github.com/asg017/sqlite-vec) extension as the vector database and [`BAAI/bge-small-en-v1.5`](https://huggingface.co/BAAI/bge-small-en-v1.5) as the embedding model. You can use any [sentence-transformers model from Hugging Face](https://huggingface.co/models?pipeline_tag=sentence-similarity&library=sentence-transformers&sort=trending). Add the `embeddings_` prefix and replace `/` with `_slash_`. For example, for [BAAI/bge-m3](https://huggingface.co/BAAI/bge-m3), use `indexer_SqlLiteVector__embeddings_BAAI_slash_bge-m3`. `./main/indexes/indexer_factory.py` configures models that need a query prefix or normalized embeddings (`bge-small-en-v1.5`, `snowflake-arctic-embed-m-v1.5`).
- `indexer_SqlLiteBM25` uses SQLite BM25 as the search engine. It indexes the page title in a separate column with weight 5 and stems words with the `porter` tokenizer. At query time, it removes stopwords and joins the remaining words with `OR`. Collections created before 2026/12/01 keep their content-only BM25 index and work without a rebuild.
- `indexer_ChromaDb__embeddings_sentence-transformers_slash_all-MiniLM-L6-v2` uses `ChromaDb` as the vector database and [`sentence-transformers/all-MiniLM-L6-v2`](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) as the embedding model. Embedding model names follow the same rules as for `indexer_SqlLiteVector`.

You can specify multiple indexers. Reciprocal Rank Fusion combines their search results. Each indexer returns its top `--candidatePoolSize` chunks (default: `100`). A document takes the rank of its best chunk, and the fusion ranks the documents. Search returns the matched chunks of the top documents, up to the requested number of chunks. Each additional chunk from the same document receives a lower score. This score decays slower for documents with more chunks, so a large document receives extra chunks only when they match well. Search omits any document that receives zero chunks.

## Setup

1. Clone the repository
2. Install [uv](https://docs.astral.sh/uv/)
3. Run `uv sync` in the project root

To run the tool with Docker instead of `uv`, see [Running with Docker (optional)](#running-with-docker-optional).

### Authentication

Set the required environment variables before you create or update a Jira or Confluence collection (not needed for local files):

| Platform | Type | Environment Variables |
|---|---|---|
| Confluence Server/DC | Bearer token (recommended) | `CONF_TOKEN` |
| Confluence Server/DC | Login/Password | `CONF_LOGIN`, `CONF_PASSWORD` |
| Confluence Cloud | Email/API token | `ATLASSIAN_EMAIL`, `ATLASSIAN_TOKEN` ([API tokens](https://id.atlassian.com/manage/api-tokens)) |
| Jira Server/DC | Bearer token (recommended) | `JIRA_TOKEN` |
| Jira Server/DC | Login/Password | `JIRA_LOGIN`, `JIRA_PASSWORD` |
| Jira Cloud | Email/API token | `ATLASSIAN_EMAIL`, `ATLASSIAN_TOKEN` ([API tokens](https://id.atlassian.com/manage/api-tokens)) |

The tool detects Cloud vs Server from the URL. It treats URLs that end with `.atlassian.net` as Cloud.

## CLI usage

### Commands

All functionality is available through a single script:

```bash
uv run dvs.py <operation> [arguments]
```

| Operation | Description |
|---|---|
| `create-confluence` | Create a collection from Confluence pages |
| `create-jira` | Create a collection from Jira tickets |
| `create-files` | Create a collection from local files |
| `update` | Re-index new and changed documents of an existing collection |
| `search` | Search in a collection from the command line |
| `fetch` | Fetch document content from a collection by document ID |
| `evaluate` | Evaluate search and text extraction quality of a collection with YAML scenarios |
| `mcp` | Run unified MCP server (all collections, stdio or HTTP) |
| `mcp-single` | Run MCP stdio server for a single collection |
| `web` | Run a local web server to manage, update, and search collections in the browser |

Every operation has its own arguments, each with a short and a long form (e.g. `-c` / `--collection`). Run `uv run dvs.py <operation> --help` to see all of them.

### Create collection for Confluence

```bash
uv run dvs.py create-confluence \
  --collection "confluence" \
  --url "${baseConfluenceUrl}" \
  --cql "${confluenceQuery}"
```

- `--collection` — collection name for later updates and searches. The tool stores the collection in `./data/collections/{name}`
- `--url` — Confluence base URL (e.g., `https://confluence.example.com` or `https://your-domain.atlassian.net`)
- `--cql` — Confluence query, e.g., `"(space = 'MySpace') AND (lastModified >= '2025-01-01')"`

### Create collection for Jira

```bash
uv run dvs.py create-jira \
  --collection "jira" \
  --url "${baseJiraUrl}" \
  --jql "${jiraQuery}"
```

- `--url` — Jira base URL (e.g., `https://jira.example.com` or `https://your-domain.atlassian.net`)
- `--jql` — Jira query, e.g., `"project = MyProject AND created >= -183d"`

### Create collection for local files

```bash
uv run dvs.py create-files --basePath "${pathToFolder}"
```

- Collection name defaults to the last folder name. Override it with `--collection {name}`
- By default, the tool skips unreadable files. Use `--failFast` to stop on the first error
- Filter files with `--includePatterns "regex1" "regex2"` and `--excludePatterns "regex1" "regex2"`
- The tool parses files with [Unstructured](https://github.com/Unstructured-IO/unstructured). The [Docker image](#running-with-docker-optional) contains all the necessary system packages. With a local `uv` setup, scanned PDFs, images and some formats (`.doc`, `.ppt`, `.rtf`, `.epub`, ...) need [extra software](https://docs.unstructured.io/open-source/installation/full-installation#full-installation)
- `--partitionStrategy` — how the tool parses PDFs and images (default: `auto`). The collection keeps the strategy, and `update` uses it. For measurements, see [Evaluate files parsing](#evaluate-files-parsing)

| Strategy | Description |
|---|---|
| `auto` | Reads the text layer of a PDF. If the PDF has no text layer, uses OCR (Tesseract). Best search quality for the indexing time |
| `fast` | Reads only the text layer. Scanned PDFs and images give no text |
| `hi_res` | Finds the page layout with a model, then reads the text or uses OCR. Better tables, but approximately 5 times slower than `auto` |
| `ocr_only` | Uses OCR on all pages, also on PDFs that have a text layer |

### Update collection

```bash
uv run dvs.py update --collection "${collectionName}"
```

### Search

```bash
uv run dvs.py search \
  --collection "${collectionName}" \
  --query "How to set up react project locally"
```

- `--excludeMatchedChunksText` — do not include the text of matched chunks in results (the text is included by default)
- `--filter` — filter by metafields (see below)
- `--rrfK` — RRF constant for multi-index fusion (default: `60`)
- `--candidatePoolSize` — number of chunks that each index gives to the fusion (default: `100`)
- `--reranker [model]` — re-score the top documents with a cross-encoder (off by default, default model: `mixedbread-ai/mxbai-rerank-base-v1`). The reranker reads the page title and the 2 best matched chunks of each document. Search fuses the reranker rank with the initial search rank. Reranking adds 1–6 s per query, so use it for agents or batch jobs
- `--rerankerTopN` — number of top documents that the reranker re-scores (default: `50`)

#### Filtering by metafields

Filtering works with ChromaDB, SQLite BM25, and SQLite Vector indexes.

**Syntax:**
```
field operator "value" and/or field operator "value"
```

Operators: `=`, `!=`, `>`, `>=`, `<`, `<=`. Use `and` or `or` to join conditions (do not mix both in one group).

**Confluence metafields:**

| Field | Description |
|---|---|
| `space` | Space key |
| `createdAt` | Page creation date |
| `createdBy` | Creator email (lowercase) |
| `lastModifiedAt` | Last update date |

**Examples:**
```bash
--filter 'space = "SPACE_KEY"'
--filter 'space = "SPACE_KEY" and lastModifiedAt > "2026-01-01"'
--filter '(space = "SPACE_KEY1" or space = "SPACE_KEY2") and lastModifiedAt > "2026-01-01"'
```

**Jira metafields:**

| Field | Description |
|---|---|
| `project` | Project key |
| `type` | Issue type (Bug, Task, Story, ...) |
| `status` | Status (Open, In Progress, Done, ...) |
| `priority` | Priority (High, Medium, Low, ...) |
| `epic` | Epic or parent issue key |
| `assignee` | Assignee email (lowercase) |
| `createdAt` | Issue creation date |
| `createdBy` | Creator email (lowercase) |
| `lastModifiedAt` | Last update date |

**Examples:**
```bash
--filter 'project = "PROJ"'
--filter 'project = "PROJ" and lastModifiedAt > "2026-01-01"'
--filter '(project = "PROJ1" or project = "PROJ2") and lastModifiedAt > "2026-01-01"'
```

**Files metafields:**

| Field | Description |
|---|---|
| `createdAt` | File creation date |
| `lastModifiedAt` | Last update date |
| `folder1` | First subfolder of the file path |
| `folder2` | Second subfolder of the file path |
| `folderN` | Nth subfolder of the file path (present only when the path has at least N subfolders) |

**Examples:**
```bash
--filter 'folder1 = "docs"'
--filter 'folder1 = "docs" and folder2 = "api"'
--filter '(folder2 = "api" or folder2 = "presentations") and lastModifiedAt > "2026-01-01"'
```

### Fetch

```bash
uv run dvs.py fetch \
  --collection "${collectionName}" \
  --id "${documentId}"
```

- `--id` — document ID to fetch (required)
- `--startLine` / `--endLine` — line range to return (default: 1–200)
- `--format` — output format: `json`, `json_with_indent` (default), or `toon`

### Evaluate

Write one YAML file for each scenario. The file name (without `.yaml`) is the scenario id. The keys of the file set the scenario kind. A folder can contain scenarios of the two kinds.

A search scenario checks the search results for a query:

```yaml
query: change the application theme
filter: folder1 = "docs"        # optional
maxNumberOfDocuments: 3         # optional, default: 10
expectedDocuments:
  - id: docs/guide.pdf
    relevance: 2                # optional, default: 1, gain for nDCG
  - id: docs/setup.txt
```

An extraction scenario checks the document text that the collection keeps (the text that `fetch` returns). Use it to measure how well the tool parses files:

```yaml
document: docs/guide.pdf
expectedPhrases:
  - Open the settings page
  - change the application theme
```

Then run all scenarios against a collection:

```bash
uv run dvs.py evaluate \
  --collection "${collectionName}" \
  --minScore recall=0.8 \
  --minScore phraseRecall=0.8
```

- `--scenarios` — folder with `*.yaml` scenarios (default: `./data/evaluations/{collection}/scenarios`)
- `--minScore` — minimum mean score for a metric in `name=value` format (`0` to `1`). Pass this flag multiple times to check several metrics. If a mean score is below its minimum, the command exits with code `1`. If no scenario has the metric, the command fails
- `--indexes` / `--rrfK` / `--candidatePoolSize` / `--reranker` / `--rerankerTopN` — same as in `search`. Use them to compare search setups

The command writes `report.json` and `report.html` to `./data/evaluations/{collection}/reports/{timestamp}`.

The command calculates the metrics of each scenario, then aggregates each metric as mean, min, median, and max of the scenarios that have the metric. Search metrics use the top `maxNumberOfDocuments` results:

| Metric | Scenario kind | Description |
|---|---|---|
| `precision` | search | Found expected documents / number of results |
| `recall` | search | Found expected documents / number of expected documents |
| `f1` | search | Harmonic mean of precision and recall |
| `mrr` | search | 1 / rank of the first expected document (0 when the results contain no expected document) |
| `ndcg` | search | Normalized discounted cumulative gain with `relevance` as gain |
| `phraseRecall` | extraction | Found expected phrases / number of expected phrases |

Before `phraseRecall` compares a phrase with the document text, it normalizes the two texts: Unicode NFKC, lowercase, remove each hyphen and the whitespace after it, keep only the words with one space between them. Thus line breaks, hyphenation and punctuation do not change the result.

## Set up MCP

There are two MCP server operations:

| Operation | Best for | Key differences |
|---|---|---|
| `dvs.py mcp` | Modern AI models | All collections in one server. AI model chooses collection, filter, and number of chunks. Supports stdio and HTTP transport. |
| `dvs.py mcp-single` | Simpler AI models or restricted setups | One collection per server. CLI arguments set the collection, filter, and other options. Supports stdio only. |

### Unified MCP (recommended)

Add to your MCP config (e.g., `.vscode/mcp.json` for VS Code + GitHub Copilot):

```json
{
    "servers": {
        "dvs": {
            "type": "stdio",
            "command": "uv",
            "args": [
                "--directory", "${fullPathToRootProjectFolder}",
                "run", "dvs.py", "mcp"
            ]
        }
    }
}
```

- The server loads all collections from `./data/collections/` automatically
- Use `--collections "name1" "name2"` to expose only specific collections
- Use `--rrfK {number}` to tune Reciprocal Rank Fusion behavior for multi-index search
- Use `--reranker` to re-score the top documents with a cross-encoder ([details](#search))
- Use `--defaultNumberOfChunks {number}` and `--maxNumberOfChunks {number}` to set the default and maximum number of text chunks per search

Or start an HTTP server:

```bash
uv run dvs.py mcp --http --httpPort 8000
```

Then add this MCP configuration:

```json
{
    "servers": {
        "dvs": {
            "type": "http",
            "url": "http://localhost:8000/mcp"
        }
    }
}
```

### Simple MCP

```json
{
    "servers": {
        "search_${collectionName}": {
            "type": "stdio",
            "command": "uv",
            "args": [
                "--directory", "${fullPathToRootProjectFolder}",
                "run", "dvs.py", "mcp-single",
                "--collection", "${collectionName}"
            ]
        }
    }
}
```

- Replace `${collectionName}` and `${fullPathToRootProjectFolder}` with real values
- Use `--maxNumberOfChunks {number}` to cap the number of returned text chunks (more chunks improve recall, but may exceed the model context window)
- Use `--rrfK {number}` to tune Reciprocal Rank Fusion behavior for multi-index search
- Use `--reranker` to re-score the top documents with a cross-encoder ([details](#search))
- Use `--filter` for metafield filtering ([details](#filtering-by-metafields))

**Prompt examples:**
- "Find info about AI use cases, search on Confluence, include all used links"
- "Find info about PDP carousel, search on Jira, include all used links"

## Web UI

Start the web server:

```bash
uv run dvs.py web
```

Then open `http://127.0.0.1:8080` in your browser.

- `--host` — address that the server listens on (default: `127.0.0.1`)
- `--port` — port of the server (default: `8080`)
- `--rrfK` / `--candidatePoolSize` / `--reranker` / `--rerankerTopN` — same as in `search` ([details](#search))

The page has these tabs:

| Tab | Description |
|---|---|
| Collections | Shows all collections from `./data/collections/` with their creation and update times. Click the name of a collection to show or hide its `manifest.json`. The Created time comes from `createdTime` in `manifest.json`. Collections created before 2026/12/05 do not have this field, so the page shows the creation time of the collection folder if the file system has it, otherwise `—`. Each row has a Search button and one button for each operation on an existing collection (`update`, `evaluate`). An operation that has only the `--collection` argument starts after you confirm it. Other operations open a form |
| Create | Starts `create-confluence`, `create-jira`, or `create-files` |
| Search | Searches in a collection. Each result shows the title, the URL and the matched chunks. "Show document content" shows the document content in the result, the same as `fetch` |
| Jobs | Shows the status and the log of each job. The Cancel button stops a running job. The Restart button starts a new job with the same operation and arguments. The server keeps each job and its log in `./data/jobs/{id}/`, so the jobs stay after a server restart. A job that was running when the server stopped has the status `interrupted` |
| Tokens | Sets and clears the [authentication](#authentication) environment variables. The page never shows token values. It shows only whether each token is set |

The server runs `create-confluence`, `create-jira`, `create-files`, `update`, and `evaluate` as `dvs.py` jobs. The server makes the form of each operation from the CLI arguments of the operation. Thus, the forms have the same fields as `uv run dvs.py <operation> --help`. Only one job runs at a time. The server rejects a new job while a job runs.

The server keeps the tokens in memory only:
- The environment variables of the server at start are the initial values of the tokens
- When you change a token on the page, the server does not save it. The change is lost when the server stops

> **Warning:** The server has no authentication. Each user who can open the page can set tokens and run jobs with them. The default host `127.0.0.1` accepts connections only from your machine. Do not use `--host 0.0.0.0` on a shared network: it exposes the tokens and the job execution to all users on the network.

## Running with Docker (optional)

Use the `Dockerfile` to run the tool in a container without Python or `uv` on your host machine.

The build uses your local copy of the repository. The image contains all that [Unstructured](https://github.com/Unstructured-IO/unstructured) needs to parse files: Tesseract OCR (scanned PDFs and images), poppler, LibreOffice (`.doc`, `.ppt`, `.xls`), pandoc (`.rtf`, `.epub`, `.odt`), libmagic, the NLTK data and the `yolox` layout model for `--partitionStrategy hi_res`. Thus, the image size is approximately 4 GB.

1. Clone the repository. Build the Docker image:
```bash
docker build -t documents-vector-search .
```

- OCR uses English by default. To add more [Tesseract languages](https://tesseract-ocr.github.io/tessdoc/Data-Files-in-different-versions.html), use the `TESSERACT_LANGS` build arg, e.g., `docker build --build-arg TESSERACT_LANGS="eng deu fra" -t documents-vector-search .`

2. Run any command from [CLI usage](#cli-usage) with `docker run` and mount `./data`:
```bash
docker run --rm \
  -v $(pwd)/data:/app/data \
  -e CONF_TOKEN="${yourToken}" \
  documents-vector-search \
  uv run dvs.py create-confluence \
    --collection "confluence" \
    --url "${baseConfluenceUrl}" \
    --cql "${confluenceQuery}"
```

- Mount `-v $(pwd)/data:/app/data` so collections and caches persist on your host machine
- Pass credentials with `-e ENV_VAR=value` (see [Authentication](#authentication))
- For `create-files`, mount the host folder that contains your files (e.g., `-v "${pathToFolder}":/app/files`) and pass `--basePath /app/files`
- The container downloads the embedding and reranker models from Hugging Face when it uses them for the first time. To keep the models between runs, mount a named volume: `-v dvs-hf:/root/.cache/huggingface`. Docker copies the models of the image into a new volume, thus the layout model stays available
- To run fully offline after the models are downloaded, add `-e HF_HUB_OFFLINE=1`. If there is no network and you do not set this variable, each model load waits for Hugging Face retries

3. Run the unified MCP HTTP server in Docker:
```bash
docker run --rm \
  -p 8000:8000 \
  -v $(pwd)/data:/app/data \
  documents-vector-search \
  uv run dvs.py mcp --http --httpPort 8000
```

Then configure your MCP client to connect to `http://localhost:8000/mcp` (see [Unified MCP (recommended)](#unified-mcp-recommended)).

## Development

### Run unit tests

If you develop the tool, you can run unit tests:

```
uv run pytest
```

This command also runs the integration tests in `tests/integration` against fake Jira and Confluence APIs. On the first run, the tests download `bge-small-en-v1.5`, `all-MiniLM-L6-v2`, and `ms-marco-MiniLM-L-6-v2` from Hugging Face.

### Evaluate files parsing

`./evaluations/pdfs` contains a public PDF corpus to measure how well the tool parses files: 12 arXiv NLP papers and NIST publications (337 pages). `scenarios` contains 38 search scenarios and 12 extraction scenarios (one for each PDF, 8 expected phrases each). `download.py` converts 3 of the PDFs (`scanned: true` in `sources.yaml`) to image-only PDFs to test OCR. Run the commands in Docker, because the image contains all the parsing software:

```bash
docker build -t documents-vector-search .
alias dvs-docker='docker run --rm -v $(pwd)/data:/app/data -v $(pwd)/evaluations:/app/evaluations -v dvs-hf:/root/.cache/huggingface documents-vector-search'

dvs-docker uv run python evaluations/pdfs/download.py

for strategy in fast auto hi_res; do
  dvs-docker uv run dvs.py create-files --basePath data/eval-files/pdfs --collection pdfs-$strategy --partitionStrategy $strategy
  dvs-docker uv run dvs.py evaluate --collection pdfs-$strategy --scenarios evaluations/pdfs/scenarios
done
```

- `evaluate` does not parse the files again: it uses the collection, thus you can also run it without Docker
- `evaluate` writes `phraseRecall` (extraction scenarios) and the search metrics (search scenarios) to the same report. Use `--minScore phraseRecall=0.8` to make the command fail if the parsing becomes worse

Results on 2026/12/03 (Docker with 4 CPUs, default indexers, 38 search scenarios, 12 extraction scenarios):

| Setup | nDCG | Recall | MRR | Phrase recall | Files without text | Indexing time |
|---|---|---|---|---|---|---|
| Docker image before 2026/12/03 | - | - | - | - | 12 (all fail, no `libxcb`) | - |
| `auto` without OCR software (local `uv` setup) | 0.623 | 0.636 | 0.671 | 0.698 | 3 (scanned PDFs fail) | - |
| `fast` | 0.623 | 0.636 | 0.671 | 0.698 | 3 | 81 s |
| `auto` (default) | 0.953 | 1.000 | 0.947 | 0.854 | 0 | 201 s |
| `hi_res` | 0.949 | 0.991 | 0.947 | 0.896 | 0 | 1046 s |

- `hi_res` reads more text from tables, but it does not give better search results on this corpus
- Two more changes did not improve the search results, thus the tool does not use them:
  - Remove the `Header`, `Footer` and `PageNumber` elements: the same results for `auto` and `hi_res`
  - Use `infer_table_structure` and HTML tables for `hi_res`: nDCG 0.944, 18% slower

## Good to know

- **Incremental updates** — `update` re-indexes only new and changed documents. It reads `lastModifiedDocumentTime` from `manifest.json` and subtracts a 5-minute buffer for Jira and Confluence to catch concurrent updates.
- **Caching** — Jira and Confluence collection creation caches downloaded documents in `./data/caches/{hash}`. Identical parameters reuse the same cache. To fetch fresh data, run `update` after creation or remove the cache folder.
- **All CLI options** — run `uv run dvs.py <operation> --help` to see all parameters for an operation.
