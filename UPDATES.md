# Updates

## 2026/12/05 — Web UI: `dvs.py web`
- New `web` operation: `uv run dvs.py web` starts a local web server (default `http://127.0.0.1:8080`, change it with `--host` and `--port`). The searcher arguments are the same as in `mcp`;
- The page shows all collections and lets you set tokens, create, update, evaluate, and search collections;
- Create, update and evaluate run as `dvs.py` jobs with a live log. The forms come from the CLI arguments of each operation. Only one job runs at a time;
- The server keeps jobs and their logs in `./data/jobs/{id}/`, so they stay after a server restart. The Restart button of a job starts a new job with the same arguments;
- New collections keep their creation time in `createdTime` of `manifest.json`. `update` keeps it;
- Search results of `search`, `mcp` and `mcp-single` have a `title` field when the document has a title (Confluence: the path of page titles);
- The server has no authentication and keeps tokens in memory only. Do not use `--host 0.0.0.0` on a shared network. See [Web UI](README.md#web-ui).

## 2026/12/03 — Docker image parses scanned PDFs and all Unstructured formats, `--partitionStrategy` for `create-files`, extraction scenarios for `evaluate`
- The Docker image is built from the local copy of the repository (no `git clone`) and contains Tesseract OCR, poppler, LibreOffice, pandoc, libmagic, the NLTK data and the `yolox` layout model. The `TESSERACT_LANGS` build arg adds OCR languages. The image size is approximately 4 GB;
- The old Docker image could not parse PDFs at all: each PDF failed with `libxcb.so.1: cannot open shared object file`;
- `create-files` has a new `-t` / `--partitionStrategy` argument (`auto`, `fast`, `hi_res`, `ocr_only`, default `auto`). The collection keeps the strategy, and `update` uses it. Existing collections use `auto`;
- Fixed the log of file read errors: it showed `--- Logging error ---` instead of the error;
- `evaluate` has a second scenario kind: an extraction scenario (`document` + `expectedPhrases`) checks the document text that the collection keeps. The new metric is `phraseRecall`, `--minScore phraseRecall=0.8` works. The scenario keys set the kind. Search scenarios do not change. See [Evaluate](README.md#evaluate);
- New PDF corpus for parsing evaluation in `./evaluations/pdfs` (12 PDFs, 3 of them scanned, 38 search scenarios, 12 extraction scenarios). In Docker, `auto` gives nDCG 0.953 (before: 0.623), recall 1.000 (before: 0.636), MRR 0.947 (before: 0.671) and phrase recall 0.854 (before: 0.698), because scanned PDFs get text with OCR. See [Evaluate files parsing](README.md#evaluate-files-parsing).

## 2026/12/01 — Better search accuracy, `bge-small-en-v1.5` is default now, optional reranker
- BM25 query joins words with `OR` and removes stopwords, new BM25 indexes keep the page title in a separate column with weight 5 and stem words (`porter`);
- Fusion ranks documents instead of chunks: the rank of a document is the rank of its best chunk, each index gives 100 chunks (`--candidatePoolSize`) independent of the number of returned chunks;
- Returned chunks are selected by score instead of round-robin: each extra chunk of the same document has less value, slower for big documents, so a big document with many matching chunks gets more than one chunk;
- Confluence body chunks start with the page title path, so each chunk is understandable alone;
- New collections use `indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5` (query prefix, normalized embeddings, 256 tokens);
- Optional cross-encoder reranker for `search`, `evaluate`, `mcp` and `mcp-single`: `--reranker [model]` (default model `mixedbread-ai/mxbai-rerank-base-v1`);
- Existing collections work without changes, recreate them to get the title and model improvements. On a Confluence collection with 108 evaluation scenarios, nDCG goes from 0.612 to 0.729 (0.743 with the reranker).

## 2026/08/15 — New `SqlLiteVector` indexer, it's default now
- Added `indexer_SqlLiteVector__embeddings_...` indexer: vector search in SqlLite via [`sqlite-vec`](https://github.com/asg017/sqlite-vec) extension, supports the same metafields filtering syntax as other indexers;
- The indexer consumes less memory and has only slightly worse performance as ChromaDb one very big collections.

## 2026/08/15 — FAISS support removed (BREAKING CHANGE!)
- `indexer_FAISS_IndexFlatL2` indexer and `faiss-cpu` dependency are removed, `ChromaDb` and `SqlLiteBM25` remain the only indexers;
- Collections created with `indexer_FAISS_IndexFlatL2` are no longer supported and must be recreated with `indexer_ChromaDb__embeddings_...` and/or `indexer_SqlLiteBM25` indexers.

## 2026/08/15 — Single `dvs.py` entry point (BREAKING CHANGE!)
- All root scripts are replaced by one script with operations: `uv run dvs.py <operation>`, where operation is one of `create-confluence`, `create-jira`, `create-files`, `update`, `search`, `fetch`, `mcp` (unified MCP server) or `mcp-single` (one collection per MCP server);
- Each operation has its own arguments, every argument has a short and a long form (e.g. `-c` / `--collection`), single dash long forms like `-collection` are removed;
- Unified MCP HTTP port argument is renamed from `--http-port` to `-p` / `--httpPort`;
- MCP configs must be updated: `"args": ["--directory", "${fullPathToRootProjectFolder}", "run", "dvs.py", "mcp"]`.

## 2026/05/12
- Updated SqlLite indexer to use file based storage instead of inmemory one, since inmemory one has limitation on number data loaded what caused fails for very big collections. Existing collections will be mograted to the new format automatically during first usage.

## 2026/04/22
- Added unified MCP adapter (`collection_search_unified_mcp_adapter.py`): serves all collections from one MCP server, AI model can choose collection, filter results by metadata and control number of returned chunks. Supports stdio and HTTP transport. The previous simple MCP adapter (`collection_search_mcp_stdio_adapter.py`) is still available for simpler setups.

## 2026/04/20
- Fixed https://github.com/shnax0210/documents-vector-search/issues/15
- Improved Confluence update query to ave only 5 mins of overlap between two updates;

## 2026/04/07
- Improved Jira incremental indexing:
	- Collection updates now use precise Jira watermark query (`updated >= "YYYY/MM/DD HH:mm"`) with a short overlap window by default;

## 2026/04/02
- Removed ability to fetch document by url, since it causes issues when user provides an url that a bit different from the one in a collection;
- Extracted updates to seprate file;
- Reduced number of returned chunks to 50 from 100 in MCP, since it looks like 50 is enough for most of searches.

## 2026/03/26 — ChromaDB collection folder storage improvment
- Updated ChromaDB indexer to avoid temp folder usage in runtime and store data in native ChromaDB format directly in collection folder without any transformation. It also improves performace.
- Existing collections will be automatically migrated to the new format durign first usage.

## 2026/02/24 - More embedding models, TOON format for MCP, fetch document script and tool, subfolders metadata
- Ability to use any embedding model form next [list](https://huggingface.co/models?pipeline_tag=sentence-similarity&library=sentence-transformers&sort=trending). Check [How it works](#how-it-works) section for details;
- MCP now supports [TOON](https://github.com/toon-format/toon) format for MCP;
- `collection_fetch_cmd_adapter.py` and MCP tool to fetch document from collection by id or url. For example, the tool can be useful when you need to find similar Jira ticket or Confluence to some existing one;
- Subfolders metadata for files.

## 2026/02/24 — Faster Chroma deserialization (interface preserved)
- New Chroma index payload format stores/restores the underlying Chroma storage directly, avoiding full Python-level embeddings replay during load and end up with significant performance gain (x2-x20 depends from a case);
- Existing collections remain supported (backward-compatible load path for previous payload format).

## 2026/02/22 — SQLite BM25, Reciprocal Rank Fusion, common filter syntax
- BM25 keyword search via SQLite
- Multi-index search with Reciprocal Rank Fusion
- Common filter syntax for ChromaDB and SQLite: `--filter 'space = "SPACE_KEY" and lastModifiedAt > "2026-01-01"'`

## 2026/01/25 — ChromaDB and metafields filtering

ChromaDB added as default vector database (replaces FAISS) with metafield filtering support. To use FAISS instead, pass `--indexes "indexer_FAISS_IndexFlatL2__embeddings_all-MiniLM-L6-v2"` during collection creation.
