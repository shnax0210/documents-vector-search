import argparse

DEFAULT_INDEXERS = ["indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5", "indexer_SqlLiteBM25"]

DEFAULT_RERANKER_MODEL = "mixedbread-ai/mxbai-rerank-base-v1"

FORMAT_CHOICES = ["json", "json_with_indent", "toon"]


def add_collection_argument(parser: argparse.ArgumentParser, required: bool = True, help: str = "Collection name (will be used as root folder name)") -> None:
    parser.add_argument("-c", "--collection", required=required, help=help)


def add_indexers_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-i", "--indexers", required=False, default=DEFAULT_INDEXERS, nargs="+", help="List of indexer names")


def add_indexes_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-i", "--indexes", required=False, default=None, nargs="+",
                        help="Index(es) for search. Multiple can be specified (e.g. --indexes index1 index2). If not specified, all available indexes are used. Multiple indexes are combined using Reciprocal Rank Fusion.")


def add_searcher_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-k", "--rrfK", required=False, type=int, default=60,
                        help="RRF constant for multi-index search fusion. Higher values reduce rank impact.")
    parser.add_argument("--candidatePoolSize", required=False, type=int, default=100,
                        help="Number of chunks that each index gives to the fusion step, independent of the number of returned chunks (default: 100)")
    parser.add_argument("-r", "--reranker", required=False, nargs="?", const=DEFAULT_RERANKER_MODEL, default=None,
                        help=f"Re-score the top documents with a cross-encoder model (slower, 1-6 s for each search). Without a value, {DEFAULT_RERANKER_MODEL} is used. Off by default.")
    parser.add_argument("--rerankerTopN", required=False, type=int, default=50,
                        help="Number of top documents that the reranker re-scores (default: 50)")


def build_searcher_options(args: dict) -> dict:
    return {
        "rrf_k": args["rrfK"],
        "candidate_pool_size": args["candidatePoolSize"],
        "reranker_model": args["reranker"],
        "reranker_top_n": args["rerankerTopN"],
    }


def add_filter_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-l", "--filter", required=False, default=None,
                        help="""Filter query for search. Uses common syntax: 'field operator "value"'. Multiple conditions can be combined with 'and'/'or'. Examples: --filter 'space = "SPACE_KEY"', --filter 'space = "SPACE_KEY" and lastModifiedAt > "2026-01-01"'""")


def add_chunk_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-s", "--chunkSize", required=False, type=int, default=1000, help="Chunk size for text splitting (default: 1000)")
    parser.add_argument("-o", "--chunkOverlap", required=False, type=int, default=100, help="Chunk overlap for text splitting (default: 100)")


def add_format_argument(parser: argparse.ArgumentParser, default: str = "json_with_indent") -> None:
    parser.add_argument("-f", "--format", required=False, default=default, choices=FORMAT_CHOICES,
                        help=f"Output format for the result (default: {default})")
