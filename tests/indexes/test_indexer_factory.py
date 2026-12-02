import numpy as np
import pytest

from main.indexes.indexer_factory import create_indexer
from main.persisters.disk_persister import DiskPersister

BGE_QUERY_PREFIX = "Represent this sentence for searching relevant passages: "


def create_embedder(tmp_path, indexer_name: str):
    return create_indexer(indexer_name, "collection", DiskPersister(str(tmp_path))).embedder


def test_bge_small_embeds_queries_with_prefix_and_passages_without_it(tmp_path):
    embedder = create_embedder(tmp_path, "indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5")

    query = embedder.embed_query("install the application")

    assert np.allclose(query, embedder.embed(BGE_QUERY_PREFIX + "install the application"))
    assert not np.allclose(query, embedder.embed("install the application"), atol=1e-2)
    assert np.linalg.norm(query) == pytest.approx(1.0, abs=1e-3)


def test_minilm_embeds_queries_as_passages(tmp_path):
    embedder = create_embedder(tmp_path, "indexer_SqlLiteVector__embeddings_sentence-transformers_slash_all-MiniLM-L6-v2")

    assert np.array_equal(embedder.embed_query("install the application"), embedder.embed("install the application"))
