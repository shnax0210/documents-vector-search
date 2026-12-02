import os
import sqlite3

import numpy as np
import pytest

from main.indexes.indexers.sqllite_indexer import SqlliteIndexer


def search_ids(indexer: SqlliteIndexer, text: str) -> list[int]:
    _, ids = indexer.search(text, number_of_results=10)
    return ids[0].tolist()


@pytest.fixture
def indexer(tmp_path) -> SqlliteIndexer:
    indexer = SqlliteIndexer("indexer_SqlLiteBM25", str(tmp_path))
    indexer.index_texts(
        np.array([0, 1, 2, 3]),
        ["Jenkins guide", "Jenkins guide\n\nHow to connect Jenkins to the server", "Office\n\nGitLab runners for Jenkins jobs", "Office\n\nWhat is it"],
        titles=["Jenkins guide", "Jenkins guide", "Office", "Office"],
    )
    return indexer


def test_or_query_matches_chunks_without_all_words(indexer: SqlliteIndexer):
    assert set(search_ids(indexer, "how to connect Jenkins to GitLab")) == {0, 1, 2}


def test_query_matches_other_word_forms(indexer: SqlliteIndexer):
    assert search_ids(indexer, "connecting") == [1]


def test_stopwords_only_query_falls_back_to_original_words(indexer: SqlliteIndexer):
    assert search_ids(indexer, "what is it") == [3]


def test_title_column_ranks_title_matches_first(indexer: SqlliteIndexer):
    assert search_ids(indexer, "jenkins")[-1] == 2


def test_title_prefix_is_not_indexed_as_content(indexer: SqlliteIndexer, tmp_path):
    conn = sqlite3.connect(os.path.join(tmp_path, "bm25.db"))

    assert conn.execute("SELECT title, content FROM documents WHERE doc_id = '1'").fetchone() == ("Jenkins guide", "How to connect Jenkins to the server")
    assert conn.execute("SELECT title, content FROM documents WHERE doc_id = '0'").fetchone() == ("Jenkins guide", "Jenkins guide")


def test_collection_with_content_only_schema_keeps_working(tmp_path):
    conn = sqlite3.connect(os.path.join(tmp_path, "bm25.db"))
    conn.execute("CREATE VIRTUAL TABLE documents USING fts5(doc_id UNINDEXED, content)")
    conn.execute("CREATE TABLE metadata (doc_id TEXT PRIMARY KEY, data JSON)")
    conn.commit()
    indexer = SqlliteIndexer("indexer_SqlLiteBM25", str(tmp_path))

    indexer.index_texts(np.array([0, 1]), ["Jenkins guide\n\nconnect to the server", "GitLab runners"], titles=["Jenkins guide", None])

    assert set(search_ids(indexer, "how to connect Jenkins to GitLab")) == {0, 1}
