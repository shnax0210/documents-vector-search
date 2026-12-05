import json
from typing import Optional, Tuple

import numpy as np

from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.indexes.indexers.base_indexer import BaseIndexer
from main.persisters.disk_persister import DiskPersister
from main.rerankers.base_reranker import BaseReranker

COLLECTION = "collection"
DOCUMENT_CHUNKS = {"a": 4, "b": 2, "c": 2, "d": 64, "e": 1}


class FakeIndexer(BaseIndexer):
    def __init__(self, chunk_ids: list[int]):
        self.chunk_ids = chunk_ids
        self.requested_number_of_results = None

    def get_name(self) -> str:
        return "fake"

    def index_texts(self, ids, texts, items_metadata=None, titles=None) -> None: ...

    def remove_ids(self, ids) -> None: ...

    def serialize(self) -> bytes: ...

    def search(self, text: str, number_of_results: int = 10, filter: Optional[str] = None) -> Tuple[np.ndarray, np.ndarray]:
        self.requested_number_of_results = number_of_results
        return np.array([[0.0] * len(self.chunk_ids)]), np.array([self.chunk_ids[:number_of_results]])

    def get_size(self) -> int:
        return len(self.chunk_ids)

    def support_metadata(self) -> bool:
        return True


class FakeReranker(BaseReranker):
    def __init__(self, scores: dict[str, float]):
        self.scores = scores
        self.passages = []

    def get_name(self) -> str:
        return "fake-reranker"

    def score(self, query: str, passages: list[str]) -> list[float]:
        self.passages = passages
        return [self.scores[passage.split("\n")[0]] for passage in passages]


def create_persister(tmp_path) -> DiskPersister:
    persister = DiskPersister(str(tmp_path))
    mapping = {}
    reverse_mapping = {}
    chunk_id = 0
    for document_id, number_of_chunks in DOCUMENT_CHUNKS.items():
        path = f"{COLLECTION}/documents/{document_id}.json"
        chunks = [{"indexedData": document_id}] + [{"indexedData": f"{document_id}\n\n{document_id}-body{n}"} for n in range(1, number_of_chunks)]
        persister.save_text_file(json.dumps({"id": document_id, "title": document_id, "text": "", "metadata": {"lastModifiedAt": "2026-01-01"}, "chunks": chunks}), path)
        for chunk_number in range(number_of_chunks):
            mapping[str(chunk_id)] = {"documentId": document_id, "documentUrl": document_id, "documentPath": path, "chunkNumber": chunk_number}
            reverse_mapping.setdefault(document_id, []).append(chunk_id)
            chunk_id += 1
    persister.save_text_file(json.dumps(mapping), f"{COLLECTION}/indexes/index_document_mapping.json")
    persister.save_text_file(json.dumps(reverse_mapping), f"{COLLECTION}/indexes/reverse_index_document_mapping.json")
    return persister


def chunks_per_document(result: dict) -> list[tuple[str, int]]:
    return [(document["id"], len(document["matchedChunks"])) for document in result["results"]]


def result_ids(result: dict) -> list[str]:
    return [document["id"] for document in result["results"]]


def test_document_rank_is_rank_of_its_best_chunk(tmp_path):
    indexers = [FakeIndexer([4, 0, 1, 2, 3, 6]), FakeIndexer([6, 4, 0])]
    searcher = DocumentCollectionSearcher(COLLECTION, indexers, create_persister(tmp_path))

    result = searcher.search("query", max_number_of_chunks=10)

    assert result_ids(result) == ["b", "c", "a"]
    assert [document["title"] for document in result["results"]] == ["b", "c", "a"]
    assert [chunk["chunkNumber"] for chunk in result["results"][2]["matchedChunks"]] == [0, 1, 2, 3]


def test_candidate_pool_is_independent_of_returned_chunks(tmp_path):
    indexer = FakeIndexer([0, 1, 4, 6])
    searcher = DocumentCollectionSearcher(COLLECTION, [indexer], create_persister(tmp_path), candidate_pool_size=100)

    result = searcher.search("query", max_number_of_chunks=3)

    assert indexer.requested_number_of_results == 100
    assert chunks_per_document(result) == [("a", 1), ("b", 1), ("c", 1)]


def test_big_document_with_strong_chunks_gets_more_chunks(tmp_path):
    searcher = DocumentCollectionSearcher(COLLECTION, [FakeIndexer([8, 9, 10, 0, 4])], create_persister(tmp_path), rrf_k=1)

    result = searcher.search("query", max_number_of_chunks=3)

    assert chunks_per_document(result) == [("d", 2), ("a", 1)]
    assert [chunk["chunkNumber"] for chunk in result["results"][0]["matchedChunks"]] == [0, 1]


def test_small_documents_do_not_take_extra_chunks_from_next_documents(tmp_path):
    searcher = DocumentCollectionSearcher(COLLECTION, [FakeIndexer([72, 4, 5, 0])], create_persister(tmp_path), rrf_k=1)

    result = searcher.search("query", max_number_of_chunks=3)

    assert chunks_per_document(result) == [("e", 1), ("b", 1), ("a", 1)]


def test_max_number_of_documents_limits_documents_before_allocation(tmp_path):
    searcher = DocumentCollectionSearcher(COLLECTION, [FakeIndexer([8, 9, 10, 0, 4])], create_persister(tmp_path), rrf_k=1)

    result = searcher.search("query", max_number_of_chunks=3, max_number_of_documents=1)

    assert chunks_per_document(result) == [("d", 3)]


def test_reranker_rank_is_fused_with_retrieval_rank(tmp_path):
    reranker = FakeReranker({"a": 0.0, "b": 0.5, "c": 1.0})
    searcher = DocumentCollectionSearcher(COLLECTION, [FakeIndexer([0, 1, 2, 4, 6])], create_persister(tmp_path), reranker=reranker, reranker_top_n=2)

    result = searcher.search("query", max_number_of_chunks=10)

    assert result_ids(result) == ["b", "a", "c"]
    assert reranker.passages == ["a\na-body1\na-body2", "b\nb-body1"]
    assert result["reranker"] == "fake-reranker"
