import json
import math
from typing import List, Optional

from ..indexes.indexers.base_indexer import BaseIndexer
from ..persisters.base_persister import BasePersister
from ..rerankers.base_reranker import BaseReranker
from ..utils.title_prefix import remove_title_prefix

class DocumentCollectionSearcher:
    __RERANKER_WEIGHT = 2.0
    __RERANKER_BODY_CHUNKS = 2
    __CHUNK_DECAY_STRENGTH = 1.5

    def __init__(self,
                 collection_name: str,
                 indexers: List[BaseIndexer],
                 persister: BasePersister,
                 rrf_k: int = 60,
                 candidate_pool_size: int = 100,
                 reranker: Optional[BaseReranker] = None,
                 reranker_top_n: int = 50):
        if rrf_k <= 0:
            raise ValueError("rrf_k should be greater than 0")
        if candidate_pool_size <= 0:
            raise ValueError("candidate_pool_size should be greater than 0")
        if reranker_top_n <= 0:
            raise ValueError("reranker_top_n should be greater than 0")

        self.collection_name = collection_name
        self.__indexers = indexers
        self.__persister = persister
        self.__rrf_k = rrf_k
        self.__candidate_pool_size = candidate_pool_size
        self.__reranker = reranker
        self.__reranker_top_n = reranker_top_n

    def search(self, 
               text, 
               max_number_of_chunks=15, 
               max_number_of_documents=None, 
               include_text_content=False, 
               include_all_chunks_content=False, 
               include_matched_chunks_content=False,
               filter: Optional[str] = None) -> dict:
        if filter:
            for indexer in self.__indexers:
                if not indexer.support_metadata():
                    raise NotImplementedError(f"Filter works only with indexers that support metadata (chromadb), {indexer.get_name()} does not support it.")

        index_document_mapping = json.loads(self.__persister.read_text_file(f"{self.collection_name}/indexes/index_document_mapping.json"))
        reverse_index_document_mapping = json.loads(self.__persister.read_text_file(f"{self.collection_name}/indexes/reverse_index_document_mapping.json"))
        pool_size = max(self.__candidate_pool_size, max_number_of_chunks)
        chunk_lists = [self.__search_chunk_ids(indexer, text, pool_size, filter) for indexer in self.__indexers]

        chunk_scores = dict(self.__fuse(chunk_lists))
        matched_chunks = self.__group_by_document(chunk_scores, index_document_mapping)
        document_ids = [document_id for document_id, _ in self.__fuse([self.__rank_documents(chunk_ids, index_document_mapping) for chunk_ids in chunk_lists])]

        if self.__reranker:
            document_ids = self.__rerank(text, document_ids, matched_chunks, index_document_mapping)
        if max_number_of_documents:
            document_ids = document_ids[:max_number_of_documents]

        selected_chunks = self.__select_chunks(document_ids, matched_chunks, chunk_scores, reverse_index_document_mapping, max_number_of_chunks)

        return {
            "collection": self.collection_name,
            **self.get_details(),
            "results": [self.__build_document_result(chunk_ids, chunk_scores, index_document_mapping, include_text_content, include_all_chunks_content, include_matched_chunks_content)
                        for chunk_ids in selected_chunks.values()],
        }

    def get_details(self) -> dict:
        return {
            "indexers": [indexer.get_name() for indexer in self.__indexers],
            "reranker": self.__reranker.get_name() if self.__reranker else None,
        }

    def __search_chunk_ids(self, indexer, text, pool_size, filter):
        _, indexes = indexer.search(text, pool_size, filter)
        return [int(chunk_id) for chunk_id in indexes[0]]

    def __fuse(self, ranked_lists, weights=None):
        scores = {}
        for weight, ranked_items in zip(weights or [1.0] * len(ranked_lists), ranked_lists):
            for rank, item in enumerate(ranked_items):
                scores[item] = scores.get(item, 0.0) + weight / (self.__rrf_k + rank + 1)

        return sorted(scores.items(), key=lambda x: x[1], reverse=True)

    def __rank_documents(self, chunk_ids, index_document_mapping):
        return list(dict.fromkeys(self.__get_mapping(index_document_mapping, chunk_id)["documentId"] for chunk_id in chunk_ids))

    def __group_by_document(self, chunk_scores, index_document_mapping):
        matched_chunks = {}
        for chunk_id in chunk_scores:
            matched_chunks.setdefault(self.__get_mapping(index_document_mapping, chunk_id)["documentId"], []).append(chunk_id)
        return matched_chunks

    def __select_chunks(self, document_ids, matched_chunks, chunk_scores, reverse_index_document_mapping, max_number_of_chunks):
        candidates = []
        for rank, document_id in enumerate(document_ids):
            chunk_ids = matched_chunks[document_id]
            decay = self.__chunk_decay(len(reverse_index_document_mapping[str(document_id)]))
            best_score = chunk_scores[chunk_ids[0]]
            candidates.extend((chunk_scores[chunk_id] / best_score * decay ** depth / (self.__rrf_k + rank + 1), rank, chunk_id)
                              for depth, chunk_id in enumerate(chunk_ids))

        selected_chunks = {document_id: [] for document_id in document_ids}
        for _, rank, chunk_id in sorted(candidates, key=lambda candidate: candidate[0], reverse=True)[:max_number_of_chunks]:
            selected_chunks[document_ids[rank]].append(chunk_id)

        return {document_id: chunk_ids for document_id, chunk_ids in selected_chunks.items() if chunk_ids}

    def __chunk_decay(self, number_of_document_chunks):
        # ponytail: chunk count stands in for document size (real chunk length is ignored) and the strength is tuned on two Confluence collections; normalize by text length or make the strength configurable if other sources get too many or too few chunks per document.
        return 1 - 1 / (1 + self.__CHUNK_DECAY_STRENGTH * math.log2(number_of_document_chunks))

    def __rerank(self, text, document_ids, matched_chunks, index_document_mapping):
        head = document_ids[:self.__reranker_top_n]
        passages = [self.__build_rerank_passage(matched_chunks[document_id], index_document_mapping) for document_id in head]
        scores = dict(zip(head, self.__reranker.score(text, passages)))
        by_score = sorted(head, key=scores.get, reverse=True)

        reranked = self.__fuse([head, by_score], [1.0, self.__RERANKER_WEIGHT])
        return [document_id for document_id, _ in reranked] + document_ids[len(head):]

    def __build_rerank_passage(self, chunk_ids, index_document_mapping):
        mappings = [self.__get_mapping(index_document_mapping, chunk_id) for chunk_id in chunk_ids]
        document = self.__get_document(mappings[0]["documentPath"])
        chunks = document["chunks"]

        body_chunk_numbers = [mapping["chunkNumber"] for mapping in mappings if mapping["chunkNumber"] != 0][:self.__RERANKER_BODY_CHUNKS]
        if not body_chunk_numbers:
            body_chunk_numbers = list(range(1, len(chunks)))[:1]

        body_chunks = [remove_title_prefix(document.get("title"), chunks[chunk_number]["indexedData"]) for chunk_number in body_chunk_numbers]
        return "\n".join([chunks[0]["indexedData"]] + body_chunks)

    def __build_document_result(self, chunk_ids, chunk_scores, index_document_mapping, include_text_content, include_all_chunks_content, include_matched_chunks_content):
        mappings = [self.__get_mapping(index_document_mapping, chunk_id) for chunk_id in chunk_ids]
        document = self.__get_document(mappings[0]["documentPath"])

        result = {
            "id": mappings[0]["documentId"],
            "url": mappings[0]["documentUrl"],
            "path": mappings[0]["documentPath"],
            "lastModifiedAt":  document["metadata"]["lastModifiedAt"] if "metadata" in document else document.get("modifiedTime"),
            "matchedChunks": [self.__build_chunk_result(mapping, chunk_scores[chunk_id], document, include_matched_chunks_content)
                              for chunk_id, mapping in zip(chunk_ids, mappings)]
        }

        if document.get("title"):
            result["title"] = document["title"]

        if include_all_chunks_content:
            result["allChunks"] = document["chunks"]

        if include_text_content:
            result["text"] = document["text"]

        return result

    def __get_mapping(self, index_document_mapping, chunk_id):
        mapping = index_document_mapping.get(str(chunk_id))
        if mapping is None:
            raise ValueError(f"Chunk ID '{chunk_id}' not found in index_document_mapping for collection '{self.collection_name}'. Index may be out of sync with mapping file. Usually it happens when collection update happened but MCP tool was not restarted, so please try to restart the MCP tool.")
        return mapping

    def __build_chunk_result(self, mapping, score, document, include_matched_chunks_content):
        return {
            "chunkNumber": mapping["chunkNumber"],
            "score": score,
            **(self.__build_chunk_content(document["chunks"][mapping["chunkNumber"]]) if include_matched_chunks_content else {})
        }

    def __build_chunk_content(self, chunk):
        return { 
            "content": chunk["indexedData"],
            **(chunk["metadata"] if "metadata" in chunk else {})
        }

    def __get_document(self, documentPath):
        return json.loads(self.__persister.read_text_file(documentPath))
