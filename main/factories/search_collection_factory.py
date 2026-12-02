from functools import cache

from main.persisters.disk_persister import DiskPersister
from main.indexes.indexer_factory import load_indexers
from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.rerankers.base_reranker import BaseReranker
from main.rerankers.cross_encoder_reranker import CrossEncoderReranker

from main.utils.performance import log_execution_duration

def create_collection_searcher(collection_name, index_names=None, rrf_k=60, candidate_pool_size=100, reranker_model=None, reranker_top_n=50) -> DocumentCollectionSearcher:
    return log_execution_duration(
        lambda: __create_collection_searcher(collection_name, index_names, rrf_k, candidate_pool_size, reranker_model, reranker_top_n),
        identifier=f"Preparing collection searcher"
    )

def __create_collection_searcher(collection_name, index_names, rrf_k, candidate_pool_size, reranker_model, reranker_top_n):
    disk_persister = DiskPersister(base_path="./data/collections")

    indexers = load_indexers(index_names, collection_name, disk_persister)
    
    return DocumentCollectionSearcher(collection_name=collection_name, 
                                      indexers=indexers, 
                                      persister=disk_persister,
                                      rrf_k=rrf_k,
                                      candidate_pool_size=candidate_pool_size,
                                      reranker=__create_reranker(reranker_model) if reranker_model else None,
                                      reranker_top_n=reranker_top_n)

@cache
def __create_reranker(model_name) -> BaseReranker:
    return CrossEncoderReranker(model_name)
