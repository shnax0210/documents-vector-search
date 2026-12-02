import chromadb
from chromadb.config import Settings
import numpy as np
import os
import pickle
import io
import tarfile
from typing import List, Tuple, Optional
from datetime import datetime

from main.indexes.filter_parser import parse_filter, FilterNode, FilterCondition
from main.indexes.indexers.base_indexer import BaseIndexer
from main.indexes.embeddings.base_embedder import BaseEmbedder


class ChromaIndexer(BaseIndexer):
    __SERIALIZED_ARCHIVE_MAGIC = b"CHROMA_ARCHIVE_V1\0"

    def __init__(self, name: str, embedder: BaseEmbedder, storage_path: str, serialized_data: Optional[bytes] = None):
        self.name = name
        self.embedder = embedder
        self.__storage_path = storage_path
        self.__client = None
        self.__collection = None

        if serialized_data is not None:
            self.__migrate_legacy_data(serialized_data)

    def get_name(self) -> str:
        return self.name

    def is_persistent_storage(self) -> bool:
        return True

    def index_texts(self, ids: np.ndarray, texts: List[str], items_metadata: list[dict] = None, titles: list[str] = None) -> None:
        embeddings = self.embedder.embed(texts)
        str_ids = [str(int(id_val)) for id_val in ids]

        self.__add_in_batches(
            ids=str_ids,
            embeddings=embeddings.tolist(),
            metadatas=self.__adjust_metadata(items_metadata)
        )

    def remove_ids(self, ids: np.ndarray) -> None:
        str_ids = [str(int(id_val)) for id_val in ids]
        self.__get_collection().delete(ids=str_ids)

    def serialize(self) -> bytes:
        return self.__serialize_storage_to_archive()

    def search(self, text: str, number_of_results: int = 10, filter: Optional[str] = None) -> Tuple[np.ndarray, np.ndarray]:
        query_embedding = self.embedder.embed_query(text)
        
        collection_size = self.get_size()
        if collection_size == 0:
            return np.array([[]]), np.array([[]])
        
        filter_expression = parse_filter(filter)

        results = self.__get_collection().query(
            query_embeddings=[query_embedding.tolist()],
            n_results=min(number_of_results, collection_size),
            where=self.__convert_filter_to_chroma(filter_expression)
        )
        
        if not results["ids"][0]:
            return np.array([[]]), np.array([[]])
        
        distances = np.array([results["distances"][0]])
        ids = np.array([[int(id_val) for id_val in results["ids"][0]]])
        
        return distances, ids
    
    def get_size(self) -> int:
        return self.__get_collection().count()
    
    def support_metadata(self) -> bool:
        return True
    
    def __adjust_metadata(self, items_metadata: List[dict]) -> List[dict]:
        adjusted_metadata = []
        for metadata in items_metadata:
            adjusted = metadata.copy()
            if "lastModifiedAt" in metadata:
                adjusted["lastModifiedAt"] = self.__convert_iso_to_timestamp(metadata["lastModifiedAt"])
            if "createdAt" in metadata:
                adjusted["createdAt"] = self.__convert_iso_to_timestamp(metadata["createdAt"])
            
            for key, value in adjusted.items():
                if value is None:
                    adjusted[key] = "None"

            adjusted_metadata.append(adjusted)

        return adjusted_metadata
    
    def __convert_iso_to_timestamp(self, time_value: str) -> int:
        if time_value.endswith('Z'):
            time_value = time_value[:-1] + '+00:00'
        return int(datetime.fromisoformat(time_value).timestamp())
    
    __DATE_FIELDS = {"createdAt", "lastModifiedAt"}

    __OPERATOR_MAP = {
        "!=": "$ne",
        ">": "$gt",
        ">=": "$gte",
        "<": "$lt",
        "<=": "$lte",
    }

    def __convert_filter_to_chroma(self, node: FilterNode):
        if node is None:
            return None

        if isinstance(node, FilterCondition):
            return self.__condition_to_chroma(node)

        chroma_children = [self.__convert_filter_to_chroma(child) for child in node.children]

        if len(chroma_children) == 1:
            return chroma_children[0]

        logical_key = "$and" if node.logical_operator == "and" else "$or"
        return {logical_key: chroma_children}

    def __condition_to_chroma(self, condition: FilterCondition):
        value = condition.value
        if condition.field in self.__DATE_FIELDS:
            value = self.__convert_iso_to_timestamp(value)

        if condition.operator == "=":
            return {condition.field: value}
        return {condition.field: {self.__OPERATOR_MAP[condition.operator]: value}}

    def __add_in_batches(self, ids: List[str], embeddings: List[List[float]], metadatas: List[dict], batch_size: int = 5000):
        total_items = len(ids)
        for i in range(0, total_items, batch_size):
            end_idx = min(i + batch_size, total_items)
            self.__get_collection().add(
                ids=ids[i:end_idx],
                embeddings=embeddings[i:end_idx],
                metadatas=metadatas[i:end_idx]
            )

    def __get_collection(self):
        if self.__collection is None:
            self.__client = chromadb.PersistentClient(
                path=self.__storage_path,
                settings=Settings(anonymized_telemetry=False),
            )
            self.__collection = self.__client.get_or_create_collection(
                name="documents",
                metadata={"hnsw:space": "l2"}
            )
        return self.__collection

    def __is_storage_archive(self, serialized_data: bytes) -> bool:
        return serialized_data.startswith(self.__SERIALIZED_ARCHIVE_MAGIC)

    def __serialize_storage_to_archive(self) -> bytes:
        archive_buffer = io.BytesIO()
        with tarfile.open(fileobj=archive_buffer, mode="w:gz") as tar:
            for root, _, files in os.walk(self.__storage_path):
                for file_name in files:
                    file_path = os.path.join(root, file_name)
                    archive_path = os.path.relpath(file_path, self.__storage_path)
                    tar.add(file_path, arcname=archive_path, recursive=False)

        return self.__SERIALIZED_ARCHIVE_MAGIC + archive_buffer.getvalue()

    def __migrate_legacy_data(self, serialized_data: bytes):
        os.makedirs(self.__storage_path, exist_ok=True)

        if self.__is_storage_archive(serialized_data):
            archive_payload = serialized_data[len(self.__SERIALIZED_ARCHIVE_MAGIC):]
            with tarfile.open(fileobj=io.BytesIO(archive_payload), mode="r:gz") as tar:
                self.__extract_archive_safely(tar)
        else:
            collection_data = pickle.loads(serialized_data)
            self.__client = chromadb.PersistentClient(
                path=self.__storage_path,
                settings=Settings(anonymized_telemetry=False),
            )
            self.__collection = self.__client.get_or_create_collection(
                name="documents",
                metadata={"hnsw:space": "l2"}
            )
            self.__add_in_batches(
                ids=collection_data["ids"],
                embeddings=collection_data["embeddings"],
                metadatas=collection_data["metadatas"]
            )

    def __extract_archive_safely(self, tar: tarfile.TarFile):
        target_root = os.path.abspath(self.__storage_path)

        for member in tar.getmembers():
            member_target = os.path.abspath(os.path.join(target_root, member.name))
            if not member_target.startswith(target_root + os.sep):
                raise ValueError("Invalid archive entry path")

        tar.extractall(path=target_root, filter="data")
