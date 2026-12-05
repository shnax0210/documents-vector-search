from abc import ABC, abstractmethod
from typing import ClassVar

from main.core.documents_collection_fetcher import DocumentCollectionFetcher
from main.core.documents_collection_searcher import DocumentCollectionSearcher


class BaseScenario(ABC):
    KEYS: ClassVar[tuple[str, ...]]
    METRIC_NAMES: ClassVar[list[str]]

    @classmethod
    @abstractmethod
    def load(cls, id: str, data: dict) -> "BaseScenario": ...

    @abstractmethod
    def evaluate(self, searcher: DocumentCollectionSearcher, fetcher: DocumentCollectionFetcher) -> dict: ...
