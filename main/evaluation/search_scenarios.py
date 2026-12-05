from dataclasses import asdict, dataclass
from typing import ClassVar

from main.core.documents_collection_fetcher import DocumentCollectionFetcher
from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.evaluation.base_scenario import BaseScenario
from main.evaluation.search_metrics import METRICS


@dataclass(frozen=True)
class ExpectedDocument:
    id: str
    relevance: float


@dataclass(frozen=True)
class SearchScenario(BaseScenario):
    KEYS: ClassVar[tuple[str, ...]] = ("query", "expectedDocuments")
    METRIC_NAMES: ClassVar[list[str]] = list(METRICS)

    id: str
    query: str
    filter: str | None
    max_number_of_documents: int
    expected_documents: list[ExpectedDocument]

    @classmethod
    def load(cls, id: str, data: dict) -> "SearchScenario":
        return cls(id=id,
                   query=data["query"],
                   filter=data.get("filter"),
                   max_number_of_documents=data.get("maxNumberOfDocuments", 10),
                   expected_documents=[ExpectedDocument(id=str(document["id"]), relevance=document.get("relevance", 1))
                                       for document in data["expectedDocuments"]])

    def evaluate(self, searcher: DocumentCollectionSearcher, fetcher: DocumentCollectionFetcher) -> dict:
        search_result = searcher.search(self.query,
                                        max_number_of_chunks=self.max_number_of_documents * 3,
                                        max_number_of_documents=self.max_number_of_documents,
                                        filter=self.filter)
        expected = {document.id: document.relevance for document in self.expected_documents}
        result_ids = [result["id"] for result in search_result["results"]]

        return {
            "id": self.id,
            "definition": {
                "query": self.query,
                "filter": self.filter,
                "maxNumberOfDocuments": self.max_number_of_documents,
                "expectedDocuments": [asdict(document) for document in self.expected_documents],
            },
            "metrics": {name: metric(result_ids, expected) for name, metric in METRICS.items()},
            "results": [{"rank": rank, "id": result["id"], "url": result["url"], "relevance": expected.get(result["id"], 0)}
                        for rank, result in enumerate(search_result["results"], start=1)],
            "missingDocuments": [asdict(document) for document in self.expected_documents if document.id not in result_ids],
        }
