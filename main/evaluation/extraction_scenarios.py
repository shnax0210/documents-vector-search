import sys
from dataclasses import dataclass
from typing import ClassVar

from main.core.documents_collection_fetcher import DocumentCollectionFetcher
from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.evaluation.base_scenario import BaseScenario
from main.evaluation.extraction_metrics import METRICS, find_missing_phrases


@dataclass(frozen=True)
class ExtractionScenario(BaseScenario):
    KEYS: ClassVar[tuple[str, ...]] = ("document", "expectedPhrases")
    METRIC_NAMES: ClassVar[list[str]] = list(METRICS)

    id: str
    document: str
    expected_phrases: list[str]

    @classmethod
    def load(cls, id: str, data: dict) -> "ExtractionScenario":
        return cls(id=id, document=str(data["document"]), expected_phrases=[str(phrase) for phrase in data["expectedPhrases"]])

    def evaluate(self, searcher: DocumentCollectionSearcher, fetcher: DocumentCollectionFetcher) -> dict:
        text = fetcher.fetch(self.document, end_line=sys.maxsize)["text"]

        return {
            "id": self.id,
            "definition": {
                "document": self.document,
                "expectedPhrases": self.expected_phrases,
            },
            "metrics": {name: metric(text, self.expected_phrases) for name, metric in METRICS.items()},
            "missingPhrases": find_missing_phrases(text, self.expected_phrases),
        }
