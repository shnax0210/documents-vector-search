from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class ExpectedDocument:
    id: str
    relevance: float


@dataclass(frozen=True)
class SearchScenario:
    id: str
    query: str
    filter: str | None
    max_number_of_documents: int
    expected_documents: list[ExpectedDocument]


def load_scenarios(path: str) -> list[SearchScenario]:
    files = sorted(Path(path).glob("*.yaml"))
    if not files:
        raise ValueError(f"No *.yaml scenario files found in: {path}")

    return [__load_scenario(file) for file in files]


def __load_scenario(file: Path) -> SearchScenario:
    data = yaml.safe_load(file.read_text(encoding="utf-8")) or {}
    if not data.get("query"):
        raise ValueError(f"Scenario has no query: {file}")
    if not data.get("expectedDocuments"):
        raise ValueError(f"Scenario has no expectedDocuments: {file}")

    return SearchScenario(id=file.stem,
                          query=data["query"],
                          filter=data.get("filter"),
                          max_number_of_documents=data.get("maxNumberOfDocuments", 10),
                          expected_documents=[ExpectedDocument(id=str(document["id"]), relevance=document.get("relevance", 1))
                                              for document in data["expectedDocuments"]])
