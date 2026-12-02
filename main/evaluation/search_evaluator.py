import statistics
from dataclasses import asdict
from datetime import datetime

from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.evaluation.search_metrics import METRICS
from main.evaluation.search_scenarios import SearchScenario


def evaluate(searcher: DocumentCollectionSearcher, scenarios: list[SearchScenario], scenarios_path: str, min_scores: dict[str, float]) -> dict:
    started_at = datetime.now().astimezone()
    search_results = [__search(searcher, scenario) for scenario in scenarios]
    finished_at = datetime.now().astimezone()

    scenario_reports = [__build_scenario_report(scenario, search_result) for scenario, search_result in zip(scenarios, search_results)]
    metrics = [__aggregate_metric(name, [report["metrics"][name] for report in scenario_reports], min_scores.get(name)) for name in METRICS]

    return {
        "passed": all(metric["passed"] for metric in metrics),
        "collection": searcher.collection_name,
        "indexers": search_results[0]["indexers"],
        "reranker": search_results[0]["reranker"],
        "scenariosPath": scenarios_path,
        "startedAt": started_at.isoformat(),
        "finishedAt": finished_at.isoformat(),
        "durationMs": round((finished_at - started_at).total_seconds() * 1000),
        "metrics": metrics,
        "scenarios": scenario_reports,
    }


def __search(searcher: DocumentCollectionSearcher, scenario: SearchScenario) -> dict:
    return searcher.search(scenario.query,
                           max_number_of_chunks=scenario.max_number_of_documents * 3,
                           max_number_of_documents=scenario.max_number_of_documents,
                           filter=scenario.filter)


def __build_scenario_report(scenario: SearchScenario, search_result: dict) -> dict:
    expected = {document.id: document.relevance for document in scenario.expected_documents}
    result_ids = [result["id"] for result in search_result["results"]]

    return {
        "id": scenario.id,
        "definition": {
            "query": scenario.query,
            "filter": scenario.filter,
            "maxNumberOfDocuments": scenario.max_number_of_documents,
            "expectedDocuments": [asdict(document) for document in scenario.expected_documents],
        },
        "metrics": {name: metric(result_ids, expected) for name, metric in METRICS.items()},
        "results": [{"rank": rank, "id": result["id"], "url": result["url"], "relevance": expected.get(result["id"], 0)}
                    for rank, result in enumerate(search_result["results"], start=1)],
        "missingDocuments": [asdict(document) for document in scenario.expected_documents if document.id not in result_ids],
    }


def __aggregate_metric(name: str, values: list[float], min_score: float | None) -> dict:
    mean = statistics.mean(values)
    return {
        "name": name,
        "mean": mean,
        "min": min(values),
        "median": statistics.median(values),
        "max": max(values),
        "minScore": min_score,
        "passed": min_score is None or mean >= min_score,
    }
