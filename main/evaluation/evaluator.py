import statistics
from datetime import datetime
from pathlib import Path

import yaml

from main.core.documents_collection_fetcher import DocumentCollectionFetcher
from main.core.documents_collection_searcher import DocumentCollectionSearcher
from main.evaluation.base_scenario import BaseScenario
from main.evaluation.extraction_scenarios import ExtractionScenario
from main.evaluation.search_scenarios import SearchScenario

SCENARIO_TYPES: list[type[BaseScenario]] = [SearchScenario, ExtractionScenario]
METRIC_NAMES = [name for scenario_type in SCENARIO_TYPES for name in scenario_type.METRIC_NAMES]


def load_scenarios(path: str) -> list[BaseScenario]:
    files = sorted(Path(path).glob("*.yaml"))
    if not files:
        raise ValueError(f"No *.yaml scenario files found in: {path}")

    return [__load_scenario(file) for file in files]


def evaluate(searcher: DocumentCollectionSearcher, fetcher: DocumentCollectionFetcher, scenarios: list[BaseScenario], scenarios_path: str, min_scores: dict[str, float]) -> dict:
    metric_names = [name for name in METRIC_NAMES if any(name in scenario.METRIC_NAMES for scenario in scenarios)]
    unused_min_scores = sorted(min_scores.keys() - set(metric_names))
    if unused_min_scores:
        raise ValueError(f"No scenario has metrics with min score: {', '.join(unused_min_scores)}")

    started_at = datetime.now().astimezone()
    scenario_reports = [scenario.evaluate(searcher, fetcher) for scenario in scenarios]
    finished_at = datetime.now().astimezone()

    metrics = [__aggregate_metric(name, [report["metrics"][name] for report in scenario_reports if name in report["metrics"]], min_scores.get(name))
               for name in metric_names]

    return {
        "passed": all(metric["passed"] for metric in metrics),
        "collection": searcher.collection_name,
        **searcher.get_details(),
        "scenariosPath": scenarios_path,
        "startedAt": started_at.isoformat(),
        "finishedAt": finished_at.isoformat(),
        "durationMs": round((finished_at - started_at).total_seconds() * 1000),
        "metrics": metrics,
        "scenarios": scenario_reports,
    }


def __load_scenario(file: Path) -> BaseScenario:
    data = yaml.safe_load(file.read_text(encoding="utf-8")) or {}
    keys = {key for key, value in data.items() if value}
    scenario_types = [scenario_type for scenario_type in SCENARIO_TYPES if set(scenario_type.KEYS) <= keys]
    if len(scenario_types) != 1:
        kinds = "; ".join(", ".join(scenario_type.KEYS) for scenario_type in SCENARIO_TYPES)
        raise ValueError(f"Scenario should have non-empty keys of exactly one scenario kind ({kinds}): {file}")

    return scenario_types[0].load(file.stem, data)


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
