import math
from typing import Callable


def __count_hits(result_ids: list[str], expected: dict[str, float]) -> int:
    return len(set(result_ids) & expected.keys())


def __precision(result_ids: list[str], expected: dict[str, float]) -> float:
    return __count_hits(result_ids, expected) / len(result_ids) if result_ids else 0.0


def __recall(result_ids: list[str], expected: dict[str, float]) -> float:
    return __count_hits(result_ids, expected) / len(expected)


def __f1(result_ids: list[str], expected: dict[str, float]) -> float:
    precision = __precision(result_ids, expected)
    recall = __recall(result_ids, expected)
    return 2 * precision * recall / (precision + recall) if precision + recall else 0.0


def __mrr(result_ids: list[str], expected: dict[str, float]) -> float:
    return next((1 / rank for rank, result_id in enumerate(result_ids, start=1) if result_id in expected), 0.0)


def __discounted_gain(relevances: list[float]) -> float:
    return sum(relevance / math.log2(rank + 1) for rank, relevance in enumerate(relevances, start=1))


def __ndcg(result_ids: list[str], expected: dict[str, float]) -> float:
    gains = [expected.get(result_id, 0) if result_ids.index(result_id) == index else 0 for index, result_id in enumerate(result_ids)]
    ideal_gain = __discounted_gain(sorted(expected.values(), reverse=True))
    return __discounted_gain(gains) / ideal_gain if ideal_gain else 0.0


METRICS: dict[str, Callable[[list[str], dict[str, float]], float]] = {
    "precision": __precision,
    "recall": __recall,
    "f1": __f1,
    "mrr": __mrr,
    "ndcg": __ndcg,
}
