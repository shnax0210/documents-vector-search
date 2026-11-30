import math

import pytest

from main.evaluation.search_metrics import METRICS

CASES = [
    pytest.param(["a", "x", "b"], {"a": 2, "b": 1, "c": 1},
                 {"precision": 2 / 3, "recall": 2 / 3, "f1": 2 / 3, "mrr": 1.0, "ndcg": 2.5 / (2.5 + 1 / math.log2(3))},
                 id="graded-hits"),
    pytest.param(["x", "y"], {"a": 1},
                 {"precision": 0.0, "recall": 0.0, "f1": 0.0, "mrr": 0.0, "ndcg": 0.0},
                 id="no-hit"),
    pytest.param([], {"a": 1},
                 {"precision": 0.0, "recall": 0.0, "f1": 0.0, "mrr": 0.0, "ndcg": 0.0},
                 id="no-results"),
    pytest.param(["x", "a", "a"], {"a": 1},
                 {"precision": 1 / 3, "recall": 1.0, "f1": 0.5, "mrr": 0.5, "ndcg": 1 / math.log2(3)},
                 id="duplicate-id"),
]


@pytest.mark.parametrize("result_ids, expected, scores", CASES)
def test_metrics(result_ids: list[str], expected: dict[str, float], scores: dict[str, float]):
    assert {name: metric(result_ids, expected) for name, metric in METRICS.items()} == pytest.approx(scores)
