import pytest

from main.evaluation.extraction_metrics import METRICS, find_missing_phrases

TEXT = "The pre-\ntrained Model uses ﬁne-tuning:   28.4 BLEU."

CASES = [
    pytest.param(["pretrained model", "Fine-tuning", "28.4 BLEU"], [], {"phraseRecall": 1.0}, id="normalized-hits"),
    pytest.param(["pretrained model", "beam search"], ["beam search"], {"phraseRecall": 0.5}, id="missing-phrase"),
    pytest.param(["28.4 BLEU.", "28 BLEU"], ["28 BLEU"], {"phraseRecall": 0.5}, id="numbers"),
]


@pytest.mark.parametrize("phrases, missing_phrases, scores", CASES)
def test_metrics(phrases: list[str], missing_phrases: list[str], scores: dict[str, float]):
    assert find_missing_phrases(TEXT, phrases) == missing_phrases
    assert {name: metric(TEXT, phrases) for name, metric in METRICS.items()} == pytest.approx(scores)
