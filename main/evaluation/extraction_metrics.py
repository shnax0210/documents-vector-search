import re
import unicodedata
from typing import Callable


def find_missing_phrases(text: str, phrases: list[str]) -> list[str]:
    normalized_text = __normalize(text)
    return [phrase for phrase in phrases if __normalize(phrase) not in normalized_text]


def __normalize(text: str) -> str:
    text = unicodedata.normalize("NFKC", text).lower()
    text = re.sub(r"[-\u00ad\u2010]\s*", "", text)
    return " ".join(re.findall(r"\w+", text))


def __phrase_recall(text: str, phrases: list[str]) -> float:
    return (len(phrases) - len(find_missing_phrases(text, phrases))) / len(phrases)


METRICS: dict[str, Callable[[str, list[str]], float]] = {
    "phraseRecall": __phrase_recall,
}
