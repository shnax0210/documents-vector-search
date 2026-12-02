from abc import ABC, abstractmethod


class BaseReranker(ABC):
    @abstractmethod
    def get_name(self) -> str: ...

    @abstractmethod
    def score(self, query: str, passages: list[str]) -> list[float]: ...
