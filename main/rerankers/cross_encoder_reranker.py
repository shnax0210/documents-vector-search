from sentence_transformers import CrossEncoder

from main.rerankers.base_reranker import BaseReranker


class CrossEncoderReranker(BaseReranker):
    __MAX_LENGTH = 512
    __BATCH_SIZE = 8

    def __init__(self, model_name: str):
        self.__model_name = model_name
        self.__model = CrossEncoder(model_name, max_length=self.__MAX_LENGTH)
        # MPS compiles and caches one graph per input shape, with dynamic padding the memory grows past 8 GB within minutes.
        if self.__model.device.type == "mps":
            self.__model.tokenizer = FixedLengthTokenizer(self.__model.tokenizer, self.__MAX_LENGTH)

    def get_name(self) -> str:
        return self.__model_name

    def score(self, query: str, passages: list[str]) -> list[float]:
        if not passages:
            return []
        return self.__model.predict([(query, passage) for passage in passages], batch_size=self.__BATCH_SIZE, show_progress_bar=False).tolist()


class FixedLengthTokenizer:
    def __init__(self, tokenizer, max_length: int):
        self.__tokenizer = tokenizer
        self.__max_length = max_length

    def __call__(self, *args, **kwargs):
        return self.__tokenizer(*args, **{**kwargs, "padding": "max_length", "max_length": self.__max_length})

    def __getattr__(self, name):
        return getattr(self.__tokenizer, name)
