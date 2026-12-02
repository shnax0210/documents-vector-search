import numpy as np
from sentence_transformers import SentenceTransformer
from main.indexes.embeddings.base_embedder import BaseEmbedder

class SentenceEmbedder(BaseEmbedder):
    def __init__(self,
                 model_name="sentence-transformers/all-MiniLM-L6-v2",
                 query_prefix: str = "",
                 normalize: bool = False,
                 max_seq_length: int | None = None,
                 half_on_mps: bool = False):
        self.model_name = model_name
        self.model = SentenceTransformer(model_name)
        self.__query_prefix = query_prefix
        self.__normalize = normalize
        if max_seq_length:
            self.model.max_seq_length = max_seq_length
        if half_on_mps and self.model.device.type == "mps":
            self.model.half()

    def embed(self, text) -> np.ndarray:
        return self.model.encode(text, normalize_embeddings=self.__normalize)

    def embed_query(self, text: str) -> np.ndarray:
        return self.embed(self.__query_prefix + text)
    
    def get_number_of_dimensions(self) -> int:
        return self.model.get_sentence_embedding_dimension()
