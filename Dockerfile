FROM python:3.13-slim

ARG TESSERACT_LANGS="eng"

RUN apt-get update && apt-get install -y --no-install-recommends \
    libmagic1 \
    poppler-utils \
    tesseract-ocr \
    $(for lang in $TESSERACT_LANGS; do echo "tesseract-ocr-$lang"; done) \
    libreoffice-writer \
    libreoffice-impress \
    libreoffice-calc \
    pandoc \
    libgl1 \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv /uv /bin/

ENV UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_NO_SYNC=1

WORKDIR /app

COPY pyproject.toml uv.lock .python-version ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

RUN uv run python -c "from unstructured.nlp.tokenize import download_nltk_packages; download_nltk_packages()" \
    && uv run python -c "from unstructured_inference.models.base import get_model; get_model()"

COPY . .

EXPOSE 8000

CMD ["python", "-c", "print('documents-vector-search ready! Use: docker run -v $(pwd)/data:/app/data documents-vector-search uv run dvs.py --help')"]
