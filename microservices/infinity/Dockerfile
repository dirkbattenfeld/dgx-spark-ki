FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libgomp1 \
    && rm -rf /var/lib/apt/lists/*

# Nur das CPU-Wheel von PyTorch installieren (ohne CUDA)
RUN pip install --index-url https://download.pytorch.org/whl/cpu torch

# CLI-/Server-Abhängigkeiten sowie aufeinander abgestimmte ML-Pakete installieren
RUN pip install \
    "typer<0.20" \
    "click<8.2" \
    "fastapi" \
    "uvicorn[standard]" \
    "orjson" \
    "pydantic-settings" \
    "prometheus-fastapi-instrumentator" \
    "coloredlogs" \
    "starlette<1.0.0" \
    "annotated-doc>=0.0.2" \
    "transformers==4.45.2" \
    "sentence-transformers>=3.0.1,<4.0.0" \
    "optimum>=1.23.0,<2.0.0" \
    "huggingface-hub<0.26.0" \
    "tokenizers<0.21,>=0.20" \
    "numpy>=2.0,<2.3"

# Infinity selbst ohne neue Abhängigkeiten installieren
RUN pip install --no-deps "infinity_emb[torch,server]==0.0.77"

ENTRYPOINT ["/usr/local/bin/infinity_emb"]
