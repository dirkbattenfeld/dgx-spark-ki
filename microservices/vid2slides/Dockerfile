FROM python:3.11-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Falls du uv nutzt:
# COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
# RUN uv pip install --system --no-cache httpx pydantic pillow numpy

RUN pip install --no-cache-dir \
    httpx \
    pydantic \
    pillow \
    numpy

WORKDIR /workspace
CMD ["/bin/bash"]
