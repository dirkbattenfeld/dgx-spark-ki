FROM nvcr.io/nvidia/pytorch:25.11-py3
WORKDIR /app

# System-Abhängigkeiten (OCR & Bildverarbeitung)
RUN apt-get update && apt-get install -y \
    libgl1 \
    libglib2.0-0 \
    tesseract-ocr \
    tesseract-ocr-eng \
    tesseract-ocr-deu \
    libtesseract-dev \
    libleptonica-dev \
    pkg-config \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# NumPy-Fix für Docling-Abhängigkeiten
# Wir deinstallieren die 2.x Version und erzwingen die 1.x Schiene,
# damit cv2 und pyarrow nicht mehr abstürzen.
RUN pip uninstall -y numpy && \
    pip install --no-cache-dir "numpy<2.0"

# Tesserocr Bindings separat kompilieren und installieren
RUN pip install --no-cache-dir "tesserocr>=2.7.0,<3.0.0"

RUN pip install --no-cache-dir \
    "docling[accelerate]==2.150.0" \
    "docling-core==2.106.0" \
    "fastapi>=0.115.0,<1.0.0" \
    "uvicorn[standard]>=0.30.0,<1.0.0" \
    "python-multipart>=0.0.9,<1.0.0" \
    "einops>=0.8.0,<1.0.0" \
    "fsspec>=2024.6.0" \
    "s3fs>=2024.6.0" \

#COPY libs /libs
#RUN pip install -e /libs

#COPY ki-services/docling/app/ .

ENV PYTHONPATH=/app:/libs

# Verhindert, dass der Container jedes mal Modell updates sucht
#ENV HF_HUB_OFFLINE=1



