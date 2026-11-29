FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# OpenCV headless only needs libglib2.0; PyAV wheels bundle FFmpeg.
RUN apt-get update && apt-get install -y --no-install-recommends \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY config ./config
RUN pip install --no-cache-dir --no-deps . \
    && useradd --create-home --shell /bin/bash ingestor \
    && mkdir -p /app/output \
    && chown -R ingestor:ingestor /app

USER ingestor
VOLUME ["/app/output"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3)" || exit 1

ENTRYPOINT ["rtsp-ingestor"]
CMD ["run", "--config", "config/config.yaml"]
