# IStockholder data pipeline: same CLI as `istockholder-pipeline` on your machine.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    ISTOCK_DATA_DIR=/data \
    ISTOCK_STORAGE=local

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install ".[azure]" \
 && useradd --create-home --uid 10001 pipeline \
 && mkdir -p /data && chown pipeline /data

USER pipeline
VOLUME ["/data"]
ENTRYPOINT ["istockholder-pipeline"]
