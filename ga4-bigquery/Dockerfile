FROM python:3.12-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml connector.py query.sql ./
RUN pip install --no-cache-dir .

RUN useradd --create-home --uid 10001 connector
USER connector

ENTRYPOINT ["avenlight-ga4-bigquery"]
