# One image for the API, the consumer and the migration job (different commands).
FROM mirror-docker.runflare.com/library/python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_INDEX_URL=https://mirror-pypi.runflare.com/simple/ \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_DEFAULT_TIMEOUT=120 \
    PIP_RETRIES=5

# uid 1001 matches the Kafka Connect user so it can read the 0600 secret files written by the API.
RUN groupadd -g 1001 app && useradd -u 1001 -g app -m app \
 && mkdir -p /logs /secrets && chown app:app /logs /secrets

WORKDIR /srv
COPY pyproject.toml ./
COPY app ./app
RUN pip install --no-cache-dir .
COPY alembic.ini ./
COPY migrations ./migrations

USER app
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
