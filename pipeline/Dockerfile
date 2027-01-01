# Build context is the repo root (see infra/docker-compose.yml).
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY pipeline/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline ./pipeline

CMD ["python", "-m", "pipeline.reference_aggregator"]
