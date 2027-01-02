# Build context is the repo root (see infra/docker-compose.yml).
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY api/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY api ./api
COPY pipeline ./pipeline

CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
