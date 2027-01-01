# Build context is the repo root (see infra/docker-compose.yml).
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY simulator/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas ./schemas
COPY simulator ./simulator

CMD ["python", "-m", "simulator.market_simulator"]
