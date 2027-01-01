# PulseTrader — reproducible dev workflow.
# Run `make help` for the command list.

COMPOSE := docker compose -f infra/docker-compose.yml
# Includes the simulator, aggregator and api. Plain `down` skips profiled
# services and would leave them running.
COMPOSE_ALL := $(COMPOSE) --profile apps
# In-container admin uses the internal listener (kafka:29092). Bootstrapping on
# the host listener fails inside the container: the broker advertises its
# host-facing address (localhost:19092), which isn't reachable from in-container.
KAFKA   := docker exec pulsetrader-kafka kafka-topics --bootstrap-server kafka:29092

# Python 3.12 environment with every service's dependencies, managed by uv.
UV_RUN  := uv run --no-project --python 3.12 --with-requirements tests/requirements.txt

# Kafka topics: name:partitions
TOPICS := raw-trades:8 processed-trades:8 anomaly-alerts:3 dead-letter-queue:1

.DEFAULT_GOAL := help

.PHONY: help up down reset topics ps logs simulate jobs api dashboard test lag health aggregate detector-eval

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Start infrastructure (Kafka, Schema Registry, TimescaleDB, Redis) and create topics
	$(COMPOSE) up -d
	@echo "Waiting for Kafka to report healthy..."
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' pulsetrader-kafka 2>/dev/null)" = "healthy" ]; do sleep 2; printf "."; done; echo " ok"
	@$(MAKE) --no-print-directory topics

topics: ## Create Kafka topics (idempotent)
	@for t in $(TOPICS); do \
		name=$${t%%:*}; parts=$${t##*:}; \
		$(KAFKA) --create --if-not-exists --topic $$name --partitions $$parts --replication-factor 1 >/dev/null && \
		echo "topic ready: $$name ($$parts partitions)"; \
	done

down: ## Stop all containers (keep data volumes)
	$(COMPOSE_ALL) down

reset: ## Tear down everything including data volumes, then start fresh
	$(COMPOSE_ALL) down -v
	@$(MAKE) --no-print-directory up

ps: ## Show container status
	$(COMPOSE_ALL) ps

logs: ## Tail logs from all services
	$(COMPOSE_ALL) logs -f --tail=100

simulate: ## Start the market simulator (10K events/sec)
	$(COMPOSE_ALL) up -d --build simulator
	$(COMPOSE_ALL) logs -f simulator

aggregate: ## Start the aggregator (raw-trades -> TimescaleDB metrics + anomalies)
	$(COMPOSE_ALL) up -d --build aggregator
	$(COMPOSE_ALL) logs -f aggregator

jobs: ## Build + submit the Flink jobs
	@echo "Flink jobs land in a later milestone (make help will reflect it once wired)."

api: ## Start the FastAPI + WebSocket server
	$(COMPOSE_ALL) up -d --build api
	$(COMPOSE_ALL) logs -f api

dashboard: ## Start the React dev server
	cd dashboard && npm install && npm run dev

test: ## Run the Python and dashboard test suites
	$(UV_RUN) pytest tests -q
	cd dashboard && npm install --silent && npm test

detector-eval: ## Measure detector recall and false alerts against injected anomalies
	$(UV_RUN) python -m pipeline.evaluate_detector

lag: ## Show Kafka consumer lag for all groups
	@docker exec pulsetrader-kafka kafka-consumer-groups --bootstrap-server kafka:29092 --all-groups --describe 2>/dev/null || echo "no consumer groups yet"

health: ## Show a pipeline health snapshot
	@$(COMPOSE_ALL) ps
	@echo "--- schema registry subjects ---"
	@curl -fsS http://localhost:8081/subjects 2>/dev/null || echo "(schema registry not reachable)"
	@echo ""
