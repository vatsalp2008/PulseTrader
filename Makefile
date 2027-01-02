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

# Same version as in docker-compose.yml.
PROMETHEUS := prom/prometheus:v3.17.0

# Kafka topics: name:partitions
TOPICS := raw-trades:8 processed-trades:8 anomaly-alerts:3 dead-letter-queue:1
# What the simulator injected: the answer key for backtests. Kept for 7 days, like the metrics.
ANSWER_KEY := injected-anomalies

.DEFAULT_GOAL := help

.PHONY: help up down reset topics ps logs simulate jobs api dashboard test test-python test-java test-alerts test-dashboard lag health aggregate backtest detector-eval jobs-fresh jobs-stop schema golden bad-messages chaos bench-queries demo demo-record

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Start infrastructure (Kafka, TimescaleDB, Prometheus, Grafana and the rest) and create topics
	$(COMPOSE) up -d
	@echo "Waiting for Kafka to report healthy..."
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' pulsetrader-kafka 2>/dev/null)" = "healthy" ]; do sleep 2; printf "."; done; echo " ok"
	@$(MAKE) --no-print-directory topics schema

schema: ## Apply the database schema (idempotent)
	@until [ "$$(docker inspect -f '{{.State.Health.Status}}' pulsetrader-timescaledb 2>/dev/null)" = "healthy" ]; do sleep 1; done
	@docker exec -i -e PGOPTIONS="-c client_min_messages=warning" pulsetrader-timescaledb \
		psql -q -v ON_ERROR_STOP=1 -U pulsetrader -d pulsetrader < infra/timescaledb/init.sql >/dev/null && echo "schema ready"

topics: ## Create Kafka topics (idempotent)
	@for t in $(TOPICS); do \
		name=$${t%%:*}; parts=$${t##*:}; \
		$(KAFKA) --create --if-not-exists --topic $$name --partitions $$parts --replication-factor 1 >/dev/null && \
		echo "topic ready: $$name ($$parts partitions)"; \
	done
	@$(KAFKA) --create --if-not-exists --topic $(ANSWER_KEY) --partitions 1 --replication-factor 1 \
		--config retention.ms=604800000 >/dev/null && echo "topic ready: $(ANSWER_KEY) (1 partition, 7 days)"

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

aggregate: ## Start the Python reference aggregator (an alternative to the Flink jobs)
	$(COMPOSE_ALL) up -d --build aggregator
	$(COMPOSE_ALL) logs -f aggregator

jobs: ## Build and deploy the three Flink jobs, or upgrade them in place
	$(COMPOSE_ALL) build jobmanager flink-jobs
	$(COMPOSE_ALL) up -d jobmanager taskmanager
	@$(COMPOSE_ALL) stop aggregator   # the Python version does the same work
	$(COMPOSE_ALL) run --rm flink-jobs $(MODE)
	@echo "Flink UI: http://localhost:18082"

jobs-fresh: ## Start the Flink jobs from the newest trade, if they can't resume because Kafka lost data
	$(COMPOSE_ALL) build flink-jobs
	$(COMPOSE_ALL) up -d jobmanager taskmanager
	$(COMPOSE_ALL) run --rm flink-jobs cancel
	docker exec -i pulsetrader-kafka bash -s $(TOPICS) < infra/end-open-transactions.sh
	$(MAKE) jobs MODE=fresh

jobs-stop: ## Stop the Flink jobs, saving their state
	$(COMPOSE_ALL) run --rm flink-jobs stop

api: ## Start the FastAPI + WebSocket server
	$(COMPOSE_ALL) up -d --build api
	$(COMPOSE_ALL) logs -f api

dashboard: ## Start the React dev server
	cd dashboard && npm install && npm run dev

demo: ## Show the recorded demo (needs nothing else running)
	cd dashboard && npm install && npm run dev:demo

demo-record: ## Record a new demo during a failure test (about 4 minutes, after an hour of running)
	$(UV_RUN) python -m demo.record

test: test-python test-java test-alerts test-dashboard ## Run every test suite (add -j4 to run them side by side)

test-python:
	$(UV_RUN) pytest tests -q

test-java:
	docker build -q -f flink_jobs/Dockerfile --target test . >/dev/null && echo "Java tests passed"

test-alerts:
	docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/prometheus:/rules:ro" -w /rules $(PROMETHEUS) test rules alerts_test.yml

test-dashboard:
	cd dashboard && npm install --silent && npm test

bad-messages: ## Send a few malformed trades, to see them reach the dead-letter queue
	$(UV_RUN) python -m simulator.bad_messages

chaos: ## Kill the Flink worker under load and account for every trade (about a minute)
	$(UV_RUN) python -m tests.chaos

bench-queries: ## Time the dashboard's database queries on 24 hours of data
	$(UV_RUN) python -m benchmarks.queries

golden: ## Regenerate the test data shared by the Python and Java detectors
	$(UV_RUN) python -m pipeline.export_golden

backtest: ## Score the detector on past data: simulated, or stored with HISTORY=6h
	$(UV_RUN) python -m pipeline.backtest $(if $(HISTORY),--history $(HISTORY))

detector-eval: ## Measure detector recall and false alerts against injected anomalies
	$(UV_RUN) python -m pipeline.evaluate_detector

lag: ## Show Kafka consumer lag for all groups
	@docker exec pulsetrader-kafka kafka-consumer-groups --bootstrap-server kafka:29092 --all-groups --describe 2>/dev/null || echo "no consumer groups yet"

health: ## Show a pipeline health snapshot
	@$(COMPOSE_ALL) ps
	@echo "--- schema registry subjects ---"
	@curl -fsS http://localhost:8081/subjects 2>/dev/null || echo "(schema registry not reachable)"
	@echo ""
