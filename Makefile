.DEFAULT_GOAL := help
COMPOSE := docker compose
HOST ?= localhost
PORT ?= 2575
FILE ?= tests/fixtures/adt_a01_admit.hl7

.PHONY: help install up topics down reset logs fmt lint type test check send

help: ## List targets
	@awk -F ':.*## ' '/^[a-z]+:.*## / {printf "%-9s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install: ## Create the virtualenv and install dependencies
	uv sync

up: ## Start the local stack, wait until ready, create topics
	$(COMPOSE) up -d --wait
	@echo "Waiting for HAPI FHIR (the first start can take a minute)..."
	@timeout 300 sh -c 'until curl -fs -o /dev/null http://localhost:8080/fhir/metadata; do sleep 3; done' \
		|| { echo "HAPI did not become ready; see 'make logs'"; exit 1; }
	@$(MAKE) --no-print-directory topics

# Never compacted (ADR 0004). The broker's default size limit leaves no room for the key and headers
# of a 1 MiB message. Existing topics keep their old settings: run `make reset` to apply these.
topics: ## Create the Kafka topics if they don't exist
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
		--create --if-not-exists --topic hl7.raw --partitions 3 --replication-factor 1 \
		--config cleanup.policy=delete --config max.message.bytes=2097152

down: ## Stop the stack, keep its data
	$(COMPOSE) down

reset: ## Stop the stack and delete its data
	$(COMPOSE) down --volumes

logs: ## Follow the stack's logs
	$(COMPOSE) logs -f

fmt: ## Format and apply safe lint fixes
	uv run ruff format .
	uv run ruff check --fix .

lint: ## Check formatting and lint
	uv run ruff format --check .
	uv run ruff check .

type: ## Type-check
	uv run mypy

test: ## Run the tests
	uv run pytest

check: lint type test ## Run everything CI runs

send: ## Send a message over MLLP: make send FILE=... HOST=... PORT=...
	uv run python scripts/send_mllp.py --host $(HOST) --port $(PORT) $(FILE)
