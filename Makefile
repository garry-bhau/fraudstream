.DEFAULT_GOAL := help
SHELL := /bin/bash
RUN := uv run --frozen
COMPOSE := DEMO_UID=$$(id -u) DEMO_GID=$$(id -g) docker compose

.PHONY: help setup lint format test data train demo demo-local test-emulators down clean

help: ## List the commands
	@grep -hE '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

setup: ## Install the pinned dependencies
	uv sync --frozen --all-extras

lint: ## Check formatting, lint and types
	$(RUN) ruff format --check .
	$(RUN) ruff check .
	$(RUN) mypy

format: ## Format the code
	$(RUN) ruff format .
	$(RUN) ruff check --fix .

test: ## Run every test with coverage (needs no Docker or cloud account)
	$(RUN) pytest --cov --cov-report=term-missing

data: ## Generate the 90-day history (2 million payments)
	$(RUN) python -m generator.history --out data/history

data/history/transactions.parquet:
	$(MAKE) data

train: data/history/transactions.parquet ## Backfill features, train, and write the evaluation report
	$(RUN) python -m training.backfill
	$(RUN) python -m training.train

artifacts/model/metadata.json:
	$(MAKE) train

demo: artifacts/model/metadata.json ## Run the whole system in Docker and check the results
	rm -rf run && mkdir -p run
	$(COMPOSE) up --build --detach api pipeline
	$(COMPOSE) run --build --rm demo; status=$$?; \
	  $(COMPOSE) logs --no-color > run/services.log 2>&1; \
	  $(COMPOSE) --profile demo down --volumes; exit $$status

demo-local: artifacts/model/metadata.json ## The same demo without Docker, on small stand-ins
	./scripts/demo_local.sh

test-emulators: ## Run the integration tests against Google's emulators in Docker
	$(COMPOSE) up --detach firestore pubsub
	timeout 90 bash -c 'until curl -s localhost:8080 && curl -s localhost:8085; do sleep 1; done'
	FIRESTORE_EMULATOR_HOST=localhost:8080 PUBSUB_EMULATOR_HOST=localhost:8085 \
	  $(RUN) pytest -m integration; status=$$?; $(COMPOSE) down --volumes; exit $$status

down: ## Stop anything the Docker demo left running
	$(COMPOSE) --profile demo down --volumes

clean: ## Remove generated data, models and demo output
	rm -rf data artifacts run
