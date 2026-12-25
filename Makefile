.DEFAULT_GOAL := help
SHELL := /bin/bash
RUN := uv run --frozen

.PHONY: help setup lint format test data clean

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

clean: ## Remove generated data, models and demo output
	rm -rf data artifacts run
