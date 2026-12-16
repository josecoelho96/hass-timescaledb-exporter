.PHONY: help install lint format test test-unit test-integration test-all \
       e2e-test e2e-up e2e-down e2e-logs e2e-psql clean \
       prod-check prod-check-synthetic-dump prod-check-down

VENV := .venv
PYTHON := $(VENV)/bin/python
PYTEST := $(VENV)/bin/pytest
RUFF := $(VENV)/bin/ruff

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ── Setup ────────────────────────────────────────────────────────────────────

install: ## Create venv and install dev dependencies
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install --upgrade pip setuptools wheel
	$(VENV)/bin/pip install -e ".[dev]"

# ── Quality ──────────────────────────────────────────────────────────────────

lint: ## Run ruff linter
	$(RUFF) check custom_components/ tests/ e2e/ scripts/

format: ## Auto-format code with ruff
	$(RUFF) format custom_components/ tests/ e2e/ scripts/

format-check: ## Check formatting without modifying files
	$(RUFF) format --check custom_components/ tests/ e2e/ scripts/

check: lint format-check ## Run all quality checks (lint + format)

# ── Tests ────────────────────────────────────────────────────────────────────

test: test-unit ## Alias for test-unit

test-unit: ## Run unit tests
	$(PYTEST) tests/ -m "not integration" -vv --no-cov

test-integration: ## Run integration tests (requires TimescaleDB container)
	docker compose up timescaledb -d --wait
	$(PYTEST) tests/ -m integration -vv --no-cov

test-all: ## Run all tests (unit + integration)
	docker compose up timescaledb -d --wait
	$(PYTEST) tests/ -vv --no-cov

# ── E2E / Manual Testing ────────────────────────────────────────────────────

e2e-test: ## Run the automated smoke test (own throwaway HA + TimescaleDB stack)
	$(PYTEST) -c e2e/pytest.ini e2e/

e2e-up: ## Start full HA + TimescaleDB stack for manual testing
	@mkdir -p ha-config
	docker compose up -d
	@echo ""
	@echo "  Home Assistant: http://localhost:8123"
	@echo "  TimescaleDB:    postgresql://postgres:postgres@localhost:5432/homeassistant"
	@echo ""
	@echo "  Complete HA onboarding, then add the 'TimescaleDB Exporter' integration."
	@echo "  Use host=timescaledb, port=5432, database=homeassistant,"
	@echo "  username=postgres, password=postgres, SSL=off"

e2e-down: ## Stop the full stack
	docker compose down

e2e-logs: ## Tail logs from all containers
	docker compose logs -f

e2e-psql: ## Open psql shell to TimescaleDB
	docker exec -it timescaledb psql -U postgres -d homeassistant

# ── Production-copy migration check (local only, never in CI) ──────────────
# See docs/PROD_CHECK.md. KEEP=1 keeps the container and restored template.

prod-check: ## Apply this checkout's migrations to a restored prod dump (DUMP=<path>)
	@test -n "$(DUMP)" || (echo "usage: make prod-check DUMP=<path to pg_dump -Fc file>" && exit 1)
	PYTHON=$(abspath $(PYTHON)) scripts/prod_check.sh run "$(DUMP)"

prod-check-synthetic-dump: ## Build a small synthetic V007 dump for testing prod-check (OUT=<path>)
	@test -n "$(OUT)" || (echo "usage: make prod-check-synthetic-dump OUT=<path>" && exit 1)
	PYTHON=$(abspath $(PYTHON)) scripts/prod_check.sh synthetic-dump "$(OUT)"

prod-check-down: ## Remove the prod-check container kept with KEEP=1
	scripts/prod_check.sh down

# ── Cleanup ──────────────────────────────────────────────────────────────────

clean: ## Remove build artifacts and caches
	rm -rf build/ dist/ *.egg-info .pytest_cache
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true

clean-all: clean ## Remove everything including venv and docker volumes
	rm -rf $(VENV)
	docker compose down -v 2>/dev/null || true
