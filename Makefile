.DEFAULT_GOAL := help

PYTHON ?= python3.14
PORT ?= 8000
WORKERS ?= 1
EVENTS ?= 1000000
DB_WAIT_TIMEOUT ?= 60
BASE_URL ?= http://127.0.0.1:$(PORT)
BATCH_SIZE ?= 10
CONCURRENCY ?= 32
MONITOR_INTERVAL ?= 5
export BASE_URL BATCH_SIZE CONCURRENCY MONITOR_INTERVAL

VENV_PYTHON := .venv/bin/python
UVICORN := .venv/bin/uvicorn

.PHONY: setup up migrate run start stop restart logs test seed help
.PHONY: benchmark-smoke benchmark-write benchmark-read benchmark-event-listing benchmark-mixed benchmark-stress benchmark
.PHONY: benchmark-noisy benchmark-duplicate benchmark-tenants db-metrics db-monitor explain benchmark-report

setup:
	@test -x "$(VENV_PYTHON)" || "$(PYTHON)" -m venv .venv
	$(VENV_PYTHON) -m pip install -e '.[test]'

up:
	docker compose up -d --wait --wait-timeout "$(DB_WAIT_TIMEOUT)"

migrate:
	$(VENV_PYTHON) -m scripts.migrate --wait-timeout "$(DB_WAIT_TIMEOUT)"

run:
	$(UVICORN) app.main:create_app --factory --host 127.0.0.1 --port "$(PORT)" --workers "$(WORKERS)"

start:
	$(MAKE) setup
	$(MAKE) up
	$(MAKE) migrate
	$(MAKE) run

stop:
	docker compose stop

restart:
	docker compose restart
	$(MAKE) up
	$(MAKE) migrate
	$(MAKE) run

logs:
	docker compose logs --tail=100

test:
	$(VENV_PYTHON) -m pytest -q

seed: migrate
	$(VENV_PYTHON) -m scripts.seed --events "$(EVENTS)"

benchmark-smoke benchmark-write benchmark-read benchmark-event-listing benchmark-mixed benchmark-stress benchmark-noisy benchmark-duplicate:
	$(VENV_PYTHON) -m benchmarks.run $(@:benchmark-%=%)

benchmark:
	$(VENV_PYTHON) -m benchmarks.run progression

benchmark-tenants:
	$(VENV_PYTHON) -m benchmarks.run prepare-tenants

db-metrics:
	$(VENV_PYTHON) -m benchmarks.run metrics

db-monitor:
	$(VENV_PYTHON) -m benchmarks.run monitor

explain:
	$(VENV_PYTHON) -m benchmarks.run explain

benchmark-report:
	$(VENV_PYTHON) -m benchmarks.run report $(if $(RUN_DIR),"$(RUN_DIR)")

help:
	@printf '%s\n' \
		'make setup                Create or reuse .venv and install dependencies' \
		'make up                   Start Compose and wait for PostgreSQL' \
		'make migrate              Wait for DATABASE_URL and apply pending migrations' \
		'make run                  Run Uvicorn in the foreground' \
		'make start                Set up, start Compose, migrate, and run Uvicorn' \
		'make stop                 Stop Compose services and preserve their volumes' \
		'make restart              Restart Compose, migrate, and run Uvicorn' \
		'make logs                 Show the last 100 log lines per Compose service' \
		'make test                 Run tests using TEST_ADMIN_DATABASE_URL' \
		'make seed EVENTS=1000000   Seed the requested synthetic event count' \
		'make benchmark-tenants    Provision a dedicated benchmark tenant cohort' \
		'make benchmark-smoke      Check every API workload at low volume' \
		'make benchmark-write     Run single-event or batch writes' \
		'make benchmark-read      Run date-range listing and usage aggregation' \
		'make benchmark-event-listing Run the staged progression with writes and event listing' \
		'make benchmark-mixed     Run concurrent writes and reads' \
		'make benchmark-duplicate Run concurrent duplicate requests' \
		'make benchmark-noisy     Run one heavy writer with small-tenant reads' \
		'make benchmark-stress    Run the explicit stress stage' \
		'make benchmark           Run the staged progression (INCLUDE_STRESS=1 adds stress)' \
		'make db-metrics          Sample PostgreSQL and Docker once' \
		'make db-monitor          Sample PostgreSQL and Docker until interrupted' \
		'make explain             Capture application SQL execution plans' \
		'make benchmark-report    Regenerate the latest report (or set RUN_DIR)' \
		'make help                 Show available commands' \
		'' \
		'Overrides: PORT=8000 WORKERS=1 DB_WAIT_TIMEOUT=60 PYTHON=python3.14'
