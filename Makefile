.PHONY: help env up down bootstrap health test test-docker backfill replay metadata logs clean

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

env:  ## Create .env from the template (edit the passwords after)
	@test -f .env || cp .env.example .env && echo ".env ready"

up: env  ## Build and start every service
	docker compose up -d --build

down:  ## Stop services (data volumes kept)
	docker compose down

bootstrap:  ## Create bucket, Kafka topics and warehouse schema
	bash scripts/bootstrap.sh

health:  ## Check every service
	bash scripts/healthcheck.sh

test:  ## Unit tests on your machine (needs Java + requirements-dev.txt)
	pytest -q

test-docker:  ## Unit tests inside the app container (rules and quality only)
	docker compose run --rm app sh -c "pip install -q pytest && pytest -q tests/test_rules.py tests/test_quality.py"

backfill:  ## make backfill FROM=2025-01-01 TO=2025-01-08
	bash scripts/backfill.sh $(FROM) $(TO)

replay:  ## make replay DATE=2025-01-15 HOUR=14 SPEED=60
	bash scripts/replay.sh $(DATE) $(HOUR) $(or $(SPEED),60)

metadata:  ## Fetch repo language/license for the 500 most active repos
	docker compose run --rm app python -m pulselake.ingest.repo_metadata --top 500

logs:  ## Follow scheduler and detector logs
	docker compose logs -f airflow-scheduler detector

clean:  ## Stop and DELETE all data volumes
	docker compose down -v
