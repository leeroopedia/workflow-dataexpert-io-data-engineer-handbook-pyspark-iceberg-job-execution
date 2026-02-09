.PHONY: up down test run-all

## Start the Spark-Iceberg Docker stack
up:
	docker compose -f infrastructure/docker-compose.yaml up -d

## Stop the Docker stack
down:
	docker compose -f infrastructure/docker-compose.yaml down

## Run unit tests
test:
	python -m pytest tests/ -v

## Run all transformation jobs
run-all:
	python scripts/run_all_jobs.py
