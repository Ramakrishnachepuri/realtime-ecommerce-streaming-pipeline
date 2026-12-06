SHELL := /bin/bash
PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
export PYTHONPATH := src
KAFKA_PKG := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3

.DEFAULT_GOAL := help
.PHONY: help venv install lint format test test-fast demo up down logs ps produce stream psql topic-tail clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

venv: ## Create a virtualenv in .venv
	$(PYTHON) -m venv $(VENV)

install: venv ## Install runtime + dev dependencies into .venv
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -r requirements-dev.txt

lint: ## Ruff lint + format check
	$(BIN)/ruff check src tests
	$(BIN)/ruff format --check src tests

format: ## Auto-fix lint issues and format
	$(BIN)/ruff check --fix src tests
	$(BIN)/ruff format src tests

test: ## Run all tests (Spark tests need Java 17)
	$(BIN)/pytest

test-fast: ## Run only the pure-Python tests (no JVM)
	$(BIN)/pytest -m "not spark" --deselect tests/test_quality.py::test_python_and_spark_rules_agree

demo: ## Run the whole pipeline locally on simulated data (no Kafka/Postgres needed)
	$(BIN)/python -m ecom_pipeline.local_demo --minutes 30 --workdir ./data/demo

up: ## Start Kafka (KRaft), Postgres, producer and the Spark streaming job
	docker compose up -d --build

down: ## Stop everything and remove volumes
	docker compose down -v

logs: ## Follow producer + streaming job logs
	docker compose logs -f producer spark-job

ps: ## Show service status
	docker compose ps

produce: ## Run the producer from the host against localhost:29092
	$(BIN)/python -m ecom_pipeline.producer

stream: ## Run the streaming job from the host (Kafka on localhost:29092, Postgres on localhost:5432)
	TZ=UTC $(BIN)/spark-submit --master "local[*]" --packages $(KAFKA_PKG) src/ecom_pipeline/streaming_job.py

psql: ## Open psql against the pipeline database
	docker compose exec postgres psql -U pipeline -d ecommerce

topic-tail: ## Print the last few raw messages from the topic
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic ecommerce.events --max-messages 5 --property print.key=true

clean: ## Remove local data, checkpoints and caches
	rm -rf data .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
