.PHONY: up down build logs test lint generate-data ps clean airflow-user

COMPOSE := docker compose

up: ## Build and start the full stack
	$(COMPOSE) up -d --build
	@echo ""
	@echo "MinIO console:   http://localhost:9001  (user: minioadmin)"
	@echo "Spark master UI: http://localhost:8090"
	@echo "Airflow UI:      http://localhost:8080  (see .env for admin credentials)"
	@echo "SecureFlow API:  http://localhost:8000/docs"

down: ## Stop the stack (keeps volumes)
	$(COMPOSE) down

clean: ## Stop the stack AND remove all data volumes
	$(COMPOSE) down -v

build: ## Rebuild images without starting
	$(COMPOSE) build

logs: ## Tail logs for all services
	$(COMPOSE) logs -f

ps: ## Show running services
	$(COMPOSE) ps

generate-data: ## Trigger ingestion_dag via the Airflow CLI inside the scheduler container
	$(COMPOSE) exec airflow-scheduler airflow dags trigger ingestion_dag

lint: ## Ruff lint the whole repo
	python -m ruff check .

test: ## Run the full test suite (requires requirements-dev.txt installed locally)
	python -m pytest tests/ -v

test-spark: ## Run just the Spark job unit tests (pyspark + chispa only, no Docker needed)
	python -m pytest tests/test_spark_jobs.py -v

test-api: ## Run just the API unit tests (no Docker needed, clients are mocked)
	python -m pytest tests/test_api.py -v
