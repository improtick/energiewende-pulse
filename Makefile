KAFKA_COMPOSE = docker compose -f infra/local/kafka.compose.yml

export DATABRICKS_CONFIG_PROFILE ?= energiewende

lint:   ## check style without changing files
	uv run ruff check .
	uv run ruff format --check .
format: ## fix style automatically
	uv run ruff check --fix .
	uv run ruff format .
test:   ## unit tests (Spark tests run in CI only)
	uv run pytest -q -m "not spark"
check: lint test  ## run before every push

kafka-up:    ## Kafka, Schema Registry, topics and Kafka UI (http://localhost:8085)
	$(KAFKA_COMPOSE) up -d --wait
kafka-down:  ## stop, keep the data
	$(KAFKA_COMPOSE) down
kafka-reset: ## stop and delete all local Kafka data
	$(KAFKA_COMPOSE) down -v
kafka-logs:
	$(KAFKA_COMPOSE) logs -f

deploy:      ## build the wheel and deploy the Databricks jobs (dev)
	databricks bundle validate -t dev
	databricks bundle deploy -t dev
run-ev:      ## Kafka -> Bronze -> Silver, then stop
	databricks bundle run -t dev ev_ingest

land-smard:  ## one day of SMARD into the ADLS landing zone: make land-smard DATE=2026-12-08
	PIPELINE_ENV=dev uv run python -m ingestion.smard_fetcher --date $(DATE)
run-smard:   ## Silver for one day: make run-smard DATE=2026-12-08
	databricks bundle run -t dev smard_silver --params target_date=$(DATE)

.PHONY: lint format test check kafka-up kafka-down kafka-reset kafka-logs deploy run-ev land-smard run-smard
