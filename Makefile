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
	databricks bundle run -t dev smard_daily --params target_date=$(DATE)

# ---- dbt ----
DBT = cd dbt_project && set -a && . ../.env && set +a && uv run dbt
dbt-debug: ; $(DBT) debug                                   ## test the connection
dbt-build: ; $(DBT) build $(if $(S),--select $(S))          ## make dbt-build S=staging
dbt-freshness: ; $(DBT) source freshness
dbt-show: ; $(DBT) show --select $(Q) --limit 20            ## make dbt-show Q=q1_green_charging
dbt-docs: ; $(DBT) docs generate && cd dbt_project && uv run dbt docs serve --port 8081

# ---- Airflow / Astro (Segment 11) ----
airflow-up: ; cd airflow && astro dev start                ## UI at http://localhost:8080
airflow-down: ; cd airflow && astro dev stop
airflow-restart: ; cd airflow && astro dev restart         ## after changing requirements.txt or Dockerfile
airflow-errors: ; cd airflow && astro dev run dags list-import-errors

# ---- SQL lint (Segment 12) ----
SQLFLUFF = cd dbt_project && set -a && . ../.env && set +a && uv run sqlfluff
dbt-lint: ; $(SQLFLUFF) lint models tests analyses
dbt-fix: ; $(SQLFLUFF) fix models tests analyses

.PHONY: lint format test check kafka-up kafka-down kafka-reset kafka-logs deploy run-ev land-smard run-smard dbt-debug dbt-build dbt-freshness dbt-show dbt-docs airflow-up airflow-down airflow-restart airflow-errors dbt-lint dbt-fix
