lint:   ## check style without changing files
	uv run ruff check .
	uv run ruff format --check .
format: ## fix style automatically
	uv run ruff check --fix .
	uv run ruff format .
test:   ## unit tests (Spark tests run in CI only)
	uv run pytest -q -m "not spark"
check: lint test  ## run before every push

.PHONY: lint format test check