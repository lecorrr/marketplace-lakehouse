.DEFAULT_GOAL := help
.PHONY: help install env up airflow nights down clean format check test integration demo compare

# A global PYTHONPATH, such as the one a sourced ROS 2 setup sets, would put its packages and
# pytest plugins ahead of the virtual environment's.
unexport PYTHONPATH

help:
	@echo "install      install the dependencies from both uv.lock files"
	@echo "env          write .env with generated passwords, or add what is missing in it"
	@echo "up           start the services and wait until they are healthy"
	@echo "airflow      start them with Airflow, which can run it all every night"
	@echo "nights       let Airflow run two nights and a rebuild, and check the result"
	@echo "down         stop the services (the data is kept)"
	@echo "clean        stop the services and delete their data"
	@echo "format       format and auto-fix lint findings"
	@echo "check        lint, import rules, types, unit tests and the DAGs (needs no services)"
	@echo "integration  every test, against the running services"
	@echo "demo         a week of the shop, loaded day by day and checked"
	@echo "compare      the same week loaded in three ways"

install:
	uv sync --locked
	uv sync --locked --project warehouse
	uv sync --locked --project orchestration

env:
	@./scripts/add-missing-settings.sh .env.example .env

up:
	docker compose up --detach --wait --build

airflow:
	docker compose --profile airflow up --detach --wait --build
	@echo "Airflow is at http://127.0.0.1:58088. The DAG marketplace waits to be switched on."

# It leaves the third night half done, and by hand that is finished with the same commands.
nights:
	uv run python scripts/try_airflow.py
	uv run mlh load
	uv run mlh build
	uv run mlh dbt build
	uv run mlh check

down:
	docker compose --profile airflow down

clean:
	docker compose --profile airflow down --volumes

format:
	uv run ruff format .
	uv run ruff check --fix .

check:
	uv run ruff format --check .
	uv run ruff check .
	uv run lint-imports
	uv run mypy
	uv run pytest -m "not integration"
	cd orchestration && uv run --locked mypy
	cd orchestration && uv run --locked pytest

test: check

integration:
	uv run coverage run -m pytest
	uv run coverage report

demo:
	uv run mlh demo

compare:
	uv run mlh compare
