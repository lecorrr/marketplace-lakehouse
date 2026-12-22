.DEFAULT_GOAL := help
.PHONY: help install env up down clean format check test integration demo compare

# A global PYTHONPATH, such as the one a sourced ROS 2 setup sets, would put its packages and
# pytest plugins ahead of the virtual environment's.
unexport PYTHONPATH

help:
	@echo "install      install the dependencies from uv.lock"
	@echo "env          write .env with generated passwords"
	@echo "up           start the services and wait until they are healthy"
	@echo "down         stop the services (the data is kept)"
	@echo "clean        stop the services and delete their data"
	@echo "format       format and auto-fix lint findings"
	@echo "check        lint, import rules, types and unit tests (needs no services)"
	@echo "integration  every test, against the running services"
	@echo "demo         a week of the shop, loaded day by day and checked"
	@echo "compare      the same week loaded in three ways"

install:
	uv sync --locked

env:
	@test ! -e .env || { echo ".env exists; move it away to generate a new one"; exit 1; }
	@umask 077 && while IFS= read -r line; do case "$$line" in \
		*=) echo "$$line$$(openssl rand -hex 24)" ;; \
		*) echo "$$line" ;; \
	esac; done < .env.example > .env
	@echo "Wrote .env with new passwords."

up:
	docker compose up --detach --wait

down:
	docker compose down

clean:
	docker compose down --volumes

format:
	uv run ruff format .
	uv run ruff check --fix .

check:
	uv run ruff format --check .
	uv run ruff check .
	uv run lint-imports
	uv run mypy
	uv run pytest -m "not integration"

test: check

integration:
	uv run coverage run -m pytest
	uv run coverage report

demo:
	uv run mlh demo

compare:
	uv run mlh compare
