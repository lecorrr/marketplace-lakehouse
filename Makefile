.DEFAULT_GOAL := help
.PHONY: help install env up airflow nights down clean format check test integration demo compare \
	aws-test aws-check aws-up aws-down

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
	@echo ""
	@echo "The lake on AWS, see docs/aws.md. Only aws-up can cost money, and it asks first."
	@echo "aws-test     check the Terraform code (needs Terraform, and no account)"
	@echo "aws-check    is the account ready for it, and is anything of it there"
	@echo "aws-up       make the lake and write .env.aws; with ENGINE=redshift not for Athena"
	@echo "aws-down     delete all of it, and see that nothing is left"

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

terraform := terraform -chdir=infrastructure

aws-test:
	$(terraform) fmt -check -diff -recursive
	$(terraform) init -backend=false -input=false
	$(terraform) validate
	$(terraform) test

# What runs SQL on the lake: athena, which an account on the Free plan has too, or redshift. A lake
# that is there already keeps the one it has.
ENGINE ?= $(if $(shell grep -s '^MLH_AWS_REDSHIFT' .env.aws),redshift,athena)

price_of_athena := The week of the demo takes about 3 cents, and waiting is free
price_of_redshift := Until make aws-down it costs 1.5 cents an hour, and 1.50 dollars for an hour in \
	which Redshift computes

# Redshift lets in the address from which this is run. When that changes, run it again.
my_address = $(if $(filter redshift,$(ENGINE)),-var \
	"my_address=$$(curl --fail --silent --show-error https://checkip.amazonaws.com)")

aws-check:
	uv run python scripts/aws_account.py check $(ENGINE)

aws-up: aws-check
	$(terraform) init -input=false
	@echo "Nothing is made before you say yes. $(price_of_$(ENGINE)): see docs/aws.md."
	$(terraform) apply -var engine=$(ENGINE) $(my_address)
	$(terraform) output -raw settings > .env.aws
	uv run python scripts/aws_account.py ready

aws-down:
	$(terraform) init -input=false
	$(terraform) destroy
	rm -f .env.aws
	uv run python scripts/aws_account.py left
