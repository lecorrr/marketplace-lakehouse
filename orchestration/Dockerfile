# Airflow, the platform and dbt, each in an environment of its own: their packages do not agree.
# Built from the repository's root, where the lock files are: see compose.yaml.
ARG PYTHON_IMAGE=python:3.13-slim-trixie
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.32

FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS environments
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_DEFAULT_GROUPS=1 \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY orchestration/pyproject.toml orchestration/uv.lock orchestration/
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --project orchestration
COPY warehouse/pyproject.toml warehouse/uv.lock warehouse/
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --project warehouse
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY services/carrier/pyproject.toml services/carrier/
# All that is needed to install the command. The rest of the code changes more often.
COPY src/marketplace_lakehouse/__init__.py src/marketplace_lakehouse/
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked

FROM ${PYTHON_IMAGE}
RUN useradd --uid 10002 --home-dir /opt/airflow --shell /usr/sbin/nologin airflow \
    && install --directory --owner airflow --group airflow \
        /opt/airflow /opt/airflow/logs /app/warehouse/target \
    && ln --symbolic /app/.venv/bin/mlh /usr/local/bin/mlh
WORKDIR /app
COPY --from=environments /app/orchestration/.venv orchestration/.venv
COPY --from=environments /app/warehouse/.venv warehouse/.venv
COPY --from=environments /app/.venv .venv
COPY src src
RUN .venv/bin/python -m compileall -q src
COPY warehouse warehouse
COPY orchestration orchestration
ENV PATH=/app/orchestration/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    AIRFLOW_HOME=/opt/airflow \
    AIRFLOW__CORE__DAGS_FOLDER=/app/orchestration/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=false
USER airflow
EXPOSE 8080
ENTRYPOINT ["airflow"]
