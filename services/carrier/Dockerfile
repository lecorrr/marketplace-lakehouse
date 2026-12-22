# Built from the repository's root, where the lock file is: see compose.yaml.
ARG PYTHON_IMAGE=python:3.13-slim-trixie
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.32

FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /src
COPY pyproject.toml uv.lock ./
COPY services/carrier/pyproject.toml services/carrier/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --package carrier-api --no-default-groups --no-install-workspace
COPY services/carrier services/carrier
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --package carrier-api --no-default-groups --no-editable

FROM ${PYTHON_IMAGE}
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin carrier
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1
USER carrier
EXPOSE 8000
CMD ["uvicorn", "--factory", "carrier_api.app:create_app", "--host", "0.0.0.0", "--port", "8000"]
