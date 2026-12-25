# One file, two images: `api` (small, serves payments) and `worker` (pipeline, setup, demo).
FROM python:3.12.16-slim AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app/src PATH=/app/.venv/bin:$PATH
WORKDIR /app

FROM base AS build
RUN pip install --no-cache-dir uv==0.11.32
COPY pyproject.toml uv.lock ./

FROM build AS api-deps
RUN uv sync --frozen --no-dev --no-install-project --extra api

FROM build AS worker-deps
RUN uv sync --frozen --no-dev --no-install-project --extra pipeline --extra generator

FROM base AS api
RUN useradd --no-create-home --uid 10001 app
COPY --from=api-deps /app/.venv .venv
COPY src/core src/core
COPY src/api src/api
# The model ships inside the image, so a deployed version can never change underneath it.
COPY artifacts/model artifacts/model
USER app
ENV MODEL_DIR=/app/artifacts/model
# Cloud Run sets PORT.
CMD ["sh", "-c", "exec uvicorn --factory api.app:create_app --host 0.0.0.0 --port ${PORT:-8000} --no-access-log"]

FROM base AS worker
RUN useradd --create-home --uid 10001 app
COPY --from=worker-deps /app/.venv .venv
COPY src src
USER app
