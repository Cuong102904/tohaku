# Python tooling and tests for the CDC slice. Build context is the repository root.
FROM python:3.12.12-slim-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.8.22 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy PATH="/opt/venv/bin:$PATH"
WORKDIR /app
COPY pipelines/ingestion/debezium/pyproject.toml pipelines/ingestion/debezium/uv.lock pipelines/ingestion/debezium/.python-version ./
COPY pipelines/ingestion/debezium/src ./src
COPY pipelines/ingestion/debezium/connectors ./connectors
COPY pipelines/ingestion/debezium/postgres ./postgres
# Frozen: the image must match the committed lockfile exactly. Editable, so the manifest next to
# the package stays discoverable. Tests are mounted at run time, not baked in.
RUN uv sync --frozen
CMD ["tohaku-cdc", "--help"]
