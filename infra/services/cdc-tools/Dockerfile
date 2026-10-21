FROM ghcr.io/astral-sh/uv:0.8.22@sha256:9874eb7afe5ca16c363fe80b294fe700e460df29a55532bbfea234a0f12eddb1 AS uv
FROM python:3.12.12-slim-bookworm@sha256:593bd06efe90efa80dc4eee3948be7c0fde4134606dd40d8dd8dbcade98e669c
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY pipelines/ingestion/debezium/pyproject.toml pipelines/ingestion/debezium/uv.lock ./
COPY pipelines/ingestion/debezium/src ./src
COPY pipelines/ingestion/debezium/connectors ./connectors
COPY pipelines/ingestion/debezium/tests ./tests
RUN uv sync --frozen --no-editable
ENTRYPOINT ["/app/.venv/bin/tohaku-cdc"]
