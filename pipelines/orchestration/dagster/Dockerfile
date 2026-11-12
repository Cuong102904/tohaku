FROM ghcr.io/astral-sh/uv:0.8.22@sha256:9874eb7afe5ca16c363fe80b294fe700e460df29a55532bbfea234a0f12eddb1 AS uv
FROM python:3.12.12-slim-bookworm@sha256:593bd06efe90efa80dc4eee3948be7c0fde4134606dd40d8dd8dbcade98e669c
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_COMPILE_BYTECODE=1
WORKDIR /app
COPY pipelines/orchestration/dagster/pyproject.toml pipelines/orchestration/dagster/uv.lock pipelines/orchestration/dagster/.python-version ./
COPY pipelines/orchestration/dagster/src ./src
COPY pipelines/orchestration/dagster/dbt_profiles ./dbt_profiles
# Runtime only: the test and lint groups stay out of the image.
RUN uv sync --frozen --no-editable --no-default-groups
# The dbt project is part of the image, with a manifest parsed here: the asset graph of a release
# always matches its models. dbt writes run artefacts under target/, so the project belongs to the
# runtime user (uid 1000). docker-compose.yml bind-mounts the checkout over it for local editing
# only; tohaku_lake.assets_dbt re-parses when a source file is newer than the manifest.
COPY pipelines/transform/dbt /opt/tohaku/dbt
RUN rm -rf /opt/tohaku/dbt/target /opt/tohaku/dbt/logs \
    && cd /opt/tohaku/dbt \
    && /app/.venv/bin/dbt parse --profiles-dir /app/dbt_profiles --log-path /tmp/dbt-logs \
    && rm -rf /tmp/dbt-logs \
    && chown -R 1000:1000 /opt/tohaku/dbt
# DAGSTER_HOME is a named volume; a fresh volume takes this directory's owner (uid 1000, the
# compose user). HOME points there too, so dbt's user files never land in an unwritable /.
RUN mkdir -p /opt/dagster/home && chown 1000:1000 /opt/dagster/home
ENV PATH=/app/.venv/bin:$PATH \
    DAGSTER_HOME=/opt/dagster/home \
    HOME=/opt/dagster/home \
    DBT_PROFILES_DIR=/app/dbt_profiles \
    TOHAKU_DBT_PROJECT_DIR=/opt/tohaku/dbt
# One image, four roles (docker-compose.yml): code server (default), webserver, daemon and the
# status exporter. `dagster dev` is not used: it runs everything in one process on SQLite.
EXPOSE 3000 4000
CMD ["dagster", "code-server", "start", "-h", "0.0.0.0", "-p", "4000", "-m", "tohaku_lake.definitions"]
