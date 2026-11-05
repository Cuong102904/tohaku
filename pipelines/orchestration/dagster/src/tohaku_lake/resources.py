"""The ``lake`` Dagster resource: where the lake is and which namespace a run works on."""

from dagster import ConfigurableResource

from .settings import Settings


class LakeResource(ConfigurableResource):
    """Endpoints plus the Iceberg namespace (``bronze`` in production, ``test_<run_id>`` in tests)."""

    trino_url: str
    kafka_bootstrap: str
    topic_prefix: str
    sink_connector: str
    schema_name: str = "bronze"

    @classmethod
    def from_settings(cls, settings: Settings | None = None, schema_name: str = "bronze"):
        settings = settings or Settings.from_env()
        return cls(
            trino_url=settings.trino_url,
            kafka_bootstrap=settings.kafka_bootstrap,
            topic_prefix=settings.topic_prefix,
            sink_connector=settings.sink_connector,
            schema_name=schema_name,
        )

    def topic(self, table: str) -> str:
        return f"{self.topic_prefix}.public.{table}"

    @property
    def sink_group(self) -> str:
        """Consumer group of a Connect sink connector."""
        return f"connect-{self.sink_connector}"
