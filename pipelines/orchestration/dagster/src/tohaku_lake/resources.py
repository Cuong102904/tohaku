"""The ``lake`` Dagster resource: where the lake is and which namespaces a run works on."""

from dagster import ConfigurableResource

from .settings import Settings


class LakeResource(ConfigurableResource):
    """Endpoints plus the prefix of the ``raw``/``events``/``core`` namespaces (empty in
    production, ``test_<run_id>_`` in tests)."""

    trino_url: str
    kafka_bootstrap: str
    topic_prefix: str
    sink_connector: str
    schema_prefix: str = ""
    landing_dir: str = ".data/landing"
    lakekeeper_url: str = "http://127.0.0.1:18181"
    warehouse: str = "tohaku"

    @classmethod
    def from_settings(cls, settings: Settings | None = None, schema_prefix: str = ""):
        settings = settings or Settings.from_env()
        return cls(
            trino_url=settings.trino_url,
            kafka_bootstrap=settings.kafka_bootstrap,
            topic_prefix=settings.topic_prefix,
            sink_connector=settings.sink_connector,
            schema_prefix=schema_prefix,
            landing_dir=settings.landing_dir,
            lakekeeper_url=settings.lakekeeper_url,
            warehouse=settings.warehouse,
        )

    def namespace(self, layer: str) -> str:
        """Namespace of a layer (``raw``, ``events``, ``core``) for this prefix."""
        return f"{self.schema_prefix}{layer}"

    def topic(self, table: str) -> str:
        return f"{self.topic_prefix}.public.{table}"

    @property
    def sink_group(self) -> str:
        """Consumer group of a Connect sink connector."""
        return f"connect-{self.sink_connector}"
