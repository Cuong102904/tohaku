"""Endpoints of the stack, read from TOHAKU_* environment variables (host-side defaults)."""

import os
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = "127.0.0.1:19092"
    registry_url: str = "http://127.0.0.1:18081"
    connect_url: str = "http://127.0.0.1:18083"
    trino_url: str = "http://127.0.0.1:18080"
    lakekeeper_url: str = "http://127.0.0.1:18181"
    topic_prefix: str = "tohaku.oltp"
    sink_connector: str = "tohaku-iceberg-cdc"
    landing_dir: str = ".data/landing"
    warehouse: str = "tohaku"
    s3_endpoint: str = "http://127.0.0.1:19000"
    s3_region: str = "us-east-1"
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_credentials_file: str = ""
    min_mcc_rows: int = 100
    min_merchant_rows: int = 32
    fx_http_timeout_seconds: float = 15.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        defaults = cls()

        def pick(name: str, default: str) -> str:
            value = env.get("TOHAKU_" + name, "").strip()
            return value or default

        def pick_int(name: str, default: int) -> int:
            raw = env.get("TOHAKU_" + name, "").strip()
            return int(raw) if raw else default

        def pick_float(name: str, default: float) -> float:
            raw = env.get("TOHAKU_" + name, "").strip()
            return float(raw) if raw else default

        return cls(
            kafka_bootstrap=pick("KAFKA_BOOTSTRAP", defaults.kafka_bootstrap),
            registry_url=pick("REGISTRY_URL", defaults.registry_url),
            connect_url=pick("CONNECT_URL", defaults.connect_url),
            trino_url=pick("TRINO_URL", defaults.trino_url),
            lakekeeper_url=pick("LAKEKEEPER_URL", defaults.lakekeeper_url),
            topic_prefix=pick("TOPIC_PREFIX", defaults.topic_prefix),
            sink_connector=pick("SINK_CONNECTOR", defaults.sink_connector),
            landing_dir=pick("LANDING_DIR", defaults.landing_dir),
            warehouse=pick("WAREHOUSE", defaults.warehouse),
            s3_endpoint=pick("S3_ENDPOINT", defaults.s3_endpoint),
            s3_region=pick("S3_REGION", defaults.s3_region),
            s3_access_key=pick("S3_ACCESS_KEY", defaults.s3_access_key),
            s3_secret_key=pick("S3_SECRET_KEY", defaults.s3_secret_key),
            s3_credentials_file=pick("S3_CREDENTIALS_FILE", defaults.s3_credentials_file),
            min_mcc_rows=pick_int("MIN_MCC_ROWS", defaults.min_mcc_rows),
            min_merchant_rows=pick_int("MIN_MERCHANT_ROWS", defaults.min_merchant_rows),
            fx_http_timeout_seconds=pick_float(
                "FX_HTTP_TIMEOUT_SECONDS", defaults.fx_http_timeout_seconds
            ),
        )
