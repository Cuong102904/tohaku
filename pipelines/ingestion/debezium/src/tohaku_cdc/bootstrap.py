"""Idempotent CDC DDL against an existing source database."""

import httpx
import psycopg
from psycopg import sql

from .registry import ensure_global_mode
from .settings import CdcError, read_password
from .source import connect_source, inspect_connection, inspect_source, publication_detail


def active_slot_owned(settings) -> bool:
    """Only the configured running connector may already own an active slot."""
    try:
        with httpx.Client(timeout=10) as client:
            base = settings.connect_url.rstrip("/")
            from urllib.parse import quote

            name = quote(settings.connector_name, safe="")
            response = client.get(f"{base}/connectors/{name}/config")
            response.raise_for_status()
            config = response.json()
            response = client.get(f"{base}/connectors/{name}/status")
            response.raise_for_status()
            status = response.json()
        expected = {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "slot.name": settings.slot_name,
            "database.dbname": settings.source_database,
            "database.hostname": settings.source_host,
            "database.port": str(settings.source_port),
            "database.user": settings.source_user,
            "publication.name": settings.publication_name,
        }
        return (
            all(config.get(k) == v for k, v in expected.items())
            and status["connector"]["state"] == "RUNNING"
            and bool(status["tasks"])
            and all(t["state"] == "RUNNING" for t in status["tasks"])
        )
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return False


def bootstrap_source(settings, policy, registry_client=None):
    """Source DDL; with a registry client, also pins the registry to FULL_TRANSITIVE (idempotent)."""
    try:
        with connect_source(settings, admin=True, autocommit=True) as conn:
            # Session lock spans transactional DDL and slot creation in autocommit.
            conn.execute(
                "SELECT pg_advisory_lock(hashtextextended(%s,0))",
                (settings.source_database + ":" + settings.publication_name,),
            )
            report = inspect_connection(conn, settings, policy, phase="prepare")
            if not report.ok:
                return report
            expected = set(policy.tables) | {"cdc.heartbeat"}
            with conn.cursor() as cur:
                pub_status, missing_tables = publication_detail(
                    cur, settings.publication_name, policy
                )
            if pub_status == "incompatible":
                raise CdcError(
                    "OWNERSHIP",
                    "Existing publication does not capture every row, column and INSERT/UPDATE/DELETE",
                )
            slot = conn.execute(
                "SELECT active FROM pg_replication_slots WHERE slot_name=%s", (settings.slot_name,)
            ).fetchone()
            if slot and slot["active"] and not active_slot_owned(settings):
                raise CdcError("OWNERSHIP", "Cannot verify the active slot consumer")
            with conn.transaction():
                role = conn.execute(
                    "SELECT rolcanlogin,rolreplication,rolsuper FROM pg_roles WHERE rolname=%s",
                    (settings.source_user,),
                ).fetchone()
                if role and (
                    role["rolsuper"] or not role["rolcanlogin"] or not role["rolreplication"]
                ):
                    raise CdcError(
                        "PRIVILEGES",
                        "Existing runtime role must have LOGIN REPLICATION NOSUPERUSER",
                    )
                if not role:
                    # PostgreSQL role password DDL cannot use a bind parameter.
                    conn.execute(
                        sql.SQL("CREATE ROLE {} LOGIN REPLICATION NOSUPERUSER PASSWORD {}").format(
                            sql.Identifier(settings.source_user),
                            sql.Literal(read_password(settings.source_password_file)),
                        )
                    )
                user = sql.Identifier(settings.source_user)
                conn.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                        sql.Identifier(settings.source_database), user
                    )
                )
                conn.execute("CREATE SCHEMA IF NOT EXISTS cdc")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS cdc.heartbeat (id integer PRIMARY KEY, updated_at timestamptz NOT NULL)"
                )
                for schema in {t.split(".")[0] for t in policy.tables} | {"cdc"}:
                    conn.execute(
                        sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                            sql.Identifier(schema), user
                        )
                    )
                for table in policy.tables:
                    identifier = sql.Identifier(*table.split("."))
                    conn.execute(sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(identifier, user))
                    conn.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(identifier))
                conn.execute(
                    sql.SQL("GRANT SELECT, INSERT, UPDATE ON cdc.heartbeat TO {}").format(user)
                )
                if pub_status == "missing":
                    conn.execute(
                        sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                            sql.Identifier(settings.publication_name),
                            sql.SQL(", ").join(
                                sql.Identifier(*t.split(".")) for t in sorted(expected)
                            ),
                        )
                    )
                elif pub_status == "upgradeable":
                    conn.execute(
                        sql.SQL("ALTER PUBLICATION {} ADD TABLE {}").format(
                            sql.Identifier(settings.publication_name),
                            sql.SQL(", ").join(
                                sql.Identifier(*t.split(".")) for t in missing_tables
                            ),
                        )
                    )
            if not slot:
                conn.execute(
                    "SELECT * FROM pg_create_logical_replication_slot(%s,%s)",
                    (settings.slot_name, "pgoutput"),
                )
        if registry_client is not None:
            ensure_global_mode(registry_client)
        return inspect_source(settings, policy, phase="ready")
    except psycopg.errors.InsufficientPrivilege:
        raise CdcError(
            "PRIVILEGES", "Bootstrap requires source administration privileges"
        ) from None
    except psycopg.Error:
        raise CdcError(
            "DEPENDENCY", "Source bootstrap failed; source administration must inspect the server"
        ) from None
