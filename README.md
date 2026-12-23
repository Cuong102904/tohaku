# tohaku — Digital Payments Lakehouse Platform

**tohaku** is a production-grade **OLAP data platform** built for a **Payment Service Provider (PSP) / Payment Orchestrator**. It ingests transactional data from an OLTP payment database, acquirer settlement files, bank statements, and fee/FX reference tables into an **Apache Iceberg lakehouse**, turning raw payment lifecycles into verifiable business KPIs.

---

## The Idea: Why tohaku?

A modern payment orchestrator routes card transactions across multiple acquirers and connectors, each with its own settlement schedule, file format, fee structure, and failure modes. Running analytics or financial reconciliation directly on the OLTP database does not scale—and OLTP alone does not even hold acquirer settlement files, bank payouts, or contract fee tariffs.

**tohaku** solves this with three core design principles:

1. **Contract-Driven, Go-Live Ready:** The platform (`pipelines/`) consumes data strictly through production contracts—Debezium CDC (Avro + Schema Registry), landing files, and reference tables. While awaiting production handoff, an isolated `simulator/` acts as the external PSP & acquirers (zero shared imports), generating realistic data with planted faults and independent ground-truth answer keys to prove pipeline accuracy. Going live is a configuration switch, not a rewrite.
2. **Idempotent & Replayable by Default:** Every pipeline stage tolerates duplicate events, late-arriving data, and resent settlement files without corrupting balances or KPIs.
3. **End-to-End Financial & Operational Coverage:** Covers all four core PSP analytics domains—from authorization performance down to penny-exact reconciliation, fee margin, and chargeback operations.

---

## Business Domains & Analytics Output

All KPI definitions (`KPI-<DOMAIN>-NN`) are documented in [docs/02-business-problems.md](docs/02-business-problems.md).

| Domain | Core Business Questions | Lakehouse Outputs (`core` / `marts`) |
|---|---|---|
| **Payment Performance** | Approval rates, decline reasons, 3DS drop-off, connector comparison | `fct_payment_attempt`, `fct_payment_order`, `kpi_perf_01..06` |
| **Reconciliation** | Does PSP ledger match acquirer settlement files and bank statements? Which transactions broke? | `core.recon_*`, `fct_recon_event`, `fct_recon_file_line`, `recon_open_item`, `recon_break_list`, `kpi_recon_01..05` |
| **Fees & Margin** | Actual connector cost vs. contract tariff, MDR revenue, daily net margin, fee variance | `fee_cost`, `fee_revenue`, `fee_margin_daily`, `fee_variance` |
| **Refunds & Disputes** | Refund rates, dispute/chargeback volume by reason & connector, actionable worklists | `core.dispute_reason`, `fct_refund`, `fct_dispute`, `dispute_work_list`, `kpi_disp_01..05` |

*Planned next (out of current scope):* real-time connector health monitoring, ML fraud detection.

---

## Architecture

```mermaid
flowchart TB
    subgraph SRC["External Sources (Contract Boundary)"]
        direction LR
        OLTP[("PostgreSQL OLTP\n(Hyperswitch v1 · 13 tables)")]
        LAND[/"Acquirer Settlement &\nBank Statement Files"/]
        REF[/"Reference Data\n(FX, MCC, Tariffs, Pricing)"/]
    end

    subgraph ING["Ingestion Layer"]
        direction LR
        DEB["Debezium CDC\n(PostgreSQL Slot)"] --> KAFKA[("Kafka + Schema Registry\n(Avro)")]
        KAFKA --> SINK["Iceberg Kafka Connect Sink"]
        DAG_ING["Dagster Landing Ingest"]
    end

    subgraph LAKE["Apache Iceberg Lakehouse (Lakekeeper Catalog · RustFS Object Store)"]
        direction LR
        RAW["raw\nImmutable, append-only"] --> EV["events\nTyped, flattened"]
        EV --> CORE["core\nDeduplicated, current state,\nmoney ledger & recon engine"]
        CORE --> MARTS["marts\nFacts, KPIs, fee margin &\noperational worklists"]
    end

    subgraph CTRL["Compute, Orchestration & Observability"]
        direction LR
        TRINO["Trino\nDistributed SQL Engine"]
        DBT["dbt-trino\nTransformations & Data Tests"]
        DAG["Dagster\nSchedules, Sensors & Iceberg Maintenance"]
        OBS["Prometheus + Alertmanager + Grafana\nSLA, Readiness & Pipeline Alerts"]
    end

    OLTP --> DEB
    LAND --> DAG_ING
    REF --> DAG_ING
    SINK --> RAW
    DAG_ING --> RAW

    DAG -.->|"orchestrates"| DBT
    DBT -.->|"executes on"| TRINO
    TRINO <-->|"reads / writes"| LAKE
    DAG -.->|"metrics & SLA"| OBS

    classDef source fill:#eef2ff,stroke:#4f46e5,stroke-width:1.5px,color:#1e1b4b
    classDef ingest fill:#ecfeff,stroke:#0891b2,stroke-width:1.5px,color:#164e63
    classDef lake fill:#f0fdf4,stroke:#16a34a,stroke-width:1.5px,color:#14532d
    classDef ctrl fill:#fff7ed,stroke:#ea580c,stroke-width:1.5px,color:#7c2d12

    class OLTP,LAND,REF source
    class DEB,KAFKA,SINK,DAG_ING ingest
    class RAW,EV,CORE,MARTS lake
    class TRINO,DBT,DAG,OBS ctrl
```

### Layer Breakdown

- **Four-layer Lakehouse (`raw` → `events` → `core` → `marts`):** Named by function rather than generic medallion labels (see [decisions/009](docs/decisions/009-lake-layers-raw-events-core.md)). `raw` preserves immutable source payloads forever; `events` flattens and types them; `core` deduplicates CDC history, builds the money-event ledger, and runs reconciliation; `marts` serves business-ready facts, KPI views, and operational worklists.
- **Strict Isolation:** `simulator/` writes only to PostgreSQL OLTP, landing directories, and `.data/`. `pipelines/` never imports `simulator/` (enforced automatically via Ruff `banned-api` rules and CI).
- **Observability & SLA Alerts:** Prometheus scrapes Dagster metrics and Alertmanager enforces readiness SLAs (e.g., `ReconFeeNotReadyBy07` / `ReconFeeNotReadyBy08`) with email delivery.

---

## Repository Structure

| Path | Responsibility |
|---|---|
| [simulator/](simulator/README.md) | Synthetic PSP & multi-acquirer data generator (OLTP, settlement files, bank statements, ground-truth answers) |
| [pipelines/ingestion/](pipelines/README.md) | `debezium/` (PostgreSQL CDC + Avro) and `iceberg-sink/` (Kafka → Iceberg `raw`) |
| [pipelines/transform/dbt/](pipelines/transform/dbt/README.md) | dbt-trino models & data quality tests across `events`, `core`, and `marts` |
| [pipelines/orchestration/dagster/](pipelines/orchestration/dagster/README.md) | Dagster (`tohaku_lake`): jobs, schedules, sensors, landing ingest, Iceberg maintenance, integration tests |
| [infra/](infra/README.md) | Docker Compose service configs (Kafka Connect, Trino, Lakekeeper, RustFS) and monitoring stack |
| [docs/](docs/) | Business domain specs, data contracts, ADRs (`docs/decisions/`), and slice specs/plans (`docs/superpowers/`) |
| [scripts/](scripts/) | `init.sh` (offline baseline checks), `check-gates.sh` (pre-handoff lint & repo gates) |

---

## Quick Start

**Prerequisites:** Docker Compose, [uv](https://docs.astral.sh/uv/).

```bash
# 1. Run offline baseline (lockfiles, unit tests for simulator, debezium, dagster)
scripts/init.sh

# 2. Run repo quality gates (lint, import boundaries, dbt parse, security rules)
scripts/check-gates.sh
```

- **Generate synthetic data:** see [simulator/README.md](simulator/README.md) (`tohaku-sim backfill`, `tohaku-sim settle`, `tohaku-sim check`).
- **Run the local lakehouse stack:** see [pipelines/orchestration/dagster/README.md](pipelines/orchestration/dagster/README.md) and [pipelines/ingestion/iceberg-sink/README.md](pipelines/ingestion/iceberg-sink/README.md).
- **Full integration tests:** run nightly and on-demand via `.github/workflows/lake-integration.yml` (5 parallel matrix shards).

---

## Documentation & Project Status

*Note: Design documents and ADRs in `docs/` are written in Vietnamese.*

| Doc | Topic |
|---|---|
| [docs/STATUS.md](docs/STATUS.md) | **Single source of truth** for slice progress, verification evidence, and `BLOCKED` items |
| [docs/01-payment-basics.md](docs/01-payment-basics.md) | Online payments primer, money flow, transaction lifecycle, glossary |
| [docs/02-business-problems.md](docs/02-business-problems.md) | PSP business problems & KPI catalog (`KPI-*`) |
| [docs/03-data-sources.md](docs/03-data-sources.md) | Data sources & ingestion contracts |
| [docs/04-oltp-schema-reference.md](docs/04-oltp-schema-reference.md) | Hyperswitch v1 OLTP schema (13 tables) & KPI mapping |
| [docs/05-fake-data-rules.md](docs/05-fake-data-rules.md) | Synthetic data generation rules & ground-truth answers |
| [docs/06-fee-margin-rules.md](docs/06-fee-margin-rules.md) | Connector fee, MDR revenue & margin calculation rules |
| [AGENTS.md](AGENTS.md) | Engineering standards, git workflow & agent collaboration rules |
