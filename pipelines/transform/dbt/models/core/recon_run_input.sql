-- depends_on: {{ ref('recon_run') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{%- set recon_run_rel = load_relation(ref('recon_run')) if execute else none -%}
{%- set stg_attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none -%}

{%- set ns = namespace(as_of_prev=none, ingested_at_prev=none, source_lsn_prev=none) -%}
{%- if execute and recon_run_rel is not none -%}
  {%- set prev_sql -%}
    SELECT
      CAST(as_of AS varchar),
      CASE
        WHEN ingested_at_max IS NULL THEN NULL
        ELSE CAST(CAST(ingested_at_max AT TIME ZONE 'UTC' AS timestamp(6)) AS varchar) || ' UTC'
      END,
      source_lsn_max
    FROM {{ recon_run_rel }}
    ORDER BY computed_at DESC, as_of DESC
    LIMIT 1
  {%- endset -%}
  {%- set prev_rows = run_query(prev_sql).rows -%}
  {%- if prev_rows | length > 0 -%}
    {%- set ns.as_of_prev = prev_rows[0][0] -%}
    {%- set ns.ingested_at_prev = prev_rows[0][1] -%}
    {%- set ns.source_lsn_prev = prev_rows[0][2] -%}
  {%- endif -%}
{%- endif -%}

{%- if execute and ns.as_of_prev is not none and reporting_date < ns.as_of_prev -%}
  {{- exceptions.raise_compiler_error(
      "as_of (" ~ reporting_date ~ ") must not decrease below previous successful run as_of (" ~ ns.as_of_prev ~ "); use --full-refresh with a separate recon_schema to run an earlier date"
  ) -}}
{%- endif -%}

-- Watermarks are captured once at run start; on-run-end copies this row into core.recon_run on success.
SELECT
  CAST('{{ invocation_id }}' AS varchar) AS run_id,
  DATE '{{ reporting_date }}' AS as_of,
  {% if ns.as_of_prev is not none -%}
  DATE '{{ ns.as_of_prev }}'
  {%- else -%}
  CAST(NULL AS date)
  {%- endif %} AS as_of_prev,
  (SELECT MAX(ingested_at) FROM {{ source('raw', 'landing_file') }}) AS ingested_at_max,
  {% if not execute or stg_attempt_rel is not none -%}
  (SELECT MAX(source_lsn) FROM {{ ref('stg_payment_attempt') }})
  {%- else -%}
  CAST(NULL AS bigint)
  {%- endif %} AS source_lsn_max,
  {% if ns.ingested_at_prev is not none -%}
  CAST('{{ ns.ingested_at_prev }}' AS timestamp(6) with time zone)
  {%- else -%}
  CAST(NULL AS timestamp(6) with time zone)
  {%- endif %} AS ingested_at_prev,
  {% if ns.source_lsn_prev is not none -%}
  CAST({{ ns.source_lsn_prev }} AS bigint)
  {%- else -%}
  CAST(NULL AS bigint)
  {%- endif %} AS source_lsn_prev
