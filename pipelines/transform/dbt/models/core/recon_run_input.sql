-- depends_on: {{ ref('stg_payment_attempt') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{%- set stub_run_id = var('stub_run_id', invocation_id) -%}
{%- set stub_as_of_prev = var('stub_as_of_prev', none) -%}
{%- set stub_ingested_at_prev = var('stub_ingested_at_prev', none) -%}
{%- set stub_source_lsn_prev = var('stub_source_lsn_prev', none) -%}
{%- set stg_attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none -%}

-- Task 10 stub of core.recon_run_input; replaced by the real watermark model in Task 11.
SELECT
  CAST('{{ stub_run_id }}' AS varchar) AS run_id,
  DATE '{{ reporting_date }}' AS as_of,
  {% if stub_as_of_prev is not none and (stub_as_of_prev | string | trim) != '' -%}
  DATE '{{ (stub_as_of_prev | string) | trim }}'
  {%- else -%}
  CAST(NULL AS date)
  {%- endif %} AS as_of_prev,
  (SELECT MAX(ingested_at) FROM {{ source('raw', 'landing_file') }}) AS ingested_at_max,
  {% if not execute or stg_attempt_rel is not none -%}
  (SELECT MAX(source_lsn) FROM {{ ref('stg_payment_attempt') }})
  {%- else -%}
  CAST(NULL AS bigint)
  {%- endif %} AS source_lsn_max,
  {% if stub_ingested_at_prev is not none and (stub_ingested_at_prev | string | trim) != '' -%}
  CAST('{{ (stub_ingested_at_prev | string) | trim }}' AS timestamp(6) with time zone)
  {%- else -%}
  CAST(NULL AS timestamp(6) with time zone)
  {%- endif %} AS ingested_at_prev,
  {% if stub_source_lsn_prev is not none and (stub_source_lsn_prev | string | trim) != '' -%}
  CAST({{ stub_source_lsn_prev }} AS bigint)
  {%- else -%}
  CAST(NULL AS bigint)
  {%- endif %} AS source_lsn_prev
