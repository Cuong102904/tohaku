-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ source('raw', 'landing_file') }}
-- depends_on: {{ source('raw', 'ibis_stl_line') }}
-- depends_on: {{ source('raw', 'ref_connector_cost') }}
-- depends_on: {{ source('raw', 'ref_business_calendar') }}
{{ config(materialized='ephemeral', tags=['recon']) }}

{%- set reporting_date = require_as_of() -%}
{%- set recon_schema = var('recon_schema', none) -%}
{%- set resolved_core_schema = recon_schema if recon_schema is not none else (var('schema_prefix', '') ~ 'core') -%}
{%- set recon_internal_rel = adapter.get_relation(database=target.database, schema=resolved_core_schema, identifier='recon_internal') if (execute and not flags.FULL_REFRESH) else none -%}
{%- set stg_attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}
{%- set as_of = ctx.get('as_of', reporting_date) -%}
{%- set as_of_prev = ctx.get('as_of_prev') -%}
{%- set ing_max = ctx.get('ingested_at_max') -%}
{%- set ing_prev = ctx.get('ingested_at_prev') -%}
{%- set lsn_max = ctx.get('source_lsn_max') -%}
{%- set lsn_prev = ctx.get('source_lsn_prev') -%}
{%- set min_cost_date = ctx.get('min_changed_cost_date') -%}
{%- set min_cal_date = ctx.get('min_changed_cal_date') -%}

{% if not execute or not ctx.get('ready') or as_of_prev is none or flags.FULL_REFRESH %}
-- First run or full refresh: every key in recon_capture_event and settled settlement_line.
SELECT
  c.connector,
  c.connector_transaction_id AS external_ref
FROM {{ ref('recon_capture_event') }} c
UNION
SELECT
  sl.connector,
  sl.external_ref
FROM {{ ref('settlement_line') }} sl
WHERE sl.event_type = 'settled'
  AND sl.external_ref IS NOT NULL
{% else %}
{%- set ing_max_filter = "AND lf.ingested_at <= CAST('" ~ ing_max ~ "' AS timestamp(6) with time zone)" if ing_max is not none else "" -%}
-- Incremental run: union of the 5 affected-key sources from spec §5.5.
WITH affected_batches AS (
  -- Sources (1) and (4): batches with newly ingested files or files newly visible as as_of advances.
  SELECT DISTINCT
    lf.connector,
    regexp_extract(lf.file_name, '^STL-(\d{8})\.(\d{2})\.002\.CSV$', 1) AS batch_id
  FROM {{ source('raw', 'landing_file') }} lf
  WHERE lf.connector = 'ibis'
    AND lf.kind = 'settlement'
    AND lf.status = 'loaded'
    AND regexp_like(lf.file_name, '^STL-[0-9]{8}\.[0-9]{2}\.002\.CSV$')
    {{ ing_max_filter }}
    AND (
      (
        CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
        {% if ing_prev is not none %}
        AND lf.ingested_at > CAST('{{ ing_prev }}' AS timestamp(6) with time zone)
        {% endif %}
      )
      OR (
        CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) > DATE '{{ as_of_prev }}'
        AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
      )
    )
)

-- Expand to all loaded files of those batches in raw so superseded files' keys are also recomputed.
SELECT DISTINCT
  lf.connector,
  element_at(l.fields, 1) AS external_ref
FROM {{ source('raw', 'landing_file') }} lf
INNER JOIN affected_batches ab
  ON lf.connector = ab.connector
 AND regexp_extract(lf.file_name, '^STL-(\d{8})\.(\d{2})\.002\.CSV$', 1) = ab.batch_id
INNER JOIN {{ source('raw', 'ibis_stl_line') }} l
  ON l.file_hash = lf.file_hash
WHERE lf.kind = 'settlement'
  AND lf.status = 'loaded'
  AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
  {{ ing_max_filter }}
  AND l.field_count = 21
  AND cardinality(l.fields) = 21
  AND element_at(l.fields, 5) = 'I0001'
  AND NULLIF(element_at(l.fields, 1), '') IS NOT NULL

{% if lsn_max is not none and stg_attempt_rel is not none %}
UNION
-- Source (2): internal capture events with source_lsn > watermark.
SELECT DISTINCT
  a.connector,
  a.connector_transaction_id AS external_ref
FROM {{ ref('stg_payment_attempt') }} a
WHERE a.connector = 'ibis'
  AND a.status = 'charged'
  AND a.connector_transaction_id IS NOT NULL
  AND COALESCE(a.is_deleted, false) = false
  AND a.source_lsn <= {{ lsn_max }}
  {% if lsn_prev is not none %}
  AND a.source_lsn > {{ lsn_prev }}
  {% endif %}
{% endif %}

{% if recon_internal_rel is not none %}
UNION
-- Source (3): pending captures whose due_date < as_of.
SELECT
  t.connector,
  t.connector_transaction_id AS external_ref
FROM {{ recon_internal_rel }} t
WHERE t.status = 'pending'
  AND t.due_date < DATE '{{ as_of }}'
{% endif %}

{% if min_cost_date is not none or min_cal_date is not none %}
UNION
-- Source (5): keys affected when connector_cost or business_calendar snapshot changed.
SELECT
  c.connector,
  c.connector_transaction_id AS external_ref
FROM {{ ref('recon_capture_event') }} c
WHERE (
  {% if min_cost_date is not none and min_cal_date is not none %}
  c.event_date_vn >= DATE '{{ min_cost_date }}'
  OR c.event_date_vn >= DATE '{{ min_cal_date }}'
  OR c.due_date >= DATE '{{ min_cal_date }}'
  {% elif min_cost_date is not none %}
  c.event_date_vn >= DATE '{{ min_cost_date }}'
  {% else %}
  c.event_date_vn >= DATE '{{ min_cal_date }}'
  OR c.due_date >= DATE '{{ min_cal_date }}'
  {% endif %}
)
{% if recon_internal_rel is not none and min_cal_date is not none %}
UNION
SELECT
  t.connector,
  t.connector_transaction_id AS external_ref
FROM {{ recon_internal_rel }} t
WHERE t.due_date >= DATE '{{ min_cal_date }}'
{% endif %}
{% endif %}
{% endif %}
