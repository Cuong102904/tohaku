-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_settlement_keys') }}
-- depends_on: {{ source('raw', 'ref_connector_cost') }}
-- depends_on: {{ source('raw', 'ref_business_calendar') }}
{{ config(materialized='ephemeral', tags=['recon']) }}

{#- Keys (connector, event_type, external_ref) to recompute this run (spec 2026-12-10 Lát A §5.3):
    (1) every key of every file of a batch that got a file, from stg_settlement_keys (superseded
        parts included, so keys that left the batch are recomputed too);
    (2) money_event rows (re)computed by this run: money_event keeps its own per-table CDC
        watermark and also recomputes everything when the tariff or calendar changed;
    (3) pending keys past their due date;
    (4) files delivered in (as_of_prev, as_of], part of (1). -#}

{%- set reporting_date = require_as_of() -%}
{%- set recon_schema = var('recon_schema', none) -%}
{%- set resolved_core_schema = recon_schema if recon_schema is not none else (var('schema_prefix', '') ~ 'core') -%}
{%- set recon_internal_rel = adapter.get_relation(database=target.database, schema=resolved_core_schema, identifier='recon_internal') if (execute and not flags.FULL_REFRESH) else none -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}
{%- set as_of = ctx.get('as_of', reporting_date) -%}
{%- set as_of_prev = ctx.get('as_of_prev') -%}
{%- set ing_max = ctx.get('ingested_at_max') -%}
{%- set ing_prev = ctx.get('ingested_at_prev') -%}
{%- set batch_level = "('payout', 'reserve_adjustment', 'fee_other')" -%}

{% if not execute or not ctx.get('ready') or as_of_prev is none or flags.FULL_REFRESH %}
SELECT m.connector, m.event_type, m.external_ref
FROM {{ ref('money_event') }} m
UNION
SELECT sl.connector, sl.event_type, sl.external_ref
FROM {{ ref('settlement_line') }} sl
WHERE sl.event_type NOT IN {{ batch_level }}
  AND sl.external_ref IS NOT NULL
{% else %}
{%- set ing_max_filter = "AND k.ingested_at <= CAST('" ~ ing_max ~ "' AS timestamp(6) with time zone)" if ing_max is not none else "" -%}
WITH affected_batches AS (
  SELECT DISTINCT k.connector, k.batch_id
  FROM {{ ref('stg_settlement_keys') }} k
  WHERE true
    {{ ing_max_filter }}
    AND (
      (
        CAST(k.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
        {% if ing_prev is not none %}
        AND k.ingested_at > CAST('{{ ing_prev }}' AS timestamp(6) with time zone)
        {% endif %}
      )
      OR (
        CAST(k.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) > DATE '{{ as_of_prev }}'
        AND CAST(k.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
      )
    )
)

SELECT DISTINCT k.connector, k.event_type, k.external_ref
FROM {{ ref('stg_settlement_keys') }} k
INNER JOIN affected_batches ab
  ON k.connector = ab.connector
 AND k.batch_id = ab.batch_id
WHERE CAST(k.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
  {{ ing_max_filter }}
  AND k.event_type NOT IN {{ batch_level }}
  AND k.external_ref IS NOT NULL

UNION
SELECT m.connector, m.event_type, m.external_ref
FROM {{ ref('money_event') }} m
WHERE m.run_id = '{{ invocation_id }}'

{% if recon_internal_rel is not none %}
UNION
SELECT t.connector, t.event_type, t.external_ref
FROM {{ recon_internal_rel }} t
WHERE t.status = 'pending'
  AND t.due_date < DATE '{{ as_of }}'
{% endif %}
{% endif %}
