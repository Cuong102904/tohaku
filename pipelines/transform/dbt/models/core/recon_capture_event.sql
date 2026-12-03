-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ ref('stg_merchant_connector_account') }}
-- depends_on: {{ ref('connector_cost') }}
-- depends_on: {{ ref('business_calendar') }}
-- depends_on: {{ source('raw', 'landing_file') }}
-- depends_on: {{ source('raw', 'ref_connector_cost') }}
-- depends_on: {{ source('raw', 'ref_business_calendar') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['connector', 'connector_transaction_id'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(due_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{%- set _ = require_as_of() -%}
{%- set stg_attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none -%}
{%- set stg_mca_rel = load_relation(ref('stg_merchant_connector_account')) if execute else none -%}

{% if execute and stg_attempt_rel is none %}
SELECT
  CAST(NULL AS varchar) AS connector,
  CAST(NULL AS varchar) AS connector_transaction_id,
  CAST(NULL AS varchar) AS attempt_id,
  CAST(NULL AS varchar) AS merchant_id,
  CAST(NULL AS varchar) AS card_network,
  CAST(NULL AS varchar) AS currency,
  CAST(NULL AS bigint) AS gross_minor,
  CAST(NULL AS timestamp(6)) AS event_ts_utc,
  CAST(NULL AS date) AS event_date_vn,
  CAST(NULL AS date) AS due_date,
  CAST(NULL AS bigint) AS expected_fee_minor,
  CAST(NULL AS bigint) AS source_lsn
WHERE false
{% else %}
{%- set ctx = fromjson(recon_load_run_context()) -%}
{%- set lsn_max = ctx.get('source_lsn_max') -%}
{%- set lsn_prev = ctx.get('source_lsn_prev') -%}
{%- set as_of_prev = ctx.get('as_of_prev') -%}
{%- set min_cost_date = ctx.get('min_changed_cost_date') -%}
{%- set min_cal_date = ctx.get('min_changed_cal_date') -%}
{%- set lsn_max_filter = "AND a.source_lsn <= " ~ lsn_max if lsn_max is not none else "AND false" -%}

WITH
{% if stg_mca_rel is not none %}
latest_mca AS (
  SELECT merchant_connector_id, test_mode
  FROM (
    SELECT
      merchant_connector_id,
      test_mode,
      is_deleted,
      row_number() OVER (
        PARTITION BY merchant_connector_id
        ORDER BY source_lsn DESC, kafka_offset DESC
      ) AS rn
    FROM {{ ref('stg_merchant_connector_account') }}
  )
  WHERE rn = 1 AND COALESCE(is_deleted, false) = false
),
{% endif %}
{% if is_incremental() and ctx.get('ready') and as_of_prev is not none %}
affected_capture_keys AS (
  SELECT DISTINCT
    a.connector,
    a.connector_transaction_id
  FROM {{ ref('stg_payment_attempt') }} a
  {% if stg_mca_rel is not none %}
  LEFT JOIN latest_mca mca
    ON a.merchant_connector_id = mca.merchant_connector_id
  {% endif %}
  WHERE a.connector = 'ibis'
    AND a.status = 'charged'
    AND a.connector_transaction_id IS NOT NULL
    AND COALESCE(a.is_deleted, false) = false
    {% if stg_mca_rel is not none %}
    AND COALESCE(mca.test_mode, false) = false
    {% endif %}
    {{ lsn_max_filter }}
    {% if lsn_prev is not none %}
    AND a.source_lsn > {{ lsn_prev }}
    {% endif %}

  {% if min_cost_date is not none or min_cal_date is not none %}
  UNION
  SELECT DISTINCT
    a.connector,
    a.connector_transaction_id
  FROM {{ ref('stg_payment_attempt') }} a
  {% if stg_mca_rel is not none %}
  LEFT JOIN latest_mca mca
    ON a.merchant_connector_id = mca.merchant_connector_id
  {% endif %}
  WHERE a.connector = 'ibis'
    AND a.status = 'charged'
    AND a.connector_transaction_id IS NOT NULL
    AND COALESCE(a.is_deleted, false) = false
    {% if stg_mca_rel is not none %}
    AND COALESCE(mca.test_mode, false) = false
    {% endif %}
    {{ lsn_max_filter }}
    AND (
      {% if min_cost_date is not none and min_cal_date is not none %}
      CAST(a.modified_at + INTERVAL '7' hour AS date) >= DATE '{{ min_cost_date }}'
      OR CAST(a.modified_at + INTERVAL '7' hour AS date) >= DATE '{{ min_cal_date }}'
      {% elif min_cost_date is not none %}
      CAST(a.modified_at + INTERVAL '7' hour AS date) >= DATE '{{ min_cost_date }}'
      {% else %}
      CAST(a.modified_at + INTERVAL '7' hour AS date) >= DATE '{{ min_cal_date }}'
      {% endif %}
    )
  {% endif %}

  {% if min_cal_date is not none %}
  UNION
  SELECT
    existing.connector,
    existing.connector_transaction_id
  FROM {{ this }} existing
  WHERE existing.due_date >= DATE '{{ min_cal_date }}'
  {% endif %}
),
{% endif %}

target_captures AS (
  SELECT
    attempt_id,
    merchant_id,
    connector,
    connector_transaction_id,
    card_network,
    currency,
    gross_minor,
    event_ts_utc,
    event_date_vn,
    source_lsn
  FROM (
    SELECT
      a.attempt_id,
      a.merchant_id,
      a.connector,
      a.connector_transaction_id,
      a.card_network,
      a.currency,
      a.amount AS gross_minor,
      a.modified_at AS event_ts_utc,
      CAST(a.modified_at + INTERVAL '7' hour AS date) AS event_date_vn,
      a.source_lsn,
      row_number() OVER (
        PARTITION BY a.connector, a.connector_transaction_id
        ORDER BY a.source_lsn ASC
      ) AS charged_rank
    FROM {{ ref('stg_payment_attempt') }} a
    {% if is_incremental() and ctx.get('ready') and as_of_prev is not none %}
    INNER JOIN affected_capture_keys ak
      ON a.connector = ak.connector
     AND a.connector_transaction_id = ak.connector_transaction_id
    {% endif %}
    {% if stg_mca_rel is not none %}
    LEFT JOIN latest_mca mca
      ON a.merchant_connector_id = mca.merchant_connector_id
    {% endif %}
    WHERE a.connector = 'ibis'
      AND a.status = 'charged'
      AND a.connector_transaction_id IS NOT NULL
      AND COALESCE(a.is_deleted, false) = false
      {% if stg_mca_rel is not none %}
      AND COALESCE(mca.test_mode, false) = false
      {% endif %}
      {% if ctx.get('ready') %}
      {{ lsn_max_filter }}
      {% endif %}
  )
  WHERE charged_rank = 1
),

business_days AS (
  SELECT
    "date" AS bday_date,
    row_number() OVER (ORDER BY "date" ASC) AS bday_idx
  FROM {{ ref('business_calendar') }}
  WHERE is_business_day = true
),

start_bday AS (
  SELECT
    tc.connector,
    tc.connector_transaction_id,
    MIN(bd.bday_idx) AS start_bday_idx
  FROM target_captures tc
  INNER JOIN business_days bd
    ON bd.bday_date >= tc.event_date_vn
  GROUP BY tc.connector, tc.connector_transaction_id
)

SELECT
  tc.connector,
  tc.connector_transaction_id,
  tc.attempt_id,
  tc.merchant_id,
  tc.card_network,
  tc.currency,
  tc.gross_minor,
  tc.event_ts_utc,
  tc.event_date_vn,
  due_bd.bday_date AS due_date,
  {{ fee_minor('tc.gross_minor', 'cost.expected_fee_pct', 'cost.expected_fixed_fee_minor') }} AS expected_fee_minor,
  tc.source_lsn
FROM target_captures tc
INNER JOIN {{ ref('connector_cost') }} cost
  ON cost.connector = tc.connector
 AND cost.card_scheme = tc.card_network
 AND cost.currency = tc.currency
 AND cost.region_type IS NULL
 AND cost.card_funding IS NULL
 AND cost.effective_from <= tc.event_date_vn
 AND (cost.effective_to IS NULL OR tc.event_date_vn < cost.effective_to)
INNER JOIN start_bday sb
  ON sb.connector = tc.connector
 AND sb.connector_transaction_id = tc.connector_transaction_id
INNER JOIN business_days due_bd
  ON due_bd.bday_idx = sb.start_bday_idx + cost.settlement_delay_days
{% endif %}
