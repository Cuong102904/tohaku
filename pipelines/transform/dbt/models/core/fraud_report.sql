-- depends_on: {{ ref('stg_payment_attempt') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['fraud'],
) }}

{#- Fraud reports from the network (docs/05 §7.4, spec 2026-12-10 Lát A §5.5). Optional var as_of
    (VN date) limits to files delivered by then; without it every loaded file counts. -#}
{%- set as_of = var('as_of', none) -%}
{%- set attempt_rel = load_relation(ref('stg_payment_attempt')) if execute else none -%}

WITH files AS (
  SELECT file_hash, file_name, delivered_at, ingested_at
  FROM {{ source('raw', 'landing_file') }}
  WHERE kind = 'fraud_report'
    AND status = 'loaded'
    {% if as_of %}
    AND CAST(delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ as_of }}'
    {% endif %}
),

lines AS (
  -- Physical duplicates (same file_hash, line_no) collapse; a resent file is a duplicate hash.
  SELECT l.file_name, l.delivered_at, l.ingested_at, l.line_no, l.field_count, l.fields
  FROM (
    SELECT
      f.file_name,
      f.delivered_at,
      f.ingested_at,
      l.line_no,
      l.field_count,
      l.fields,
      row_number() OVER (PARTITION BY l.file_hash, l.line_no ORDER BY l.ingested_at ASC) AS rn
    FROM {{ source('raw', 'fraud_report_line') }} l
    INNER JOIN files f ON f.file_hash = l.file_hash
  ) l
  WHERE l.rn = 1
    AND l.field_count = 9
    AND cardinality(l.fields) = 9
    AND regexp_like(element_at(l.fields, 8), '^[0-9]+$')
    AND TRY_CAST(element_at(l.fields, 8) AS bigint) IS NOT NULL
    AND TRY_CAST(element_at(l.fields, 5) AS date) IS NOT NULL
    AND TRY_CAST(element_at(l.fields, 6) AS date) IS NOT NULL
    AND NULLIF(element_at(l.fields, 1), '') IS NOT NULL
),

latest AS (
  -- One row per report_id: the newest delivery wins (a corrected file replaces the old row).
  SELECT *
  FROM (
    SELECT
      element_at(fields, 1) AS report_id,
      element_at(fields, 2) AS connector,
      NULLIF(element_at(fields, 3), '') AS connector_transaction_id,
      element_at(fields, 4) AS card_network,
      CAST(element_at(fields, 5) AS date) AS report_date,
      CAST(element_at(fields, 6) AS date) AS transaction_date,
      element_at(fields, 7) AS fraud_type,
      CAST(element_at(fields, 8) AS bigint) AS amount_minor,
      element_at(fields, 9) AS currency,
      file_name,
      line_no,
      delivered_at,
      row_number() OVER (
        PARTITION BY element_at(fields, 1)
        ORDER BY delivered_at DESC, ingested_at DESC, file_name DESC, line_no DESC
      ) AS rn
    FROM lines
  )
  WHERE rn = 1
)
{% if attempt_rel is not none %}
, attempt AS (
  SELECT connector, connector_transaction_id,
         max_by(attempt_id, source_lsn) AS attempt_id,
         max_by(payment_id, source_lsn) AS payment_id,
         max_by(merchant_id, source_lsn) AS merchant_id
  FROM {{ ref('stg_payment_attempt') }}
  WHERE connector_transaction_id IS NOT NULL
    AND COALESCE(is_deleted, false) = false
  GROUP BY connector, connector_transaction_id
)
{% endif %}

SELECT
  r.report_id,
  r.connector,
  r.connector_transaction_id,
  r.card_network,
  r.report_date,
  r.transaction_date,
  r.fraud_type,
  r.amount_minor,
  r.currency,
  {% if attempt_rel is not none %}
  a.attempt_id,
  a.payment_id,
  a.merchant_id,
  CASE WHEN a.attempt_id IS NULL THEN 'unmatched' ELSE 'matched' END AS link_status,
  {% else %}
  CAST(NULL AS varchar) AS attempt_id,
  CAST(NULL AS varchar) AS payment_id,
  CAST(NULL AS varchar) AS merchant_id,
  'unmatched' AS link_status,
  {% endif %}
  r.file_name,
  r.line_no,
  r.delivered_at
FROM latest r
{% if attempt_rel is not none %}
LEFT JOIN attempt a
  ON a.connector = r.connector
 AND a.connector_transaction_id = r.connector_transaction_id
{% endif %}
