-- depends_on: {{ ref('recon_run_input') }}
{{ config(tags=['recon']) }}

{%- set reporting_date = require_as_of() -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}

WITH visible_files AS (
  SELECT
    connector,
    file_name,
    file_hash,
    delivered_at,
    ingested_at,
    regexp_extract(file_name, '^STL-(\d{8})\.(\d{2})\.002\.CSV$', 1) AS batch_id,
    CAST(regexp_extract(file_name, '^STL-(\d{8})\.(\d{2})\.002\.CSV$', 2) AS integer) AS part
  FROM {{ source('raw', 'landing_file') }}
  WHERE connector = 'ibis'
    AND kind = 'settlement'
    AND status = 'loaded'
    AND CAST(delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ reporting_date }}'
    {% if ctx.get('ready') and ctx.get('ingested_at_max') is not none %}
    AND ingested_at <= CAST('{{ ctx.ingested_at_max }}' AS timestamp(6) with time zone)
    {% endif %}
    AND regexp_like(file_name, '^STL-[0-9]{8}\.[0-9]{2}\.002\.CSV$')
),

latest_per_part AS (
  SELECT
    connector,
    batch_id,
    part,
    file_name,
    file_hash,
    delivered_at
  FROM (
    SELECT
      connector,
      batch_id,
      part,
      file_name,
      file_hash,
      delivered_at,
      row_number() OVER (
        PARTITION BY connector, batch_id, part
        ORDER BY delivered_at DESC, ingested_at DESC, file_hash DESC
      ) AS part_rank
    FROM visible_files
  )
  WHERE part_rank = 1
),

part_one AS (
  SELECT
    connector,
    batch_id,
    delivered_at AS part1_delivered_at
  FROM latest_per_part
  WHERE part = 1
),

deduped_raw_lines AS (
  SELECT
    file_hash,
    line_no,
    field_count,
    fields
  FROM (
    SELECT
      l.file_hash,
      l.line_no,
      l.field_count,
      l.fields,
      row_number() OVER (
        PARTITION BY l.file_hash, l.line_no
        ORDER BY l.ingested_at ASC, l.raw_line ASC
      ) AS line_rank
    FROM {{ source('raw', 'ibis_stl_line') }} l
    INNER JOIN latest_per_part f
      ON l.file_hash = f.file_hash
  )
  WHERE line_rank = 1
),

valid_lines AS (
  SELECT
    l.file_hash,
    l.line_no,
    l.fields
  FROM deduped_raw_lines l
  WHERE {{ ibis_line_is_valid('l') }}
),

part_after_part_one AS (
  SELECT
    f.connector,
    f.batch_id,
    f.part,
    f.file_name,
    f.file_hash,
    f.delivered_at
  FROM latest_per_part f
  LEFT JOIN part_one p1
    ON f.connector = p1.connector
   AND f.batch_id = p1.batch_id
  WHERE f.part = 1
     OR p1.part1_delivered_at IS NULL
     OR f.delivered_at >= p1.part1_delivered_at
),

payout_parts AS (
  SELECT
    f.connector,
    f.batch_id,
    MIN(f.part) AS min_payout_part
  FROM part_after_part_one f
  INNER JOIN valid_lines l
    ON l.file_hash = f.file_hash
  WHERE element_at(l.fields, 5) = 'I0400'
  GROUP BY f.connector, f.batch_id
),

current_files AS (
  SELECT
    f.connector,
    f.batch_id,
    f.part,
    f.file_name,
    f.file_hash,
    f.delivered_at
  FROM part_after_part_one f
  LEFT JOIN payout_parts pp
    ON f.connector = pp.connector
   AND f.batch_id = pp.batch_id
  WHERE pp.min_payout_part IS NULL
     OR f.part <= pp.min_payout_part
),

parsed AS (
  SELECT
    f.connector,
    CAST(date_parse(f.batch_id, '%Y%m%d') AS date) AS settlement_date,
    f.batch_id,
    f.part,
    element_at(l.fields, 5) AS event_code,
    {{ ibis_event_type('element_at(l.fields, 5)') }} AS event_type,
    NULLIF(element_at(l.fields, 1), '') AS external_ref,
    NULLIF(element_at(l.fields, 3), '') AS parent_ref,
    -- Sign seen from the PSP balance at Ibis: CR adds, DR removes (a payout is negative).
    CASE element_at(l.fields, 8)
      WHEN 'CR' THEN CAST(element_at(l.fields, 9) AS bigint)
      WHEN 'DR' THEN -CAST(element_at(l.fields, 9) AS bigint)
    END AS gross_minor,
    element_at(l.fields, 10) AS currency,
    CAST(element_at(l.fields, 12) AS bigint) AS fee_total_minor,
    COALESCE(NULLIF(element_at(l.fields, 13), ''), element_at(l.fields, 10)) AS fee_currency,
    f.file_name,
    l.line_no,
    f.delivered_at
  FROM current_files f
  INNER JOIN valid_lines l
    ON l.file_hash = f.file_hash
)

-- Column order of settlement_line v2 (spec 2026-12-10 Lát A §5.1), plus event_code for the
-- rejected view. Ibis has no fee components, merchant_ref, source_line_id or fx_rate.
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  CAST(NULL AS varchar) AS merchant_ref,
  CAST(NULL AS varchar) AS source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  CAST(NULL AS bigint) AS fee_interchange_minor,
  CAST(NULL AS bigint) AS fee_scheme_minor,
  CAST(NULL AS bigint) AS fee_markup_minor,
  fee_currency,
  gross_minor - fee_total_minor AS net_minor,
  currency AS net_currency,
  CAST(NULL AS decimal(18, 8)) AS fx_rate,
  file_name,
  line_no,
  delivered_at,
  event_code
FROM parsed
