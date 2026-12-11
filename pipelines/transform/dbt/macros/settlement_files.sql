{#- Current-file selection shared by the Kestrel and Heron staging models; same rules as
    stg_ibis_settlement_line (spec 2026-12-10 Lát B §7.1): the delivery unit is
    (connector, date in the file name, part); the newest delivery of a unit wins; a correction of
    part 1 replaces the later parts delivered before it; parts after the part that carries the
    payout are dropped. Emits the CTEs visible_files .. current_files and valid_lines, to be
    followed by the caller's own `parsed` CTE. `valid_pred` is a SQL predicate over alias `l`
    (raw line); `payout_pred` (or none) is a predicate over alias `l` marking the payout line. -#}
{% macro current_settlement_files(connector, name_prefix, raw_table, valid_pred, payout_pred=none) -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}
{%- set reporting_date = require_as_of() -%}
visible_files AS (
  SELECT
    connector,
    file_name,
    file_hash,
    delivered_at,
    ingested_at,
    regexp_extract(file_name, '^{{ name_prefix }}_([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS file_date,
    COALESCE(TRY_CAST(regexp_extract(file_name, '_part([0-9]+)\.csv$', 1) AS integer), 1) AS part
  FROM {{ source('raw', 'landing_file') }}
  WHERE connector = '{{ connector }}'
    AND kind = 'settlement'
    AND status = 'loaded'
    AND CAST(delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ reporting_date }}'
    {% if ctx.get('ready') and ctx.get('ingested_at_max') is not none %}
    AND ingested_at <= CAST('{{ ctx.ingested_at_max }}' AS timestamp(6) with time zone)
    {% endif %}
    AND regexp_like(file_name, '^{{ name_prefix }}_[0-9]{4}-[0-9]{2}-[0-9]{2}(_part[0-9]+)?\.csv$')
),

latest_per_part AS (
  SELECT connector, file_date, part, file_name, file_hash, delivered_at
  FROM (
    SELECT
      connector, file_date, part, file_name, file_hash, delivered_at,
      row_number() OVER (
        PARTITION BY connector, file_date, part
        ORDER BY delivered_at DESC, ingested_at DESC, file_hash DESC
      ) AS part_rank
    FROM visible_files
  )
  WHERE part_rank = 1
),

part_one AS (
  SELECT connector, file_date, delivered_at AS part1_delivered_at
  FROM latest_per_part
  WHERE part = 1
),

deduped_raw_lines AS (
  SELECT file_hash, line_no, field_count, fields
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
    FROM {{ source('raw', raw_table) }} l
    INNER JOIN latest_per_part f
      ON l.file_hash = f.file_hash
  )
  WHERE line_rank = 1
),

valid_lines AS (
  SELECT l.file_hash, l.line_no, l.fields
  FROM deduped_raw_lines l
  WHERE {{ valid_pred }}
),

part_after_part_one AS (
  SELECT f.connector, f.file_date, f.part, f.file_name, f.file_hash, f.delivered_at
  FROM latest_per_part f
  LEFT JOIN part_one p1
    ON f.connector = p1.connector
   AND f.file_date = p1.file_date
  WHERE f.part = 1
     OR p1.part1_delivered_at IS NULL
     OR f.delivered_at >= p1.part1_delivered_at
),

{% if payout_pred is not none -%}
payout_parts AS (
  SELECT f.connector, f.file_date, MIN(f.part) AS min_payout_part
  FROM part_after_part_one f
  INNER JOIN valid_lines l
    ON l.file_hash = f.file_hash
  WHERE {{ payout_pred }}
  GROUP BY f.connector, f.file_date
),

current_files AS (
  SELECT f.connector, f.file_date, f.part, f.file_name, f.file_hash, f.delivered_at
  FROM part_after_part_one f
  LEFT JOIN payout_parts pp
    ON f.connector = pp.connector
   AND f.file_date = pp.file_date
  WHERE pp.min_payout_part IS NULL
     OR f.part <= pp.min_payout_part
)
{%- else -%}
current_files AS (
  SELECT connector, file_date, part, file_name, file_hash, delivered_at
  FROM part_after_part_one
)
{%- endif %}
{%- endmacro %}
