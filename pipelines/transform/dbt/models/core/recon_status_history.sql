{{ config(
    materialized='incremental',
    incremental_strategy='append',
    full_refresh=false,
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(computed_at)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{%- set _ = require_as_of() -%}

-- Every row written or updated by recon_internal / recon_file_line in the current run is stamped
-- with run_info.as_of, so filtering by as_of = run_info.as_of captures every changed key without
-- re-evaluating recon_affected_keys after recon_internal has already transitioned pending rows.
WITH run_info AS (
  SELECT
    run_id,
    as_of,
    CAST(CURRENT_TIMESTAMP AS timestamp(6) with time zone) AS computed_at
  FROM {{ ref('recon_run_input') }}
  LIMIT 1
),

current_rows AS (
  SELECT
    CAST('money_event' AS varchar) AS subject,
    ri.connector || '|' || ri.event_type || '|' || ri.external_ref AS subject_key,
    ri.status,
    ri.diff_type,
    run_info.as_of,
    run_info.run_id,
    run_info.computed_at
  FROM {{ ref('recon_internal') }} ri
  CROSS JOIN run_info
  {% if is_incremental() %}
  WHERE ri.as_of = run_info.as_of
  {% endif %}

  UNION ALL

  SELECT
    CAST('file_line' AS varchar) AS subject,
    rf.file_name || '|' || CAST(rf.line_no AS varchar) AS subject_key,
    rf.status,
    CAST(NULL AS varchar) AS diff_type,
    run_info.as_of,
    run_info.run_id,
    run_info.computed_at
  FROM {{ ref('recon_file_line') }} rf
  CROSS JOIN run_info
  {% if is_incremental() %}
  WHERE rf.as_of = run_info.as_of
  {% endif %}

  UNION ALL

  -- recon_bank_batch is rebuilt whole every run (all rows carry this run's as_of); the comparison
  -- with the latest history row below keeps only the batches whose status changed.
  SELECT
    CAST('bank_batch' AS varchar) AS subject,
    bb.connector || '|' || bb.batch_id || '|' || bb.currency AS subject_key,
    bb.status,
    CAST(NULL AS varchar) AS diff_type,
    run_info.as_of,
    run_info.run_id,
    run_info.computed_at
  FROM {{ ref('recon_bank_batch') }} bb
  CROSS JOIN run_info
)

{% if is_incremental() %}
, latest_history AS (
  SELECT
    subject,
    subject_key,
    status,
    diff_type
  FROM (
    SELECT
      h.subject,
      h.subject_key,
      h.status,
      h.diff_type,
      row_number() OVER (
        PARTITION BY h.subject, h.subject_key
        ORDER BY h.as_of DESC, h.computed_at DESC
      ) AS hist_rank
    FROM {{ this }} h
    WHERE EXISTS (
      SELECT 1
      FROM current_rows c
      WHERE c.subject = h.subject
        AND c.subject_key = h.subject_key
    )
  )
  WHERE hist_rank = 1
)

SELECT
  c.subject,
  c.subject_key,
  c.status,
  c.diff_type,
  c.as_of,
  c.run_id,
  c.computed_at
FROM current_rows c
LEFT JOIN latest_history lh
  ON lh.subject = c.subject
 AND lh.subject_key = c.subject_key
WHERE lh.subject IS NULL
   OR c.status IS DISTINCT FROM lh.status
   OR c.diff_type IS DISTINCT FROM lh.diff_type
{% else %}
SELECT
  subject,
  subject_key,
  status,
  diff_type,
  as_of,
  run_id,
  computed_at
FROM current_rows
{% endif %}
