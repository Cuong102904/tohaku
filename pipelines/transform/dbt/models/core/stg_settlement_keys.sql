-- depends_on: {{ source('raw', 'landing_file') }}
{{ config(materialized='view', tags=['recon']) }}

-- Reconciliation key of every valid line of every loaded settlement file, superseded parts
-- included, so recon_affected_keys can recompute keys of a whole batch without reading raw
-- column positions (spec 2026-12-10 Lát A §5.4). One UNION ALL branch per connector (Lát B adds
-- Kestrel, Heron). Stateless view: exempt from the two-run test (AGENTS.md rule 7).
SELECT
  lf.connector,
  regexp_extract(lf.file_name, '^STL-(\d{8})\.(\d{2})\.002\.CSV$', 1) AS batch_id,
  lf.file_name,
  lf.delivered_at,
  lf.ingested_at,
  {{ ibis_event_type('element_at(l.fields, 5)') }} AS event_type,
  NULLIF(element_at(l.fields, 1), '') AS external_ref
FROM {{ source('raw', 'landing_file') }} lf
INNER JOIN {{ source('raw', 'ibis_stl_line') }} l
  ON l.file_hash = lf.file_hash
WHERE lf.connector = 'ibis'
  AND lf.kind = 'settlement'
  AND lf.status = 'loaded'
  AND regexp_like(lf.file_name, '^STL-[0-9]{8}\.[0-9]{2}\.002\.CSV$')
  AND {{ ibis_line_is_valid('l') }}

UNION ALL

-- Kestrel and Heron: batch_id is the delivery unit (date in the file name), shared by the parts of
-- a day, so a new part or correction re-keys the whole day. Keys come from the same validity macros
-- as the staging models.
SELECT
  lf.connector,
  regexp_extract(lf.file_name, '^settlement_detail_report_([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS batch_id,
  lf.file_name,
  lf.delivered_at,
  lf.ingested_at,
  {{ kestrel_event_type('element_at(l.fields, 7)') }} AS event_type,
  NULLIF(element_at(l.fields, 8), '') AS external_ref
FROM {{ source('raw', 'landing_file') }} lf
INNER JOIN {{ source('raw', 'kestrel_sdr_line') }} l
  ON l.file_hash = lf.file_hash
WHERE lf.connector = 'kestrel'
  AND lf.kind = 'settlement'
  AND lf.status = 'loaded'
  AND regexp_like(lf.file_name, '^settlement_detail_report_[0-9]{4}-[0-9]{2}-[0-9]{2}(_part[0-9]+)?\.csv$')
  AND {{ kestrel_line_is_valid('l') }}

UNION ALL

SELECT
  lf.connector,
  regexp_extract(lf.file_name, '^payout_reconciliation_itemized_([0-9]{4}-[0-9]{2}-[0-9]{2})', 1) AS batch_id,
  lf.file_name,
  lf.delivered_at,
  lf.ingested_at,
  {{ heron_event_type('element_at(l.fields, 7)') }} AS event_type,
  NULLIF(element_at(l.fields, 5), '') AS external_ref
FROM {{ source('raw', 'landing_file') }} lf
INNER JOIN {{ source('raw', 'heron_itemized_line') }} l
  ON l.file_hash = lf.file_hash
WHERE lf.connector = 'heron'
  AND lf.kind = 'settlement'
  AND lf.status = 'loaded'
  AND regexp_like(lf.file_name, '^payout_reconciliation_itemized_[0-9]{4}-[0-9]{2}-[0-9]{2}(_part[0-9]+)?\.csv$')
  AND {{ heron_line_is_valid('l') }}
