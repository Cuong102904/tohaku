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
