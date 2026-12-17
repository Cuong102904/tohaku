-- depends_on: {{ ref('recon_run_input') }}
{{ config(tags=['recon']) }}

{%- set _ = require_as_of() -%}

-- Heron itemized files have no payout row: every valid line of a current file is kept.
WITH
{{ current_settlement_files(
    'heron',
    'payout_reconciliation_itemized',
    'heron_itemized_line',
    heron_line_is_valid('l'),
) }},

parsed AS (
  SELECT
    f.connector,
    CAST(date_parse(f.file_date, '%Y-%m-%d') AS date) AS settlement_date,
    element_at(l.fields, 1) AS batch_id,
    f.part,
    element_at(l.fields, 7) AS event_code,
    {{ heron_event_type('element_at(l.fields, 7)') }} AS event_type,
    NULLIF(element_at(l.fields, 5), '') AS external_ref,
    NULLIF(element_at(l.fields, 4), '') AS parent_ref,
    NULLIF(element_at(l.fields, 3), '') AS source_line_id,
    element_at(l.fields, 12) AS currency,
    {{ heron_minor('element_at(l.fields, 9)', 'element_at(l.fields, 12)') }} AS gross_minor,
    {{ heron_minor('element_at(l.fields, 10)', 'element_at(l.fields, 12)') }} AS fee_total_minor,
    {{ heron_minor('element_at(l.fields, 11)', 'element_at(l.fields, 12)') }} AS net_minor,
    f.file_name,
    l.line_no,
    f.delivered_at
  FROM current_files f
  INNER JOIN valid_lines l
    ON l.file_hash = f.file_hash
)

-- Column order of settlement_line v2, plus event_code. Heron has no fee components, merchant_ref
-- or fx_rate; fee and net are in the transaction currency.
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  CAST(NULL AS varchar) AS merchant_ref,
  source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  CAST(NULL AS bigint) AS fee_interchange_minor,
  CAST(NULL AS bigint) AS fee_scheme_minor,
  CAST(NULL AS bigint) AS fee_markup_minor,
  currency AS fee_currency,
  net_minor,
  currency AS net_currency,
  CAST(NULL AS decimal(18, 8)) AS fx_rate,
  file_name,
  line_no,
  delivered_at,
  event_code
FROM parsed
