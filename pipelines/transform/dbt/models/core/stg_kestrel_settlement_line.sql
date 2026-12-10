-- depends_on: {{ ref('recon_run_input') }}
{{ config(tags=['recon']) }}

{%- set _ = require_as_of() -%}

WITH
{{ current_settlement_files(
    'kestrel',
    'settlement_detail_report',
    'kestrel_sdr_line',
    kestrel_line_is_valid('l'),
    "element_at(l.fields, 7) = 'MerchantPayout'",
) }},

parsed AS (
  SELECT
    f.connector,
    CAST(date_parse(f.file_date, '%Y-%m-%d') AS date) AS settlement_date,
    element_at(l.fields, 22) AS batch_id,
    f.part,
    element_at(l.fields, 7) AS event_code,
    {{ kestrel_event_type('element_at(l.fields, 7)') }} AS event_type,
    NULLIF(element_at(l.fields, 8), '') AS external_ref,
    NULLIF(element_at(l.fields, 3), '') AS parent_ref,
    NULLIF(element_at(l.fields, 2), '') AS merchant_ref,
    -- Sign seen from the PSP balance at Kestrel: credit adds, debit removes (a payout is negative).
    {{ kestrel_amount('element_at(l.fields, 11)') }} - {{ kestrel_amount('element_at(l.fields, 10)') }} AS gross_minor,
    element_at(l.fields, 9) AS currency,
    -- Commission and the three split fees are exclusive (kestrel_line_is_valid), so a sum is exact.
    {{ kestrel_amount('element_at(l.fields, 16)') }}
      + {{ kestrel_amount('element_at(l.fields, 17)') }}
      + {{ kestrel_amount('element_at(l.fields, 18)') }}
      + {{ kestrel_amount('element_at(l.fields, 19)') }} AS fee_total_minor,
    CASE WHEN NULLIF(element_at(l.fields, 19), '') IS NOT NULL OR NULLIF(element_at(l.fields, 18), '') IS NOT NULL
           OR NULLIF(element_at(l.fields, 17), '') IS NOT NULL
         THEN {{ kestrel_amount('element_at(l.fields, 19)') }} END AS fee_interchange_minor,
    CASE WHEN NULLIF(element_at(l.fields, 19), '') IS NOT NULL OR NULLIF(element_at(l.fields, 18), '') IS NOT NULL
           OR NULLIF(element_at(l.fields, 17), '') IS NOT NULL
         THEN {{ kestrel_amount('element_at(l.fields, 18)') }} END AS fee_scheme_minor,
    CASE WHEN NULLIF(element_at(l.fields, 19), '') IS NOT NULL OR NULLIF(element_at(l.fields, 18), '') IS NOT NULL
           OR NULLIF(element_at(l.fields, 17), '') IS NOT NULL
         THEN {{ kestrel_amount('element_at(l.fields, 17)') }} END AS fee_markup_minor,
    -- Fees are written in the net currency (docs/03 §3.2): VND for a USD row.
    element_at(l.fields, 13) AS fee_currency,
    {{ kestrel_amount('element_at(l.fields, 15)') }} - {{ kestrel_amount('element_at(l.fields, 14)') }} AS net_minor,
    element_at(l.fields, 13) AS net_currency,
    CAST(NULLIF(element_at(l.fields, 12), '') AS decimal(18, 8)) AS fx_rate,
    f.file_name,
    l.line_no,
    f.delivered_at
  FROM current_files f
  INNER JOIN valid_lines l
    ON l.file_hash = f.file_hash
)

-- Column order of settlement_line v2 (spec 2026-12-10 Lát A §5.1), plus event_code for the
-- rejected view. A legacy Commission (NC) value counts in fee_total only.
SELECT
  connector,
  settlement_date,
  batch_id,
  part,
  event_type,
  external_ref,
  parent_ref,
  merchant_ref,
  CAST(NULL AS varchar) AS source_line_id,
  gross_minor,
  currency,
  fee_total_minor,
  fee_interchange_minor,
  fee_scheme_minor,
  fee_markup_minor,
  fee_currency,
  net_minor,
  net_currency,
  fx_rate,
  file_name,
  line_no,
  delivered_at,
  event_code
FROM parsed
