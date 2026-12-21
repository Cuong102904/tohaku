-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('fee_cost') }}
-- depends_on: {{ ref('recon_internal') }}
{#- Settled events whose fee in the acquirer file differs from the tariff expectation (in the
    file's fee_currency) by more than var('fee_variance_threshold_minor') minor units (default 1).
    Classifies variance_reason as:
      - 'downgrade' when recon_internal.diff_type = 'fee_downgrade' (>48h capture + 1.5x interchange)
      - 'double_fee' when gross matches (diff_type not in amount/both) and file_cost_minor = 2 * expected_cost_file_ccy_minor (> 0)
      - 'other' otherwise
    Rows whose gross also differs (diff_type = 'both') remain visible with gross_mismatch = true
    and include_in_total = false. Rebuilt in full with the same as_of as fee_cost. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(event_date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['fee'],
) }}

{% set reporting_date = require_as_of() %}
{% set threshold = var('fee_variance_threshold_minor', 1) | int %}

SELECT
  c.attempt_id,
  c.connector,
  c.connector_transaction_id,
  c.external_ref,
  c.parent_ref,
  c.merchant_id,
  c.card_network,
  c.currency,
  COALESCE(c.file_cost_currency, c.currency) AS fee_currency,
  c.event_date_vn,
  c.expected_cost_file_ccy_minor AS expected_cost_minor,
  c.file_cost_minor,
  c.file_cost_minor - c.expected_cost_file_ccy_minor AS variance_minor,
  CASE
    WHEN ri.diff_type = 'fee_downgrade' THEN 'downgrade'
    -- Exact 2x match per docs/06 §7 (D4 doubles the rounded minor-unit fee; if a real acquirer
    -- doubles before rounding, ±1 minor unit tolerance can be revisited with live evidence).
    WHEN COALESCE(ri.diff_type, '') NOT IN ('amount', 'both')
     AND c.expected_cost_file_ccy_minor > 0
     AND c.file_cost_minor = 2 * c.expected_cost_file_ccy_minor THEN 'double_fee'
    ELSE 'other'
  END AS variance_reason,
  COALESCE(ri.diff_type IN ('amount', 'both'), false) AS gross_mismatch,
  ri.diff_type,
  COALESCE(ri.diff_type, '') <> 'both' AS include_in_total,
  DATE '{{ reporting_date }}' AS as_of
FROM {{ ref('fee_cost') }} c
LEFT JOIN {{ ref('recon_internal') }} ri
  ON ri.connector = c.connector
 AND ri.event_type = 'settled'
 AND ri.external_ref = c.external_ref
WHERE c.cost_status = 'actual'
  AND c.expected_cost_file_ccy_minor IS NOT NULL
  AND abs(c.file_cost_minor - c.expected_cost_file_ccy_minor) > {{ threshold }}
