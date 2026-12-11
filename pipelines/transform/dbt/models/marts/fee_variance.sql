-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('fee_cost') }}
-- depends_on: {{ ref('recon_internal') }}
{#- Settled attempts whose fee in the acquirer file differs from the fee the tariff predicts by more
    than var('fee_variance_threshold_minor') minor units (default 1, so rounding never creates a
    row). Built from fee_cost because recon_internal has no merchant, network or currency.
    variance_reason is always 'other' in S9a; double_fee and downgrade need the D4 scenarios (S9b).
    Rows whose gross also differs (diff_type 'both') stay visible but are kept out of the main
    total (include_in_total = false), because the fee gap is then a consequence of the gross gap.
    Rebuilt in full with the same as_of as fee_cost. -#}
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
  c.merchant_id,
  c.card_network,
  c.currency,
  c.event_date_vn,
  c.expected_cost_minor,
  c.file_cost_minor,
  c.file_cost_minor - c.expected_cost_minor AS variance_minor,
  'other' AS variance_reason,
  COALESCE(ri.diff_type IN ('amount', 'both'), false) AS gross_mismatch,
  ri.diff_type,
  COALESCE(ri.diff_type, '') <> 'both' AS include_in_total,
  DATE '{{ reporting_date }}' AS as_of
FROM {{ ref('fee_cost') }} c
LEFT JOIN {{ ref('recon_internal') }} ri
  ON ri.connector = c.connector
 AND ri.event_type = 'settled'
 AND ri.external_ref = c.connector_transaction_id
WHERE c.cost_status = 'actual'
  AND abs(c.file_cost_minor - c.expected_cost_minor) > {{ threshold }}
