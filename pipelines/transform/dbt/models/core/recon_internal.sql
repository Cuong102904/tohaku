-- depends_on: {{ ref('recon_affected_keys') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['connector', 'event_type', 'external_ref'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(due_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{#- shortcut: a change of core.fx_rate or connector_cost does not enter recon_affected_keys; rebuild
    with --full-refresh when reference data changes (spec Lát B §9). -#}
{%- set fx_tolerance = var('fx_tolerance', '0.0001') -%}
{%- set fx_spread = var('fx_spread', '0.01') -%}

-- Internal side of reconciliation: one row per money event, keyed
-- (connector, event_type, external_ref) (decisions/011, spec 2026-12-10 Lát A §5.3).
WITH target_events AS (
  SELECT m.*
  FROM {{ ref('money_event') }} m
  {% if is_incremental() %}
  INNER JOIN {{ ref('recon_affected_keys') }} ak
    ON m.connector = ak.connector
   AND m.event_type = ak.event_type
   AND m.external_ref = ak.external_ref
  {% endif %}
),

first_line AS (
  SELECT
    connector,
    event_type,
    external_ref,
    gross_minor,
    currency,
    fee_total_minor,
    fee_interchange_minor,
    fee_currency,
    fx_rate
  FROM (
    SELECT
      sl.connector,
      sl.event_type,
      sl.external_ref,
      sl.gross_minor,
      sl.currency,
      sl.fee_total_minor,
      sl.fee_interchange_minor,
      sl.fee_currency,
      sl.fx_rate,
      row_number() OVER (
        PARTITION BY sl.connector, sl.event_type, sl.external_ref
        ORDER BY sl.delivered_at ASC, sl.file_name ASC, sl.line_no ASC
      ) AS match_rank
    FROM {{ ref('settlement_line') }} sl
    WHERE sl.external_ref IS NOT NULL
  )
  WHERE match_rank = 1
),

joined AS (
  SELECT
    e.*,
    sl.external_ref IS NOT NULL AS has_line,
    sl.gross_minor AS sl_gross_minor,
    sl.currency AS sl_currency,
    sl.fee_total_minor AS sl_fee_total_minor,
    sl.fee_interchange_minor AS sl_fee_interchange_minor,
    sl.fx_rate AS sl_fx_rate,
    -- Fee in another currency than the transaction (Kestrel USD, fee in VND): compared in the
    -- file's currency with the line's own fx_rate, so a fee mismatch and a rate mismatch separate.
    COALESCE(sl.fee_currency <> e.currency, false) AS cross_ccy,
    -- Reference rate the file should carry: USD->VND of the event day minus the spread.
    fx.rate * (DECIMAL '1' - CAST('{{ fx_spread }}' AS decimal(9, 4))) AS ref_fx_rate
  FROM target_events e
  LEFT JOIN first_line sl
    ON sl.connector = e.connector
   AND sl.event_type = e.event_type
   AND sl.external_ref = e.external_ref
  LEFT JOIN {{ ref('fx_rate') }} fx
    ON fx.rate_date = e.event_date_vn
   AND fx.base_currency = e.currency
   AND fx.quote_currency = 'VND'
),

flags AS (
  SELECT
    j.*,
    j.sl_gross_minor <> j.amount_minor OR j.sl_currency <> j.currency AS amount_diff,
    j.sl_fee_total_minor IS DISTINCT FROM (
      CASE WHEN j.cross_ccy
        THEN {{ fee_in_file_currency('j.expected_fee_exact', 'j.sl_fx_rate', 'true') }}
        ELSE j.expected_fee_minor END
    ) AS fee_diff,
    -- Spec Lát B §7.2 conditions 2 and 3 of fee_downgrade (condition 1 is fee_diff): capture more
    -- than 48 hours after authorize, and the file interchange equals expected x 1.5.
    j.event_type = 'settled'
      AND j.expected_interchange_exact IS NOT NULL
      AND j.authorized_at_utc IS NOT NULL
      AND j.event_at_utc > date_add('hour', 48, j.authorized_at_utc)
      AND j.sl_fee_interchange_minor IS NOT DISTINCT FROM (
        {{ fee_in_file_currency("j.expected_interchange_exact * DECIMAL '1.5'", 'j.sl_fx_rate', 'j.cross_ccy') }}
      ) AS downgrade_shape,
    j.sl_fx_rate IS NOT NULL
      AND j.ref_fx_rate IS NOT NULL
      AND abs(j.sl_fx_rate - j.ref_fx_rate) / j.ref_fx_rate > CAST('{{ fx_tolerance }}' AS decimal(18, 8)) AS fx_diff
  FROM joined j
)

SELECT
  f.connector,
  f.event_type,
  f.external_ref,
  f.parent_ref,
  f.event_date_vn,
  f.due_date,
  f.amount_minor AS gross_minor,
  f.expected_fee_minor,
  CASE WHEN f.has_line THEN f.sl_gross_minor ELSE CAST(NULL AS bigint) END AS file_gross_minor,
  CASE WHEN f.has_line THEN f.sl_fee_total_minor ELSE CAST(NULL AS bigint) END AS file_fee_minor,
  CASE
    WHEN NOT f.has_line AND DATE '{{ reporting_date }}' <= f.due_date THEN 'pending'
    WHEN NOT f.has_line THEN 'missing_in_file'
    WHEN f.amount_diff OR f.fee_diff OR f.fx_diff THEN 'matched_with_diff'
    ELSE 'matched'
  END AS status,
  -- Precedence when several apply: both (amount + fee) > amount > fee_downgrade > fee > fx.
  CASE
    WHEN NOT f.has_line THEN CAST(NULL AS varchar)
    WHEN f.amount_diff AND f.fee_diff THEN 'both'
    WHEN f.amount_diff THEN 'amount'
    WHEN f.fee_diff AND f.downgrade_shape THEN 'fee_downgrade'
    WHEN f.fee_diff THEN 'fee'
    WHEN f.fx_diff THEN 'fx'
    ELSE CAST(NULL AS varchar)
  END AS diff_type,
  DATE '{{ reporting_date }}' AS as_of
FROM flags f
