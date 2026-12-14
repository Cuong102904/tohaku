{#- One row per internal money event of core.recon_internal, with VND amounts, merchant, card network
    and the settlement date of the matched line (spec 2026-12-13-recon-analytics §5.1). Rebuilt in full.
    The status is core's; this model never re-derives it. Every due flag and age uses the run's single
    report date (var as_of, the as_of of the last committed recon run), never core's per-row as_of,
    which is the last date a key was re-evaluated (§5.0). -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(due_date)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon_mart'],
) }}

{%- set report_date = require_as_of() -%}

WITH matched_line AS (
  -- The one line core matched per key: recon_file_line marks only the first line of a key matched.
  SELECT
    fl.connector,
    fl.event_type,
    fl.external_ref,
    fl.settlement_date,
    sl.currency AS file_currency,
    sl.fee_currency AS file_fee_currency,
    sl.fx_rate AS file_fx_rate
  FROM {{ ref('recon_file_line') }} fl
  INNER JOIN {{ ref('settlement_line') }} sl
    ON sl.file_name = fl.file_name
   AND sl.line_no = fl.line_no
  WHERE fl.status = 'matched'
),

events AS (
  SELECT
    ri.connector,
    ri.event_type,
    ri.external_ref,
    ri.parent_ref,
    me.merchant_id,
    me.card_network,
    me.currency,
    ri.event_date_vn,
    ri.due_date,
    ml.settlement_date,
    ri.status,
    ri.diff_type,
    abs(ri.gross_minor) AS gross_minor,
    abs(ri.file_gross_minor) AS file_gross_minor,
    abs(ri.expected_fee_minor) AS expected_fee_minor,
    abs(ri.file_fee_minor) AS file_fee_minor,
    COALESCE(ml.file_currency, me.currency) AS file_currency,
    COALESCE(ml.file_fee_currency, ml.file_currency, me.currency) AS file_fee_currency,
    ml.file_fx_rate,
    ri.as_of AS last_evaluated_on
  FROM {{ ref('recon_internal') }} ri
  INNER JOIN {{ ref('money_event') }} me
    ON me.connector = ri.connector
   AND me.event_type = ri.event_type
   AND me.external_ref = ri.external_ref
  LEFT JOIN matched_line ml
    ON ml.connector = ri.connector
   AND ml.event_type = ri.event_type
   AND ml.external_ref = ri.external_ref
),

valued AS (
  SELECT
    e.*,
    {{ recon_to_vnd('e.gross_minor', 'e.currency', 'e.event_date_vn') }} AS gross_vnd,
    {{ recon_to_vnd('e.file_gross_minor', 'e.file_currency', 'e.event_date_vn') }} AS file_gross_vnd,
    -- Fee difference in the currency the file bills the fee in (Kestrel bills VND fees on USD rows):
    -- the expected fee is brought to that currency with the line's own rate, as core compares it
    -- (recon_internal.sql, fee_in_file_currency), then the difference goes to VND. A side with no
    -- fee counts as 0, so a one-sided fee is a difference of the other side, never NULL.
    {{ recon_to_vnd(
        "abs(COALESCE(e.file_fee_minor, 0) - COALESCE(CASE
            WHEN e.file_fee_currency = e.currency THEN e.expected_fee_minor
            ELSE CAST(floor(CAST(e.expected_fee_minor AS decimal(38, 4)) * e.file_fx_rate / DECIMAL '100' + DECIMAL '0.5') AS bigint)
          END, 0))",
        'e.file_fee_currency', 'e.event_date_vn') }} AS fee_diff_vnd
  FROM events e
)

SELECT
  connector,
  event_type,
  external_ref,
  parent_ref,
  merchant_id,
  card_network,
  currency,
  event_date_vn,
  due_date,
  settlement_date,
  status,
  diff_type,
  gross_minor,
  gross_vnd,
  CASE WHEN diff_type IN ('amount', 'both') THEN abs(COALESCE(file_gross_vnd, 0) - gross_vnd) ELSE 0 END AS amount_diff_abs_vnd,
  CASE WHEN diff_type IN ('fee', 'fee_downgrade', 'both') THEN fee_diff_vnd ELSE 0 END AS fee_diff_abs_vnd,
  -- Money of an open break, the one amount KPI-RECON-02/03/04 add up: the whole event when the
  -- file lacks it, the amount and fee differences when it is matched_with_diff (fx breaks: 0, §5.3).
  CASE
    WHEN status = 'missing_in_file' THEN gross_vnd
    WHEN status = 'matched_with_diff' THEN
      (CASE WHEN diff_type IN ('amount', 'both') THEN abs(COALESCE(file_gross_vnd, 0) - gross_vnd) ELSE 0 END)
      + (CASE WHEN diff_type IN ('fee', 'fee_downgrade', 'both') THEN fee_diff_vnd ELSE 0 END)
  END AS break_vnd,
  due_date < DATE '{{ report_date }}' AS is_due,
  status IN ('missing_in_file', 'matched_with_diff') AS is_open_break,
  CASE
    WHEN status IN ('missing_in_file', 'matched_with_diff')
      THEN date_diff('day', due_date, DATE '{{ report_date }}')
  END AS age_days,
  DATE '{{ report_date }}' AS report_date,
  last_evaluated_on
FROM valued
