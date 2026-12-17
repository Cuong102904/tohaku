{{ config(materialized='view', tags=['recon']) }}

{%- set _ = require_as_of() -%}

-- One row per (connector, batch_id, currency) of the current batches (spec 2026-12-10 Lát B §7.1).
-- `currency` is the NET currency, the currency the payout is paid in (Kestrel USD rows net to VND).
-- payout_amount = -gross_minor of the payout line (Ibis, Kestrel); Heron has no payout line, its
-- payout is the sum of net per automatic_payout_id, so payout_amount = net_total.
-- Stateless view, exempt from the two-run test (AGENTS.md rule 7).
SELECT
  connector,
  batch_id,
  net_currency AS currency,
  min(settlement_date) AS settlement_date,
  sum(CASE WHEN event_type <> 'payout' THEN net_minor ELSE 0 END) AS net_total,
  CASE
    WHEN connector = 'heron' THEN sum(CASE WHEN event_type <> 'payout' THEN net_minor ELSE 0 END)
    WHEN count_if(event_type = 'payout') > 0 THEN -sum(CASE WHEN event_type = 'payout' THEN gross_minor ELSE 0 END)
  END AS payout_amount,
  (
    connector = 'heron'
    OR (
      count_if(event_type = 'payout') > 0
      AND -sum(CASE WHEN event_type = 'payout' THEN gross_minor ELSE 0 END)
          = sum(CASE WHEN event_type <> 'payout' THEN net_minor ELSE 0 END)
    )
  ) AS batch_complete
FROM {{ ref('settlement_line') }}
GROUP BY connector, batch_id, net_currency
