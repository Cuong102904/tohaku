-- The successful refunds of an attempt never exceed what was captured (settled) for it
-- (spec 2026-12-15-disp-analytics §6). Only attempts with settled rows are checked: a capture whose
-- settled event is not in money_event yet (late) must not fail the build. Returns the offenders.
WITH refunded AS (
  SELECT attempt_id, merchant_id, sum(refund_amount_minor) AS refunded_minor
  FROM {{ ref('fct_refund') }}
  WHERE refund_status = 'success'
  GROUP BY attempt_id, merchant_id
),

captured AS (
  SELECT attempt_id, merchant_id, sum(amount_minor) AS captured_minor
  FROM {{ ref('money_event') }}
  WHERE event_type = 'settled'
  GROUP BY attempt_id, merchant_id
)

SELECT r.attempt_id, r.merchant_id, r.refunded_minor, c.captured_minor
FROM refunded r
INNER JOIN captured c
  ON c.attempt_id = r.attempt_id
 AND c.merchant_id = r.merchant_id
WHERE r.refunded_minor > c.captured_minor
