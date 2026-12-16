-- The successful refunds of an attempt never exceed what was captured (settled) for it
-- (spec 2026-12-15-disp-analytics §6). Returns the offending attempts.
WITH refunded AS (
  SELECT attempt_id, sum(refund_amount_minor) AS refunded_minor
  FROM {{ ref('fct_refund') }}
  WHERE refund_status = 'success'
  GROUP BY attempt_id
),

captured AS (
  SELECT attempt_id, sum(amount_minor) AS captured_minor
  FROM {{ ref('money_event') }}
  WHERE event_type = 'settled'
  GROUP BY attempt_id
)

SELECT r.attempt_id, r.refunded_minor, c.captured_minor
FROM refunded r
LEFT JOIN captured c
  ON c.attempt_id = r.attempt_id
WHERE r.refunded_minor > COALESCE(c.captured_minor, 0)
