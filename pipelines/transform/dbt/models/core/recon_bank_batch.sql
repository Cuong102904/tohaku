{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}

-- One row per payout batch (settlement_batch with payout_amount > 0) matched against the bank
-- statement (spec 2026-12-10 Lát B §7.4). Rebuilt every run, no partition (~900 rows a year): a new
-- statement line can change the amount-based match of a batch outside any key set, so incremental
-- would be wrong. Status changes are recorded by recon_status_history (subject = bank_batch).
WITH batches AS (
  SELECT
    b.connector,
    b.batch_id,
    b.currency,
    b.settlement_date,
    b.payout_amount AS payout_minor,
    -- Due date: settlement day + 1 business day (3 calendar days when the calendar has no later day).
    COALESCE(
      (SELECT min(c."date") FROM {{ ref('business_calendar') }} c
       WHERE c."date" > b.settlement_date AND c.is_business_day),
      date_add('day', 3, b.settlement_date)
    ) AS due_date
  FROM {{ ref('settlement_batch') }} b
  WHERE b.payout_amount > 0
),

-- (statement line, batch) pairs: every ref of an identified line, or the one batch an unreadable
-- line matched by amount.
line_batch AS (
  SELECT
    s.file_name,
    s.line_no,
    s.value_date,
    s.amount_minor,
    s.currency,
    lower(s.counterparty) AS connector,
    t.batch_id,
    cardinality(s.batch_ids) AS n_refs,
    false AS by_amount
  FROM {{ ref('bank_statement_line') }} s
  CROSS JOIN UNNEST(s.batch_ids) AS t(batch_id)
  WHERE s.ref_status = 'identified'

  UNION ALL

  SELECT
    s.file_name,
    s.line_no,
    s.value_date,
    s.amount_minor,
    s.currency,
    s.matched_connector AS connector,
    s.matched_batch_id AS batch_id,
    1 AS n_refs,
    true AS by_amount
  FROM {{ ref('bank_statement_line') }} s
  WHERE s.ref_status = 'matched_by_amount'
),

paired AS (
  SELECT
    b.connector,
    b.batch_id,
    b.currency,
    lb.file_name,
    lb.line_no,
    lb.value_date,
    lb.amount_minor,
    lb.n_refs,
    lb.by_amount,
    -- Payout of all batches the line names, for a merged line.
    sum(b.payout_minor) OVER (PARTITION BY lb.file_name, lb.line_no) AS refs_payout_minor
  FROM batches b
  INNER JOIN line_batch lb
    ON lb.connector = b.connector
   AND lb.batch_id = b.batch_id
   AND lb.currency = b.currency
),

-- A batch named by several lines (a resent transfer) keeps the earliest one, deterministically.
first_line AS (
  SELECT *
  FROM (
    SELECT
      p.*,
      row_number() OVER (
        PARTITION BY p.connector, p.batch_id, p.currency
        ORDER BY p.value_date ASC, p.file_name ASC, p.line_no ASC
      ) AS line_rank
    FROM paired p
  )
  WHERE line_rank = 1
)

SELECT
  b.connector,
  b.batch_id,
  b.currency,
  b.settlement_date,
  b.payout_minor,
  b.due_date,
  f.amount_minor AS statement_amount_minor,
  f.value_date AS statement_date,
  CASE WHEN f.file_name IS NOT NULL THEN f.amount_minor - COALESCE(f.refs_payout_minor, b.payout_minor) END AS diff_minor,
  CASE
    WHEN f.file_name IS NULL AND DATE '{{ reporting_date }}' <= b.due_date THEN 'pending'
    WHEN f.file_name IS NULL THEN 'missing_in_bank'
    WHEN f.by_amount THEN 'matched_by_amount'
    WHEN f.n_refs > 1 AND f.amount_minor = f.refs_payout_minor THEN 'merged'
    WHEN f.amount_minor <> f.refs_payout_minor THEN 'amount_diff'
    ELSE 'matched'
  END AS status,
  DATE '{{ reporting_date }}' AS as_of
FROM batches b
LEFT JOIN first_line f
  ON f.connector = b.connector
 AND f.batch_id = b.batch_id
 AND f.currency = b.currency
