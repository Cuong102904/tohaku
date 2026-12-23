{#- Shared capture-scope CTEs for fee_cost and fee_revenue (S9b, docs/06-fee-margin-rules.md).
    Produces CTEs: attempt_versions, latest_mca (when stg_mca_rel exists), attempt, live_attempt,
    captured_events, charged, and real_merchants.
    Callers must declare `-- depends_on:` for stg_payment_attempt, stg_captures,
    stg_merchant_connector_account, and merchant_profile. -#}
{% macro fee_qualified_captures_ctes(stg_mca_rel, stg_captures_rel, attempt_lsn_filter, captures_lsn_filter) -%}
attempt_versions AS (
  SELECT a.*
  FROM {{ ref('stg_payment_attempt') }} a
  WHERE COALESCE(a.is_deleted, false) = false
    {{ attempt_lsn_filter }}
),

{% if not execute or stg_mca_rel is not none %}
latest_mca AS (
  SELECT merchant_connector_id, test_mode
  FROM (
    SELECT
      merchant_connector_id,
      test_mode,
      is_deleted,
      row_number() OVER (
        PARTITION BY merchant_connector_id
        ORDER BY source_lsn DESC, kafka_offset DESC
      ) AS rn
    FROM {{ ref('stg_merchant_connector_account') }}
  )
  WHERE rn = 1 AND COALESCE(is_deleted, false) = false
),
{% endif %}

-- Aggregate attempt attributes first (matching money_event.sql) so manual_multiple captures that
-- reach charged before the parent payment_attempt still carry connector and card attributes.
attempt AS (
  SELECT
    v.merchant_id,
    v.attempt_id,
    max_by(v.connector, v.source_lsn) FILTER (WHERE v.connector IS NOT NULL) AS connector,
    max_by(v.connector_transaction_id, v.source_lsn) FILTER (WHERE v.connector_transaction_id IS NOT NULL) AS txn_id,
    max_by(v.card_network, v.source_lsn) FILTER (WHERE v.card_network IS NOT NULL) AS card_network,
    max_by(NULLIF(v.payment_method_type, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_type, '') IS NOT NULL) AS card_funding,
    max_by(NULLIF(v.payment_method, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method, '') IS NOT NULL) AS payment_method,
    max_by(NULLIF(v.payment_method_data, ''), v.source_lsn) FILTER (WHERE NULLIF(v.payment_method_data, '') IS NOT NULL) AS issuer_country,
    COALESCE(min_by(v.capture_method, v.source_lsn) FILTER (WHERE v.capture_method IS NOT NULL), 'automatic') AS capture_method,
    min_by(v.merchant_connector_id, v.source_lsn) FILTER (WHERE v.merchant_connector_id IS NOT NULL) AS merchant_connector_id
  FROM attempt_versions v
  GROUP BY v.merchant_id, v.attempt_id
),

live_attempt AS (
  SELECT a.*
  FROM attempt a
  {% if not execute or stg_mca_rel is not none %}
  LEFT JOIN latest_mca mca
    ON a.merchant_connector_id = mca.merchant_connector_id
  WHERE COALESCE(mca.test_mode, false) = false
  {% endif %}
),

captured_events AS (
  -- Branch A: attempt-level capture (automatic / manual / NULL).
  SELECT
    a.attempt_id,
    a.merchant_id,
    a.connector,
    COALESCE(min_by(v.connector_transaction_id, v.source_lsn), a.txn_id) AS external_ref,
    a.txn_id AS parent_ref,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country,
    min_by(v.currency, v.source_lsn) AS currency,
    min_by(v.amount, v.source_lsn) AS gross_minor,
    CAST(at_timezone(with_timezone(min_by(v.modified_at, v.source_lsn), 'UTC'), 'Asia/Ho_Chi_Minh') AS date) AS event_date_vn,
    min(v.source_lsn) AS source_lsn
  FROM attempt_versions v
  INNER JOIN live_attempt a
    ON a.merchant_id = v.merchant_id
   AND a.attempt_id = v.attempt_id
  WHERE v.status = 'charged'
    AND COALESCE(a.capture_method, 'automatic') <> 'manual_multiple'
  GROUP BY
    a.merchant_id,
    a.attempt_id,
    a.connector,
    a.txn_id,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country

  {% if not execute or stg_captures_rel is not none %}
  UNION ALL
  -- Branch B: capture-level rows for manual_multiple attempts.
  SELECT
    a.attempt_id,
    a.merchant_id,
    a.connector,
    max_by(c.connector_capture_id, c.source_lsn) FILTER (WHERE c.connector_capture_id IS NOT NULL) AS external_ref,
    a.txn_id AS parent_ref,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country,
    min_by(c.currency, c.source_lsn) FILTER (WHERE c.status = 'charged') AS currency,
    min_by(c.amount, c.source_lsn) FILTER (WHERE c.status = 'charged') AS gross_minor,
    CAST(at_timezone(with_timezone(min_by(c.modified_at, c.source_lsn) FILTER (WHERE c.status = 'charged'), 'UTC'), 'Asia/Ho_Chi_Minh') AS date) AS event_date_vn,
    min(c.source_lsn) FILTER (WHERE c.status = 'charged') AS source_lsn
  FROM {{ ref('stg_captures') }} c
  INNER JOIN live_attempt a
    ON a.merchant_id = c.merchant_id
   AND a.attempt_id = c.authorized_attempt_id
  WHERE COALESCE(c.is_deleted, false) = false
    AND a.capture_method = 'manual_multiple'
    {{ captures_lsn_filter }}
  GROUP BY
    a.merchant_id,
    a.attempt_id,
    c.capture_id,
    a.connector,
    a.txn_id,
    a.card_network,
    a.card_funding,
    a.payment_method,
    a.issuer_country
  HAVING count_if(c.status = 'charged') > 0
  {% endif %}
),

charged AS (
  SELECT
    attempt_id,
    merchant_id,
    connector,
    external_ref AS connector_transaction_id,
    external_ref,
    parent_ref,
    card_network,
    card_funding,
    payment_method,
    CASE
      WHEN issuer_country IS NULL THEN CAST(NULL AS varchar)
      WHEN issuer_country = 'VN' THEN 'DOMESTIC'
      ELSE 'INTERNATIONAL'
    END AS region_type,
    currency,
    gross_minor,
    event_date_vn
  FROM (
    SELECT
      e.*,
      row_number() OVER (
        PARTITION BY e.connector, e.external_ref
        ORDER BY e.source_lsn ASC
      ) AS charged_rank
    FROM captured_events e
    WHERE e.external_ref IS NOT NULL
      AND e.parent_ref IS NOT NULL
  )
  WHERE charged_rank = 1
),

real_merchants AS (
  -- A merchant flagged is_test on the capture's VN date is excluded (SCD2 by VN date).
  SELECT c.*
  FROM charged c
  LEFT JOIN {{ ref('merchant_profile') }} p
    ON p.merchant_id = c.merchant_id
   AND p.effective_from <= c.event_date_vn
   AND (p.effective_to IS NULL OR c.event_date_vn < p.effective_to)
  WHERE COALESCE(p.is_test, false) = false
)
{%- endmacro %}
