-- depends_on: {{ ref('recon_run_input') }}
-- depends_on: {{ ref('stg_payment_attempt') }}
-- depends_on: {{ ref('stg_captures') }}
-- depends_on: {{ ref('stg_refund') }}
-- depends_on: {{ ref('stg_dispute') }}
-- depends_on: {{ ref('stg_merchant_connector_account') }}
-- depends_on: {{ ref('merchant_profile') }}
-- depends_on: {{ ref('connector_cost') }}
-- depends_on: {{ ref('business_calendar') }}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['connector', 'event_type', 'external_ref'],
    on_table_exists='replace',
    properties={
        'partitioning': "ARRAY['month(event_date_vn)']",
        'format': "'PARQUET'",
        'compression_codec': "'ZSTD'",
        'target_max_file_size': "'256MB'",
    },
    tags=['recon'],
) }}

{#- Money events seen in the OLTP (spec 2026-12-10 Lát A §5.2, decisions/011): one row the first
    time (by source_lsn) an entity reaches a money state, same rules as the simulator ledger
    (simulator/src/tohaku_sim/ledger/money_events.py). The stg_* views are CDC history, so the
    first version is a min over every version of the entity. -#}

{%- set _ = require_as_of() -%}
{%- set rel = {} -%}
{%- for t in ['payment_attempt', 'captures', 'refund', 'dispute', 'merchant_connector_account'] -%}
  {%- do rel.update({t: (load_relation(ref('stg_' ~ t)) if execute else none)}) -%}
{%- endfor -%}
{%- set profile_rel = load_relation(ref('merchant_profile')) if execute else none -%}

{% if execute and rel['payment_attempt'] is none %}
SELECT
  CAST(NULL AS varchar) AS connector,
  CAST(NULL AS varchar) AS event_type,
  CAST(NULL AS varchar) AS external_ref,
  CAST(NULL AS varchar) AS parent_ref,
  CAST(NULL AS varchar) AS payment_id,
  CAST(NULL AS varchar) AS attempt_id,
  CAST(NULL AS varchar) AS merchant_id,
  CAST(NULL AS varchar) AS card_network,
  CAST(NULL AS varchar) AS card_funding,
  CAST(NULL AS varchar) AS region_type,
  CAST(NULL AS bigint) AS amount_minor,
  CAST(NULL AS varchar) AS currency,
  CAST(NULL AS timestamp(6)) AS event_at_utc,
  CAST(NULL AS timestamp(6)) AS authorized_at_utc,
  CAST(NULL AS date) AS event_date_vn,
  CAST(NULL AS date) AS event_date_contract,
  CAST(NULL AS date) AS due_date,
  CAST(NULL AS decimal(38, 10)) AS expected_fee_exact,
  CAST(NULL AS decimal(38, 10)) AS expected_interchange_exact,
  CAST(NULL AS decimal(38, 10)) AS expected_scheme_exact,
  CAST(NULL AS bigint) AS expected_fee_minor,
  CAST(NULL AS varchar) AS source_table,
  CAST(NULL AS bigint) AS source_lsn,
  CAST(NULL AS varchar) AS run_id
WHERE false
{% else %}
{%- set ctx = fromjson(recon_load_run_context()) -%}
{%- set lsn_max = {
    'payment_attempt': ctx.get('source_lsn_max'),
    'captures': ctx.get('captures_lsn_max'),
    'refund': ctx.get('refund_lsn_max'),
    'dispute': ctx.get('dispute_lsn_max'),
} -%}
{%- set lsn_prev = {
    'payment_attempt': ctx.get('source_lsn_prev'),
    'captures': ctx.get('captures_lsn_prev'),
    'refund': ctx.get('refund_lsn_prev'),
    'dispute': ctx.get('dispute_lsn_prev'),
} -%}
{#- shortcut: a connector_cost or business_calendar change recomputes every entity (rare: a new
    tariff or calendar snapshot); upgrade to date-ranged recompute if those runs get too slow. -#}
{%- set restrict = is_incremental() and ctx.get('ready') and ctx.get('as_of_prev') is not none
    and ctx.get('min_changed_cost_date') is none and ctx.get('min_changed_cal_date') is none -%}

{#- upto: versions captured by this run's watermark of their table; new: past the previous one. -#}
{%- set upto = {} -%}
{%- set new = {} -%}
{%- for t in lsn_max -%}
  {%- if not ctx.get('ready') -%}
    {%- do upto.update({t: ''}) -%}
  {%- elif lsn_max[t] is not none -%}
    {%- do upto.update({t: 'AND source_lsn <= ' ~ lsn_max[t]}) -%}
  {%- else -%}
    {%- do upto.update({t: 'AND false'}) -%}
  {%- endif -%}
  {%- do new.update({t: 'source_lsn > ' ~ (lsn_prev[t] if lsn_prev[t] is not none else -1)}) -%}
{%- endfor %}

WITH
attempt_versions AS (
  SELECT a.*
  FROM {{ ref('stg_payment_attempt') }} a
  WHERE COALESCE(a.is_deleted, false) = false
    {{ upto['payment_attempt'] | replace('source_lsn', 'a.source_lsn') }}
),

{% if rel['merchant_connector_account'] is not none %}
latest_mca AS (
  SELECT merchant_connector_id, test_mode
  FROM (
    SELECT
      merchant_connector_id,
      test_mode,
      is_deleted,
      row_number() OVER (PARTITION BY merchant_connector_id ORDER BY source_lsn DESC, kafka_offset DESC) AS rn
    FROM {{ ref('stg_merchant_connector_account') }}
  )
  WHERE rn = 1 AND COALESCE(is_deleted, false) = false
),
{% endif %}

-- One row per attempt with its insert-time attributes (immutable) and its connector reference.
attempt AS (
  SELECT
    v.merchant_id,
    v.attempt_id,
    max_by(v.payment_id, v.source_lsn) AS payment_id,
    max_by(v.connector, v.source_lsn) FILTER (WHERE v.connector IS NOT NULL) AS connector,
    max_by(v.connector_transaction_id, v.source_lsn) FILTER (WHERE v.connector_transaction_id IS NOT NULL) AS txn_id,
    max_by(v.card_network, v.source_lsn) FILTER (WHERE v.card_network IS NOT NULL) AS card_network,
    max_by(v.payment_method_type, v.source_lsn) FILTER (WHERE v.payment_method_type IS NOT NULL) AS card_funding,
    -- payment_method_data reaches the lake only as the issuer's ISO alpha-2 code (Debezium converter
    -- card_issuing_country, decisions/014); immutable per attempt, so any non-NULL version holds it.
    max_by(v.payment_method_data, v.source_lsn) FILTER (WHERE v.payment_method_data IS NOT NULL) AS issuer_country,
    COALESCE(min_by(v.capture_method, v.source_lsn) FILTER (WHERE v.capture_method IS NOT NULL), 'automatic') AS capture_method,
    min_by(v.merchant_connector_id, v.source_lsn) FILTER (WHERE v.merchant_connector_id IS NOT NULL) AS merchant_connector_id,
    min(v.modified_at) FILTER (WHERE v.status IN ('authorized', 'charged')) AS authorized_at_utc,
    bool_or({{ new['payment_attempt'] | replace('source_lsn', 'v.source_lsn') }}) AS is_new
  FROM attempt_versions v
  GROUP BY v.merchant_id, v.attempt_id
),

live_attempt AS (
  SELECT a.*
  FROM attempt a
  {% if rel['merchant_connector_account'] is not none %}
  LEFT JOIN latest_mca mca
    ON a.merchant_connector_id = mca.merchant_connector_id
  WHERE COALESCE(mca.test_mode, false) = false
  {% endif %}
),

events AS (
  -- settled, attempt level (every capture_method except manual_multiple)
  SELECT
    'settled' AS event_type,
    a.merchant_id,
    a.attempt_id,
    COALESCE(min_by(v.connector_transaction_id, v.source_lsn), a.txn_id) AS external_ref,
    min_by(v.amount, v.source_lsn) AS amount_minor,
    min_by(v.currency, v.source_lsn) AS currency,
    min_by(v.modified_at, v.source_lsn) AS event_at_utc,
    'payment_attempt' AS source_table,
    min(v.source_lsn) AS source_lsn,
    bool_or(a.is_new) AS is_new
  FROM attempt_versions v
  INNER JOIN live_attempt a
    ON a.merchant_id = v.merchant_id AND a.attempt_id = v.attempt_id
  WHERE v.status = 'charged'
    AND a.capture_method <> 'manual_multiple'
  GROUP BY a.merchant_id, a.attempt_id, a.txn_id

{% if rel['captures'] is not none %}
  UNION ALL
  -- settled, capture level (rows exist only for manual_multiple)
  SELECT
    'settled',
    a.merchant_id,
    a.attempt_id,
    max_by(c.connector_capture_id, c.source_lsn) FILTER (WHERE c.connector_capture_id IS NOT NULL),
    min_by(c.amount, c.source_lsn) FILTER (WHERE c.status = 'charged'),
    min_by(c.currency, c.source_lsn) FILTER (WHERE c.status = 'charged'),
    min_by(c.modified_at, c.source_lsn) FILTER (WHERE c.status = 'charged'),
    'captures',
    min(c.source_lsn) FILTER (WHERE c.status = 'charged'),
    bool_or({{ new['captures'] | replace('source_lsn', 'c.source_lsn') }}) OR bool_or(a.is_new)
  FROM {{ ref('stg_captures') }} c
  INNER JOIN live_attempt a
    ON a.merchant_id = c.merchant_id AND a.attempt_id = c.authorized_attempt_id
  WHERE COALESCE(c.is_deleted, false) = false
    {{ upto['captures'] | replace('source_lsn', 'c.source_lsn') }}
  GROUP BY a.merchant_id, a.attempt_id, c.capture_id
  HAVING count_if(c.status = 'charged') > 0
{% endif %}

{% if rel['refund'] is not none %}
  UNION ALL
  SELECT
    'refund',
    a.merchant_id,
    a.attempt_id,
    max_by(r.connector_refund_id, r.source_lsn) FILTER (WHERE r.connector_refund_id IS NOT NULL),
    -min_by(r.refund_amount, r.source_lsn) FILTER (WHERE r.refund_status = 'success'),
    min_by(r.currency, r.source_lsn) FILTER (WHERE r.refund_status = 'success'),
    min_by(r.modified_at, r.source_lsn) FILTER (WHERE r.refund_status = 'success'),
    'refund',
    min(r.source_lsn) FILTER (WHERE r.refund_status = 'success'),
    bool_or({{ new['refund'] | replace('source_lsn', 'r.source_lsn') }}) OR bool_or(a.is_new)
  FROM {{ ref('stg_refund') }} r
  INNER JOIN live_attempt a
    ON a.merchant_id = r.merchant_id AND a.attempt_id = r.attempt_id
  WHERE COALESCE(r.is_deleted, false) = false
    {{ upto['refund'] | replace('source_lsn', 'r.source_lsn') }}
  GROUP BY a.merchant_id, a.attempt_id, r.refund_id
  HAVING count_if(r.refund_status = 'success') > 0
{% endif %}

{% if rel['dispute'] is not none %}
  UNION ALL
  SELECT
    e.event_type,
    a.merchant_id,
    a.attempt_id,
    max_by(d.connector_dispute_id, d.source_lsn) FILTER (WHERE d.connector_dispute_id IS NOT NULL),
    CASE e.event_type
      WHEN 'chargeback' THEN -min_by(d.dispute_amount, d.source_lsn)
      WHEN 'chargeback_fee' THEN 0
      ELSE min_by(d.dispute_amount, d.source_lsn)
    END,
    min_by(d.currency, d.source_lsn),
    min_by(d.modified_at, d.source_lsn) FILTER (WHERE e.reached),
    'dispute',
    min(d.source_lsn) FILTER (WHERE e.reached),
    bool_or({{ new['dispute'] | replace('source_lsn', 'd.source_lsn') }}) OR bool_or(a.is_new)
  FROM {{ ref('stg_dispute') }} d
  INNER JOIN live_attempt a
    ON a.merchant_id = d.merchant_id AND a.attempt_id = d.attempt_id
  CROSS JOIN UNNEST(
    ARRAY['chargeback', 'chargeback_fee', 'chargeback_reversal'],
    ARRAY[
      d.dispute_stage = 'dispute',
      d.dispute_stage = 'dispute',
      d.dispute_status = 'dispute_won'
    ]
  ) AS e (event_type, reached)
  WHERE COALESCE(d.is_deleted, false) = false
    {{ upto['dispute'] | replace('source_lsn', 'd.source_lsn') }}
  GROUP BY e.event_type, a.merchant_id, a.attempt_id, d.dispute_id
  HAVING count_if(e.reached) > 0
{% endif %}
),

scoped AS (
  SELECT
    a.connector,
    ev.event_type,
    ev.external_ref,
    a.txn_id AS parent_ref,
    a.payment_id,
    ev.attempt_id,
    ev.merchant_id,
    a.card_network,
    a.card_funding,
    -- Spec Lát B §3.2: domestic means issued in VN; NULL (no code yet) matches the wildcard tariff row.
    CASE
      WHEN a.issuer_country IS NULL THEN CAST(NULL AS varchar)
      WHEN a.issuer_country = 'VN' THEN 'DOMESTIC'
      ELSE 'INTERNATIONAL'
    END AS region_type,
    ev.amount_minor,
    ev.currency,
    ev.event_at_utc,
    a.authorized_at_utc,
    CAST(at_timezone(with_timezone(ev.event_at_utc, 'UTC'), 'Asia/Ho_Chi_Minh') AS date) AS event_date_vn,
    ev.source_table,
    ev.source_lsn
  FROM events ev
  INNER JOIN live_attempt a
    ON a.merchant_id = ev.merchant_id AND a.attempt_id = ev.attempt_id
  WHERE ev.external_ref IS NOT NULL
    AND a.txn_id IS NOT NULL
    {% if restrict %}
    AND ev.is_new
    {% endif %}
),

-- Tariff match rule (spec §3.3): NULL region_type / card_funding is a wildcard, the most specific
-- row wins; a tie is a reference-data error caught by assert_money_event_cost_unique_match. Only
-- connectors with a tariff in force produce events (spec §5.2, connector scope).
costed AS (
  SELECT *
  FROM (
    SELECT
      s.*,
      c.pricing_model,
      c.expected_fee_pct,
      c.interchange_pct,
      c.scheme_fee_pct,
      COALESCE(c.fx_fee_pct, 0) AS fx_fee_pct,
      c.expected_fixed_fee_minor,
      c.chargeback_fee_minor,
      c.settlement_delay_days,
      c.new_merchant_delay_days,
      c.day_cutoff_tz,
      row_number() OVER (
        PARTITION BY s.connector, s.event_type, s.external_ref
        ORDER BY
          (CASE WHEN c.region_type IS NOT NULL THEN 1 ELSE 0 END)
          + (CASE WHEN c.card_funding IS NOT NULL THEN 1 ELSE 0 END) DESC
      ) AS cost_rank
    FROM scoped s
    INNER JOIN {{ ref('connector_cost') }} c
      ON c.connector = s.connector
     AND c.card_scheme = s.card_network
     AND c.currency = s.currency
     AND c.effective_from <= s.event_date_vn
     AND (c.effective_to IS NULL OR s.event_date_vn < c.effective_to)
     AND (c.region_type IS NULL OR c.region_type = s.region_type)
     AND (c.card_funding IS NULL OR c.card_funding = s.card_funding)
  )
  WHERE cost_rank = 1
),

dated AS (
  SELECT
    c.*,
    CAST(at_timezone(with_timezone(c.event_at_utc, 'UTC'), c.day_cutoff_tz) AS date) AS event_date_contract
  FROM costed c
),

delayed AS (
  SELECT
    d.*,
    CASE
      -- Dispute money moves the next business day (docs/05 §7.1).
      WHEN d.event_type IN ('chargeback', 'chargeback_fee', 'chargeback_reversal') THEN 1
      {% if profile_rel is not none %}
      WHEN mp.onboarded_on IS NOT NULL
       AND d.event_date_contract < date_add('day', 90, mp.onboarded_on) THEN d.new_merchant_delay_days
      {% endif %}
      ELSE d.settlement_delay_days
    END AS delay_days
  FROM dated d
  {% if profile_rel is not none %}
  LEFT JOIN {{ ref('merchant_profile') }} mp
    ON mp.merchant_id = d.merchant_id
   AND mp.effective_from <= d.event_date_contract
   AND (mp.effective_to IS NULL OR d.event_date_contract < mp.effective_to)
  {% endif %}
),

business_days AS (
  SELECT
    "date" AS bday_date,
    row_number() OVER (ORDER BY "date" ASC) AS bday_idx
  FROM {{ ref('business_calendar') }}
  WHERE is_business_day = true
),

start_bday AS (
  SELECT
    d.connector,
    d.event_type,
    d.external_ref,
    MIN(bd.bday_idx) AS start_bday_idx
  FROM delayed d
  INNER JOIN business_days bd
    ON bd.bday_date >= d.event_date_contract
  GROUP BY d.connector, d.event_type, d.external_ref
)

SELECT
  d.connector,
  d.event_type,
  d.external_ref,
  d.parent_ref,
  d.payment_id,
  d.attempt_id,
  d.merchant_id,
  d.card_network,
  d.card_funding,
  d.region_type,
  d.amount_minor,
  d.currency,
  d.event_at_utc,
  d.authorized_at_utc,
  d.event_date_vn,
  d.event_date_contract,
  due_bd.bday_date AS due_date,
  -- Unrounded expected fee in the transaction currency (spec §5.2). fx_fee_pct joins the markup
  -- (total only: the interchange and scheme parts are unchanged); the tariff carries it only on
  -- rows whose net currency differs from the transaction currency (Kestrel USD), 0 elsewhere.
  CASE d.event_type
    WHEN 'settled' THEN CAST(d.amount_minor AS decimal(38, 10)) * (d.expected_fee_pct + d.fx_fee_pct) / DECIMAL '100'
      + CAST(d.expected_fixed_fee_minor AS decimal(38, 10))
    WHEN 'chargeback_fee' THEN CAST(d.chargeback_fee_minor AS decimal(38, 10))
    ELSE CAST(0 AS decimal(38, 10))
  END AS expected_fee_exact,
  CASE WHEN d.event_type = 'settled' AND d.pricing_model = 'IC_PLUS_PLUS'
    THEN CAST(d.amount_minor AS decimal(38, 10)) * d.interchange_pct / DECIMAL '100' END AS expected_interchange_exact,
  CASE WHEN d.event_type = 'settled' AND d.pricing_model = 'IC_PLUS_PLUS'
    THEN CAST(d.amount_minor AS decimal(38, 10)) * d.scheme_fee_pct / DECIMAL '100' END AS expected_scheme_exact,
  CASE d.event_type
    WHEN 'settled' THEN {{ fee_minor('d.amount_minor', '(d.expected_fee_pct + d.fx_fee_pct)', 'd.expected_fixed_fee_minor') }}
    WHEN 'chargeback_fee' THEN d.chargeback_fee_minor
    ELSE CAST(0 AS bigint)
  END AS expected_fee_minor,
  d.source_table,
  d.source_lsn,
  -- Lets recon_affected_keys pick exactly the rows (re)computed in this run; not a business column.
  CAST('{{ invocation_id }}' AS varchar) AS run_id
FROM delayed d
INNER JOIN start_bday sb
  ON sb.connector = d.connector
 AND sb.event_type = d.event_type
 AND sb.external_ref = d.external_ref
INNER JOIN business_days due_bd
  ON due_bd.bday_idx = sb.start_bday_idx + d.delay_days
{% endif %}
