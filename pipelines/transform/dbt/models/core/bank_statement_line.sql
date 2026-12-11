-- depends_on: {{ ref('recon_run_input') }}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['recon'],
) }}

{%- set reporting_date = require_as_of() -%}
{%- set ctx = fromjson(recon_load_run_context()) -%}

-- Bank statement lines (spec 2026-12-10 Lát B §7.3): the newest delivery of each file name wins,
-- a line is deduplicated by (file_hash, line_no), amounts go from major to minor units, and the
-- description is split into batch refs per counterparty. A line whose refs cannot be read, or name
-- a batch the connector does not have (a truncated description can still look like a ref), is
-- `unreadable`; it is matched by (counterparty, currency, amount) within 3 calendar days of its
-- value date only when exactly one payout batch fits, else it is `unidentified`.
-- shortcut: "+-1 business day" is approximated by 3 calendar days, as the simulator answer does;
-- tighten with core.business_calendar if a real bank's value dates need it.
WITH visible_files AS (
  SELECT
    file_name,
    file_hash,
    delivered_at,
    ingested_at
  FROM {{ source('raw', 'landing_file') }}
  WHERE kind = 'bank_statement'
    AND status = 'loaded'
    AND CAST(delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ reporting_date }}'
    {% if ctx.get('ready') and ctx.get('ingested_at_max') is not none %}
    AND ingested_at <= CAST('{{ ctx.ingested_at_max }}' AS timestamp(6) with time zone)
    {% endif %}
    AND regexp_like(file_name, '^bank_statement_[0-9]{4}-[0-9]{2}-[0-9]{2}\.csv$')
),

current_files AS (
  SELECT file_name, file_hash, delivered_at
  FROM (
    SELECT
      file_name,
      file_hash,
      delivered_at,
      row_number() OVER (
        PARTITION BY file_name
        ORDER BY delivered_at DESC, ingested_at DESC, file_hash DESC
      ) AS file_rank
    FROM visible_files
  )
  WHERE file_rank = 1
),

deduped_raw_lines AS (
  SELECT file_hash, line_no, fields
  FROM (
    SELECT
      l.file_hash,
      l.line_no,
      l.fields,
      l.field_count,
      row_number() OVER (
        PARTITION BY l.file_hash, l.line_no
        ORDER BY l.ingested_at ASC, l.raw_line ASC
      ) AS line_rank
    FROM {{ source('raw', 'bank_statement_line') }} l
    INNER JOIN current_files f
      ON l.file_hash = f.file_hash
    WHERE l.field_count = 6
  )
  WHERE line_rank = 1
    AND cardinality(fields) = 6
    AND regexp_like(element_at(fields, 3), '^-?[0-9]+(\.[0-9]+)?$')
    AND regexp_like(element_at(fields, 1), '^[0-9]{4}-[0-9]{2}-[0-9]{2}$')
    AND regexp_like(element_at(fields, 2), '^[0-9]{4}-[0-9]{2}-[0-9]{2}$')
),

parsed AS (
  SELECT
    f.file_name,
    l.line_no,
    f.delivered_at,
    CAST(element_at(l.fields, 1) AS date) AS statement_date,
    CAST(element_at(l.fields, 2) AS date) AS value_date,
    -- ISO 4217 exponent: VND 0, USD 2 (the only currencies the platform settles).
    CAST(round(CAST(element_at(l.fields, 3) AS decimal(24, 4))
      * CASE element_at(l.fields, 4) WHEN 'VND' THEN 1 ELSE 100 END) AS bigint) AS amount_minor,
    element_at(l.fields, 4) AS currency,
    element_at(l.fields, 5) AS counterparty,
    element_at(l.fields, 6) AS description
  FROM current_files f
  INNER JOIN deduped_raw_lines l
    ON l.file_hash = f.file_hash
),

with_refs AS (
  SELECT
    p.*,
    -- Refs as written, then normalised to settlement_batch.batch_id (Ibis: the date of the STL name).
    CASE p.counterparty
      WHEN 'KESTREL' THEN regexp_extract(p.description, '^KESTREL ([0-9]+(\+[0-9]+)*)$', 1)
      WHEN 'HERON' THEN regexp_extract(p.description, '^HERON (po_[0-9]{8}_[A-Z]{3}(\+po_[0-9]{8}_[A-Z]{3})*)$', 1)
      WHEN 'IBIS' THEN regexp_extract(p.description, '^IBIS (STL-[0-9]{8}\.01\.002\.CSV(\+STL-[0-9]{8}\.01\.002\.CSV)*)$', 1)
    END AS ref_text
  FROM parsed p
),

with_batch_ids AS (
  SELECT
    r.*,
    CASE WHEN r.ref_text IS NOT NULL AND r.ref_text <> '' THEN split(r.ref_text, '+') END AS batch_refs
  FROM with_refs r
),

with_ids AS (
  SELECT
    b.*,
    CASE
      WHEN b.batch_refs IS NULL THEN CAST(NULL AS array(varchar))
      WHEN b.counterparty = 'IBIS' THEN transform(b.batch_refs, x -> regexp_extract(x, '^STL-([0-9]{8})', 1))
      ELSE b.batch_refs
    END AS batch_ids
  FROM with_batch_ids b
),

batches AS (
  SELECT connector, batch_id, currency, settlement_date, payout_amount
  FROM {{ ref('settlement_batch') }}
  WHERE payout_amount > 0
),

known_refs AS (
  SELECT
    i.file_name,
    i.line_no,
    count(DISTINCT sb.batch_id) AS n_known
  FROM with_ids i
  CROSS JOIN UNNEST(i.batch_ids) AS t(batch_id)
  INNER JOIN {{ ref('settlement_batch') }} sb
    ON sb.connector = lower(i.counterparty)
   AND sb.batch_id = t.batch_id
  GROUP BY i.file_name, i.line_no
),

readable AS (
  SELECT
    i.*,
    COALESCE(k.n_known = cardinality(i.batch_ids), false) AS refs_known
  FROM with_ids i
  LEFT JOIN known_refs k
    ON k.file_name = i.file_name
   AND k.line_no = i.line_no
),

candidates AS (
  SELECT
    r.file_name,
    r.line_no,
    count(*) AS n_candidates,
    min_by(b.connector, b.settlement_date) AS candidate_connector,
    min_by(b.batch_id, b.settlement_date) AS candidate_batch_id
  FROM readable r
  INNER JOIN batches b
    ON b.connector = lower(r.counterparty)
   AND b.currency = r.currency
   AND b.payout_amount = r.amount_minor
   AND abs(date_diff('day', b.settlement_date, r.value_date)) <= 3
  WHERE NOT r.refs_known
  GROUP BY r.file_name, r.line_no
)

SELECT
  r.file_name,
  r.line_no,
  r.delivered_at,
  r.statement_date,
  r.value_date,
  r.amount_minor,
  r.currency,
  r.counterparty,
  r.description,
  r.batch_refs,
  r.batch_ids,
  CASE
    WHEN r.refs_known THEN 'identified'
    WHEN c.n_candidates = 1 THEN 'matched_by_amount'
    ELSE 'unidentified'
  END AS ref_status,
  CASE WHEN NOT r.refs_known AND c.n_candidates = 1 THEN c.candidate_connector END AS matched_connector,
  CASE WHEN NOT r.refs_known AND c.n_candidates = 1 THEN c.candidate_batch_id END AS matched_batch_id
FROM readable r
LEFT JOIN candidates c
  ON c.file_name = r.file_name
 AND c.line_no = r.line_no
