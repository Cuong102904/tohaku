{#- Helpers of the performance marts (spec 2026-12-10-perf-analytics). -#}

{#- Attempt status class of docs/02 section 4.4. `anomalous` (integrity_failure) is reported but never
    counted in a rate; `processing` is everything without a final result. -#}
{% macro perf_status_class(status_expr) -%}
CASE
  WHEN {{ status_expr }} IN ('authorized', 'charged', 'partial_charged', 'partial_charged_and_chargeable',
    'partially_authorized', 'capture_initiated', 'capture_failed', 'void_initiated', 'voided',
    'void_failed', 'voided_post_charge', 'auto_refunded') THEN 'approved'
  WHEN {{ status_expr }} IN ('failure', 'authorization_failed', 'authentication_failed') THEN 'declined'
  WHEN {{ status_expr }} = 'router_declined' THEN 'blocked'
  WHEN {{ status_expr }} = 'integrity_failure' THEN 'anomalous'
  ELSE 'processing'
END
{%- endmacro %}

{#- VN calendar date of a UTC timestamp column (same expression as fee_cost.sql). -#}
{% macro perf_vn_date(ts_expr) -%}
CAST({{ ts_expr }} + INTERVAL '7' hour AS date)
{%- endmacro %}

{#- 00:00 Asia/Ho_Chi_Minh of (as_of + 1 day), as a UTC timestamp(6): the instant the run reports up to.
    A 3DS attempt still authentication_pending `three_ds_timeout_minutes` before it is abandoned;
    later ones are still pending. Never the clock: the same as_of gives the same answer. -#}
{% macro perf_cutoff_utc() -%}
(CAST(DATE '{{ require_as_of() }}' + INTERVAL '1' day AS timestamp(6)) - INTERVAL '7' hour)
{%- endmacro %}

{% macro perf_three_ds_timeout_minutes() -%}
{{- var('three_ds_timeout_minutes', 15) | int -}}
{%- endmacro %}

{#- Body of core.<x>_current: the winning version of every key, from the events table, incrementally.
    `columns` must contain the key columns, is_deleted, source_lsn, kafka_ts and kafka_offset.
    First run, --full-refresh and an empty target (NULL watermark) read all events. Later runs read only
    the events committed at or after the watermark, plus the current row of the keys they touch.

    The winner of a key (highest source_lsn; on a tie the version delivered first, the lowest kafka_offset,
    like cdc_dedup) is found with a GROUP BY on the narrow key columns, whose memory follows the number
    of keys, not of CDC versions; the full rows are then joined back by (key, source_lsn, kafka_offset).
    A row_number() over the wide rows would hold every version in memory: measured, it exceeds the 768 MB
    per-node limit of the dev Trino at 1.1 million attempts with 5 versions each (spec, section 7).
    A final row_number() only drops re-reads of the same event (the boundary of the watermark) and ties. -#}
{% macro current_state_of(source_relation, key_columns, columns) -%}
{%- set keys = key_columns | join(', ') -%}
{%- set cols = columns | join(', ') -%}
{%- set key_match = [] -%}
{%- for k in key_columns -%}{%- do key_match.append('t.' ~ k ~ ' = n.' ~ k) -%}{%- endfor -%}
{%- set win_match = [] -%}
{%- for k in key_columns -%}{%- do win_match.append('c.' ~ k ~ ' = w.' ~ k) -%}{%- endfor -%}
{%- set prefixed = [] -%}
{%- for c in columns -%}{%- do prefixed.append('c.' ~ c) -%}{%- endfor -%}
{%- if is_incremental() -%}
  {%- set watermark = run_query('SELECT max(last_raw_committed_at) FROM ' ~ this).rows[0][0] if execute else none -%}
{%- else -%}
  {%- set watermark = none -%}
{%- endif -%}
WITH new_events AS (
  SELECT {{ cols }}, raw_committed_at AS last_raw_committed_at
  FROM {{ source_relation }}
  {% if watermark is not none -%}
  WHERE raw_committed_at >= CAST('{{ watermark }}' AS timestamp(6) with time zone)
  {%- endif %}
),
candidates AS (
  SELECT * FROM new_events
  {% if watermark is not none -%}
  UNION ALL
  SELECT {{ cols }}, last_raw_committed_at
  FROM {{ this }} t
  WHERE EXISTS (SELECT 1 FROM new_events n WHERE {{ key_match | join(' AND ') }})
  {%- endif %}
),
winner AS (
  SELECT
    {{ keys }},
    max_by(source_lsn, ROW(source_lsn, -kafka_offset)) AS win_lsn,
    max_by(kafka_offset, ROW(source_lsn, -kafka_offset)) AS win_offset,
    max(last_raw_committed_at) AS newest_commit
  FROM candidates
  GROUP BY {{ keys }}
)
SELECT {{ cols }}, last_raw_committed_at
FROM (
  SELECT
    {{ prefixed | join(', ') }},
    w.newest_commit AS last_raw_committed_at,
    row_number() OVER (PARTITION BY {% for k in key_columns %}c.{{ k }}{{ ', ' if not loop.last }}{% endfor %} ORDER BY c.kafka_ts, c.kafka_offset) AS rn
  FROM candidates c
  JOIN winner w
    ON {{ win_match | join(' AND ') }}
   AND c.source_lsn = w.win_lsn
   AND c.kafka_offset = w.win_offset
)
WHERE rn = 1
{%- endmacro %}
