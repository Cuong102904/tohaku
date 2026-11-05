{#- Lower bound over _raw.received_at for an incremental run.
    An explicit `received_window_start` wins (Dagster always passes one: the partition window,
    yesterday + today on the schedule); otherwise max(received_at) of the target minus an
    overlap. received_at is the Kafka record timestamp, so a row the sink commits more than the
    overlap late falls before this bare watermark: late pickup is the job of the Dagster window
    (and of backfills for older days), not of this default. Empty target: the epoch. -#}
{% macro cdc_window_start() -%}
  {%- if var('received_window_start', none) is not none -%}
    CAST('{{ var("received_window_start") }}' AS timestamp(6) with time zone)
  {%- else -%}
    (SELECT coalesce(max(received_at), CAST('1970-01-01 00:00:00 UTC' AS timestamp(6) with time zone)) - INTERVAL '{{ var("received_window_overlap_hours", 1) }}' HOUR FROM {{ this }})
  {%- endif -%}
{%- endmacro %}

{#- Optional upper bound; empty when `received_window_end` is not set. -#}
{% macro cdc_window_end_filter() -%}
  {%- if var('received_window_end', none) is not none -%}
    received_at < CAST('{{ var("received_window_end") }}' AS timestamp(6) with time zone)
  {%- endif -%}
{%- endmacro %}

{#- Condition that keeps the rows of `alias` whose (pk, source_lsn) is not in the target yet.
    Existing rows are never updated, only appended.
    The target scan is pruned by business time, not by received_at. received_at is the Kafka
    record timestamp: a replay from Kafka keeps the original one, a Debezium re-snapshot or
    re-emission gets a new one; either way the event keeps its source_ts_ms, so it is compared
    with its original row however old that is, and dedup holds whatever window loaded it. The bound is the day range of the incoming batch
    (`batch`, a CTE with source_ts_ms), which lets Iceberg prune by the day partition. -#}
{% macro insert_only(pk_columns, alias='s', batch='ranked') -%}
  NOT EXISTS (
    SELECT 1 FROM {{ this }} t
    WHERE {% for column in pk_columns %}t.{{ column }} = {{ alias }}.{{ column }}
      AND {% endfor %}t.source_lsn = {{ alias }}.source_lsn
      AND t.source_ts_ms >= (SELECT min(source_ts_ms) FROM {{ batch }})
      AND t.source_ts_ms < (SELECT max(source_ts_ms) FROM {{ batch }}) + INTERVAL '1' DAY
  )
{%- endmacro %}
