{#- Lower bound over _raw.received_at for an incremental run.
    An explicit `received_window_start` wins; otherwise max(received_at) of the target minus an
    overlap, so events the sink committed late are still picked up (duplicates are rejected by
    insert_only). Empty target: the epoch. -#}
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
    Existing rows are never updated, only appended. The target scan is pruned to the same
    received_at window as the source, so a replay that arrives later than the window is not
    detected (documented in the README). -#}
{% macro insert_only(pk_columns, alias='s') -%}
  NOT EXISTS (
    SELECT 1 FROM {{ this }} t
    WHERE {% for column in pk_columns %}t.{{ column }} = {{ alias }}.{{ column }}
      AND {% endfor %}t.source_lsn = {{ alias }}.source_lsn
      AND t.received_at >= {{ cdc_window_start() }}
  )
{%- endmacro %}
