{#- SELECT of core.stg_<table>: events without its technical duplicates. Two events with the same
    (pk columns, source_lsn) are the same change delivered twice (sink replay, Debezium restart);
    the first delivered (kafka_ts, kafka_offset) wins. Both pk columns matter: snapshot rows of
    different merchants can share an lsn. Business versions (different lsn) are all kept. -#}
{% macro cdc_dedup(events_relation, pk_columns) -%}
{%- set columns = adapter.get_columns_in_relation(events_relation) if execute else [] -%}
SELECT
{%- if columns %}
{%- for column in columns %}
  "{{ column.name }}"{{ "," if not loop.last }}
{%- endfor %}
{%- else %}
  *
{%- endif %}
FROM (
  SELECT
    e.*,
    row_number() OVER (
      PARTITION BY {% for column in pk_columns %}{{ column }}, {% endfor %}source_lsn
      ORDER BY kafka_ts, kafka_offset
    ) AS dedup_rank
  FROM {{ events_relation }} e
)
WHERE dedup_rank = 1
{%- endmacro %}
