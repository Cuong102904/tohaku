{#- The type map of a raw table: a list of {name, raw_type, target_type, cast}, kept in
    type_maps/<table>.yml as `meta.type_map` of the source table and generated from Avro. The
    graph is empty while dbt parses, so parsing gets an empty list. -#}
{% macro cdc_type_map(source_name, table_name) -%}
  {%- if not execute -%}
    {{- return([]) -}}
  {%- endif -%}
  {%- for node in graph.sources.values() -%}
    {%- if node.source_name == source_name and node.name == table_name -%}
      {{- return(node.meta.type_map) -}}
    {%- endif -%}
  {%- endfor -%}
  {{- exceptions.raise_compiler_error('no type map for source ' ~ source_name ~ '.' ~ table_name) -}}
{%- endmacro %}

{#- Value of one source column of a change event: `before` for deletes, `after` otherwise,
    cast to the target type. `x` in the cast expression stands for the raw value. Timestamps
    are pinned to UTC before the zone is dropped, so the result does not depend on the session
    time zone. -#}
{% macro cdc_column_expr(column) -%}
  {%- set raw -%}CASE WHEN op = 'd' THEN before."{{ column.name }}" ELSE after."{{ column.name }}" END{%- endset -%}
  {%- if column.cast is none -%}
    {{ raw }}
  {%- else -%}
    {%- set converted = modules.re.sub('\\bx\\b', '(' ~ raw ~ ')', column.cast) -%}
    {%- if column.target_type == 'timestamp(6)' -%}
      CAST(at_timezone({{ converted }}, 'UTC') AS timestamp(6))
    {%- else -%}
      CAST({{ converted }} AS {{ column.target_type }})
    {%- endif -%}
  {%- endif -%}
{%- endmacro %}

{#- SELECT of bronze.cdc_<table>: one row per change event, deduplicated by (pk, source_lsn).
    raw_relation: the sink's cdc_<table>_raw; type_map: see cdc_type_map; pk_columns: the
    composite business key (both columns matter: snapshot rows share one lsn). -#}
{% macro cdc_flatten(raw_relation, type_map, pk_columns) -%}
{%- set incremental = is_incremental() -%}
{%- set filters = [] -%}
{%- if incremental -%}{%- do filters.append('received_at >= ' ~ cdc_window_start()) -%}{%- endif -%}
{%- set end_filter = cdc_window_end_filter() | trim -%}
{%- if end_filter -%}{%- do filters.append(end_filter) -%}{%- endif -%}
WITH flat AS (
  SELECT
{%- for column in type_map %}
    {{ cdc_column_expr(column) }} AS "{{ column.name }}",
{%- endfor %}
    op,
    (op = 'd') AS is_deleted,
    source.lsn AS source_lsn,
    CAST(at_timezone(from_unixtime_nanos(source.ts_ms * 1000000), 'UTC') AS timestamp(6)) AS source_ts_ms,
    source.txid AS source_txid,
    source.snapshot AS source_snapshot,
    "_kafka".offset AS kafka_offset,
    received_at
  FROM {{ raw_relation }}
{%- if filters %}
  WHERE {{ filters | join('\n    AND ') }}
{%- endif %}
),
ranked AS (
  SELECT
    flat.*,
    row_number() OVER (
      PARTITION BY {% for column in pk_columns %}{{ column }}, {% endfor %}source_lsn
      ORDER BY received_at, kafka_offset
    ) AS dedup_rank
  FROM flat
)
SELECT
{%- for column in type_map %}
  s."{{ column.name }}",
{%- endfor %}
  s.op,
  s.is_deleted,
  s.source_lsn,
  s.source_ts_ms,
  s.source_txid,
  s.source_snapshot,
  s.kafka_offset,
  s.received_at,
  CAST(current_timestamp AS timestamp(6) with time zone) AS loaded_at
FROM ranked s
WHERE s.dedup_rank = 1
{%- if incremental %}
  AND {{ insert_only(pk_columns, 's') }}
{%- endif %}
{%- endmacro %}
