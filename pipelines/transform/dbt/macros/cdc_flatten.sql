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

{#- Primary key columns of a source table, from its type map (meta.primary_key, declared once in
    type_maps/column_handling.yml). The Dagster code reads the same meta (tohaku_lake.sources). -#}
{% macro cdc_primary_key(source_name, table_name) -%}
  {%- if not execute -%}
    {{- return([]) -}}
  {%- endif -%}
  {%- for node in graph.sources.values() -%}
    {%- if node.source_name == source_name and node.name == table_name -%}
      {%- if not node.meta.primary_key -%}
        {{- exceptions.raise_compiler_error('no primary_key for source ' ~ source_name ~ '.' ~ table_name) -}}
      {%- endif -%}
      {{- return(node.meta.primary_key) -}}
    {%- endif -%}
  {%- endfor -%}
  {{- exceptions.raise_compiler_error('no type map for source ' ~ source_name ~ '.' ~ table_name) -}}
{%- endmacro %}

{#- Field names of the `before` struct of a raw table, as a JSON list (read it with `fromjson`;
    a macro cannot hand a list to a plain-Jinja caller). The sink adds a field to `before` only
    once an event with a non-null `before` carries it, while `after` gets it at once, so the
    two structs can differ right after a schema change. -#}
{% macro cdc_before_fields(raw_relation) -%}
  {%- set names = [] -%}
  {%- if execute -%}
    {%- set ns = namespace(type=none) -%}
    {%- for row in run_query('SHOW COLUMNS FROM ' ~ raw_relation).rows -%}
      {%- if row[0] == 'before' -%}{%- set ns.type = row[1] -%}{%- endif -%}
    {%- endfor -%}
    {%- if ns.type is not none -%}
      {#- Split `row(a t, "b c" decimal(38,2), ...)` at depth-1 commas; a field name is the first
          token of each part, with its quotes removed. -#}
      {%- set body = ns.type[ns.type.find('(') + 1 : -1] -%}
      {%- set st = namespace(depth=0, part='') -%}
      {%- for ch in body ~ ',' -%}
        {%- if ch == ',' and st.depth == 0 -%}
          {%- set part = st.part | trim -%}
          {%- if part.startswith('"') -%}
            {%- do names.append(part[1:].split('"')[0]) -%}
          {%- else -%}
            {%- do names.append(part.split(' ')[0]) -%}
          {%- endif -%}
          {%- set st.part = '' -%}
        {%- else -%}
          {%- if ch == '(' -%}{%- set st.depth = st.depth + 1 -%}{%- endif -%}
          {%- if ch == ')' -%}{%- set st.depth = st.depth - 1 -%}{%- endif -%}
          {%- set st.part = st.part ~ ch -%}
        {%- endif -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endif -%}
  {{- names | tojson -}}
{%- endmacro %}

{#- Value of one source column of a change event: `before` for deletes, `after` otherwise,
    cast to the target type. `x` in the cast expression stands for the raw value. A column that
    is not (yet) a field of the `before` struct reads NULL for deletes instead of failing with
    INVALID_COLUMN_REFERENCE. Timestamps are pinned to UTC before the zone is dropped, so the
    result does not depend on the session time zone. -#}
{% macro cdc_column_expr(column, before_fields, table_name=none) -%}
  {%- if column.name in before_fields -%}
    {%- set raw -%}CASE WHEN op = 'd' THEN before."{{ column.name }}" ELSE after."{{ column.name }}" END{%- endset -%}
  {%- else -%}
    {%- set raw -%}CASE WHEN op = 'd' THEN NULL ELSE after."{{ column.name }}" END{%- endset -%}
  {%- endif -%}
  {#- A column that may be TOAST-ed (toast: fail in column_handling.yml) fails the run on the
      Debezium placeholder instead of landing it in events. -#}
  {%- if column.toast == 'fail' -%}
    {%- set raw -%}IF(({{ raw }}) = '__debezium_unavailable_value', CAST(fail('{{ table_name }}.{{ column.name }}: unavailable TOAST value') AS varchar), ({{ raw }})){%- endset -%}
  {%- endif -%}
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

{#- SELECT of events.<table>: one row per raw change event, flattened and typed; no
    deduplication (core.stg_<table> does that). raw_relation: the sink's raw.<table>; type_map:
    see cdc_type_map. from_sql: the relation to read instead of raw_relation (the
    table_changes table function); snapshot_columns: [id_expr, committed_at_expr], the SQL that
    yields raw_snapshot_id and raw_committed_at (NULL when absent); as_of_snapshot: read
    raw_relation as of this snapshot id (full loads). -#}
{% macro cdc_flatten(raw_relation, type_map, from_sql=none, snapshot_columns=none, as_of_snapshot=none) -%}
{%- set before_fields = fromjson(cdc_before_fields(raw_relation)) if execute else [] -%}
{%- set snapshot_id = snapshot_columns[0] if snapshot_columns else 'CAST(NULL AS bigint)' -%}
{%- set committed_at = snapshot_columns[1] if snapshot_columns else 'CAST(NULL AS timestamp(6) with time zone)' -%}
SELECT
{%- for column in type_map %}
  {{ cdc_column_expr(column, before_fields, raw_relation.identifier) }} AS "{{ column.name }}",
{%- endfor %}
  op,
  (op = 'd') AS is_deleted,
  source.lsn AS source_lsn,
  CAST(at_timezone(from_unixtime_nanos(source.ts_ms * 1000000), 'UTC') AS timestamp(6)) AS source_ts,
  source.txid AS source_txid,
  source.snapshot AS source_snapshot,
  "_kafka".offset AS kafka_offset,
  kafka_ts,
  {{ snapshot_id }} AS raw_snapshot_id,
  {{ committed_at }} AS raw_committed_at,
  CAST(current_timestamp AS timestamp(6) with time zone) AS events_loaded_at
FROM {{ from_sql if from_sql else raw_relation }}{% if as_of_snapshot is not none and not from_sql %} FOR VERSION AS OF {{ as_of_snapshot }}{% endif %}
{%- if from_sql %}
-- table_changes also reports rows of snapshots that dropped data files as 'delete': not new events
WHERE _change_type = 'insert'
{%- endif %}
{%- endmacro %}

{#- Empty events result set with the exact contract columns and Trino types when raw.<table>
    does not exist yet (for example, zero-row source tables such as fraud_check before first event). -#}
{% macro cdc_empty_events(type_map) -%}
SELECT
{%- for column in type_map %}
  CAST(NULL AS {{ column.target_type }}) AS "{{ column.name }}",
{%- endfor %}
  CAST(NULL AS varchar) AS op,
  CAST(NULL AS boolean) AS is_deleted,
  CAST(NULL AS bigint) AS source_lsn,
  CAST(NULL AS timestamp(6)) AS source_ts,
  CAST(NULL AS bigint) AS source_txid,
  CAST(NULL AS varchar) AS source_snapshot,
  CAST(NULL AS bigint) AS kafka_offset,
  CAST(NULL AS timestamp(6) with time zone) AS kafka_ts,
  CAST(NULL AS bigint) AS raw_snapshot_id,
  CAST(NULL AS timestamp(6) with time zone) AS raw_committed_at,
  CAST(NULL AS timestamp(6) with time zone) AS events_loaded_at
WHERE false
{%- endmacro %}
