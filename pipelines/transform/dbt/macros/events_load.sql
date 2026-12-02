{#- Body of events.<table>: load the raw table by Iceberg snapshot (spec 4.2, approach D).

    The watermark is raw_snapshot_id of the newest loaded row, stored in the target itself, so it
    is written atomically with the data and follows the order of sink commits, never row values:
    a record the sink commits late (old kafka_ts) is still read, because it sits in a newer
    snapshot. First run, --full-refresh or an empty target read the whole raw table AS OF the newest
    snapshot, stamped with it. An expired watermark snapshot fails loudly. -#}
{% macro events_load(raw_relation, type_map) -%}
{%- if not execute -%}
  {{ cdc_flatten(raw_relation, type_map) }}
{%- else -%}
  {%- set existing_raw = adapter.get_relation(
      database=raw_relation.database,
      schema=raw_relation.schema,
      identifier=raw_relation.identifier,
  ) -%}
  {%- if existing_raw is none -%}
    {#- Table does not exist in raw yet (e.g. zero-row table before first CDC event): emit empty contract schema. -#}
    {{ cdc_empty_events(type_map) }}
  {%- else -%}
    {%- set snapshots = raw_relation.database ~ '.' ~ raw_relation.schema ~ '."' ~ raw_relation.identifier ~ '$snapshots"' -%}
    {%- set newest = run_query('SELECT snapshot_id, committed_at FROM ' ~ snapshots ~ ' ORDER BY committed_at DESC LIMIT 1').rows -%}
    {%- set start = none -%}
    {%- if is_incremental() and newest | length > 0 -%}
      {%- set loaded = run_query('SELECT raw_snapshot_id FROM ' ~ this ~ ' ORDER BY raw_committed_at DESC LIMIT 1').rows -%}
      {%- if loaded | length > 0 -%}{%- set start = loaded[0][0] -%}{%- endif -%}
    {%- endif -%}
    {%- if newest | length == 0 -%}
      {#- No commit yet: nothing to read. -#}
      SELECT * FROM ({{ cdc_flatten(raw_relation, type_map, snapshot_columns=['CAST(0 AS bigint)', "CAST('1970-01-01 00:00:00 UTC' AS timestamp(6) with time zone)"]) }}) WHERE false
    {%- else -%}
      {%- set end_id = newest[0][0] -%}
      {%- set stamp = ['CAST(' ~ end_id ~ ' AS bigint)', "CAST('" ~ newest[0][1] ~ "' AS timestamp(6) with time zone)"] -%}
      {%- if start is none -%}
        {#- Pinned to end_id: a sink commit after the lookup above is left for the next run instead
            of being loaded now with an older stamp (and again by that run). -#}
        {{ cdc_flatten(raw_relation, type_map, snapshot_columns=stamp, as_of_snapshot=end_id) }}
      {%- else -%}
        {%- if run_query('SELECT count(*) FROM ' ~ snapshots ~ ' WHERE snapshot_id = ' ~ start).rows[0][0] | int == 0 -%}
          {{- exceptions.raise_compiler_error('events watermark snapshot ' ~ start ~ ' is no longer in ' ~ snapshots ~ ' (expired); events cannot be loaded incrementally. run: dbt run --full-refresh') -}}
        {%- endif -%}
        {%- if start == end_id -%}
          SELECT * FROM ({{ cdc_flatten(raw_relation, type_map, snapshot_columns=stamp) }}) WHERE false
        {%- else -%}
          {{ cdc_flatten(
              raw_relation,
              type_map,
              from_sql="TABLE(iceberg.system.table_changes(schema_name => '" ~ raw_relation.schema ~ "', table_name => '" ~ raw_relation.identifier ~ "', start_snapshot_id => " ~ start ~ ", end_snapshot_id => " ~ end_id ~ "))",
              snapshot_columns=['_change_version_id', 'CAST(_change_timestamp AS timestamp(6) with time zone)'],
          ) }}
        {%- endif -%}
      {%- endif -%}
    {%- endif -%}
  {%- endif -%}
{%- endif -%}
{%- endmacro %}
