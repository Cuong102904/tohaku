{#- Persist the run-start watermark row from core.recon_run_input into core.recon_run only when
    a recon run/build executed recon_run_input and downstream recon models without any error or
    test failure (warnings are allowed). -#}
{% macro record_recon_run(results) -%}
  {%- if not execute or flags.WHICH not in ('run', 'build') -%}
    {{- return('') -}}
  {%- endif -%}

  {%- set ns = namespace(
      run_input_node=none,
      has_internal_success=false,
      has_file_line_success=false,
      has_status_history_success=false,
      has_failure=false
  ) -%}

  {%- for res in results -%}
    {%- set status_str = (res.status | string) | lower -%}
    {%- if status_str not in ('success', 'pass', 'warn') -%}
      {%- set ns.has_failure = true -%}
    {%- endif -%}
    {%- if res.node is defined and res.node.resource_type == 'model' and status_str == 'success' -%}
      {%- if res.node.name == 'recon_run_input' -%}
        {%- set ns.run_input_node = res.node -%}
      {%- elif res.node.name == 'recon_internal' -%}
        {%- set ns.has_internal_success = true -%}
      {%- elif res.node.name == 'recon_file_line' -%}
        {%- set ns.has_file_line_success = true -%}
      {%- elif res.node.name == 'recon_status_history' -%}
        {%- set ns.has_status_history_success = true -%}
      {%- endif -%}
    {%- endif -%}
  {%- endfor -%}

  {%- if ns.has_failure or ns.run_input_node is none or not (ns.has_internal_success and ns.has_file_line_success and ns.has_status_history_success) -%}
    {{- return('') -}}
  {%- endif -%}

  {%- set recon_run_rel = adapter.get_relation(
      database=ns.run_input_node.database,
      schema=ns.run_input_node.schema,
      identifier='recon_run'
  ) -%}
  {%- set recon_run_input_rel = adapter.get_relation(
      database=ns.run_input_node.database,
      schema=ns.run_input_node.schema,
      identifier=ns.run_input_node.alias
  ) -%}

  {%- if recon_run_rel is none or recon_run_input_rel is none -%}
    {{- return('') -}}
  {%- endif -%}

  INSERT INTO {{ recon_run_rel }} (
    run_id,
    as_of,
    as_of_prev,
    ingested_at_max,
    source_lsn_max,
    ingested_at_prev,
    source_lsn_prev,
    computed_at,
    captures_lsn_max,
    captures_lsn_prev,
    refund_lsn_max,
    refund_lsn_prev,
    dispute_lsn_max,
    dispute_lsn_prev
  )
  SELECT
    run_id,
    as_of,
    as_of_prev,
    ingested_at_max,
    source_lsn_max,
    ingested_at_prev,
    source_lsn_prev,
    CAST(CURRENT_TIMESTAMP AS timestamp(6) with time zone) AS computed_at,
    captures_lsn_max,
    captures_lsn_prev,
    refund_lsn_max,
    refund_lsn_prev,
    dispute_lsn_max,
    dispute_lsn_prev
  FROM {{ recon_run_input_rel }}
{%- endmacro %}
