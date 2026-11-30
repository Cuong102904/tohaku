{#- One set of namespaces per run: `--vars '{schema_prefix: test_<run_id>_}'` redirects the raw
    source and every model together (test_<run_id>_raw, _events, _core). Production leaves the
    prefix empty. Optional `recon_schema` overrides the target schema of tag:recon core models
    (used for full-refresh verification against an incremental schema). -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name == 'core' and node is not none and 'recon' in node.tags and var('recon_schema', none) is not none -%}
    {{- var('recon_schema') -}}
  {%- else -%}
    {{- var('schema_prefix', '') ~ (custom_schema_name if custom_schema_name else target.schema) -}}
  {%- endif -%}
{%- endmacro %}
