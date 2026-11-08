{#- One set of namespaces per run: `--vars '{schema_prefix: test_<run_id>_}'` redirects the raw
    source and every model together (test_<run_id>_raw, _events, _core). Production leaves the
    prefix empty. A node without +schema falls back to the profile schema. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{- var('schema_prefix', '') ~ (custom_schema_name if custom_schema_name else target.schema) -}}
{%- endmacro %}
