{#- One namespace per run: `--vars '{schema: test_<run_id>}'` redirects the raw source and the
    target together. Without the var every model lands in the profile schema. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{- var('schema', target.schema) -}}
{%- endmacro %}
