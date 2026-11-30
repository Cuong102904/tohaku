{#- Require an explicit YYYY-MM-DD reporting date in var('as_of') when executing recon models.
    During parse/manifest loading (execute == False), returns a dummy date so `dbt parse` and
    `lake_dbt` (--exclude tag:recon) continue to work without setting `as_of`. -#}
{% macro require_as_of() -%}
  {%- if not execute -%}
    {{- '1970-01-01' -}}
  {%- else -%}
    {%- set raw = var('as_of', none) -%}
    {%- if raw is none -%}
      {{- exceptions.raise_compiler_error("dbt var 'as_of' is required (YYYY-MM-DD, Asia/Ho_Chi_Minh) and has no default") -}}
    {%- endif -%}
    {%- set text = (raw | string) | trim -%}
    {%- if not modules.re.fullmatch('^[0-9]{4}-[0-9]{2}-[0-9]{2}$', text) -%}
      {{- exceptions.raise_compiler_error("dbt var 'as_of' must be YYYY-MM-DD, got: " ~ text) -}}
    {%- endif -%}
    {%- set _ = modules.datetime.datetime.strptime(text, '%Y-%m-%d') -%}
    {{- text -}}
  {%- endif -%}
{%- endmacro %}
