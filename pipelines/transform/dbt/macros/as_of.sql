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
    {%- set parts = text.split('-') -%}
    {%- set y = parts[0] | int -%}
    {%- set m = parts[1] | int -%}
    {%- set d = parts[2] | int -%}
    {%- set is_leap = (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) -%}
    {%- set days_in_month = [31, 29 if is_leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] -%}
    {%- if m < 1 or m > 12 or d < 1 or d > days_in_month[m - 1] -%}
      {{- exceptions.raise_compiler_error("dbt var 'as_of' is not a valid calendar date: " ~ text) -}}
    {%- endif -%}
    {{- text -}}
  {%- endif -%}
{%- endmacro %}
