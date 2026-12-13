{#- Minor units of `currency` on `day` to whole VND (spec 2026-12-13-recon-analytics §5): VND as is;
    otherwise minor / 100 x core.fx_rate.rate (no spread) of that day, rounded half up. NULL when the
    rate is missing, which the schema tests turn into a build failure. -#}
{% macro recon_to_vnd(minor, currency, day) -%}
CASE
  WHEN {{ minor }} IS NULL THEN CAST(NULL AS bigint)
  WHEN {{ currency }} = 'VND' THEN CAST({{ minor }} AS bigint)
  ELSE CAST(floor(
    CAST({{ minor }} AS decimal(38, 4)) * (
      SELECT fx.rate FROM {{ ref('fx_rate') }} fx
      WHERE fx.rate_date = {{ day }} AND fx.base_currency = {{ currency }} AND fx.quote_currency = 'VND'
    ) / DECIMAL '100' + DECIMAL '0.5') AS bigint)
END
{%- endmacro %}
