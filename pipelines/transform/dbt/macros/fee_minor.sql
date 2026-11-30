{#- Expected fee in minor units: round_half_up(gross * pct / 100) + fixed.
    Uses decimal(38, 0) * decimal(9, 4) * DECIMAL '0.01' (exact decimal(38, 6)) so there is
    zero double precision drift and rounding matches Python Decimal ROUND_HALF_UP for
    non-negative gross. -#}
{% macro fee_minor(gross, pct, fixed) -%}
(CAST(floor(CAST({{ gross }} AS decimal(38, 0)) * CAST({{ pct }} AS decimal(9, 4)) * DECIMAL '0.01' + DECIMAL '0.5') AS bigint) + CAST({{ fixed }} AS bigint))
{%- endmacro %}
