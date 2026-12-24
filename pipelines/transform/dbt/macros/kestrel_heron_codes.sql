{#- Kestrel `Type` -> event_type (spec 2026-12-10 Lát B §7.1). Unknown type gives NULL: the line
    goes to settlement_line_rejected, never silently dropped. -#}
{% macro kestrel_event_type(code) -%}
CASE {{ code }}
  WHEN 'Settled' THEN 'settled'
  WHEN 'Refunded' THEN 'refund'
  WHEN 'Chargeback' THEN 'chargeback'
  WHEN 'Fee' THEN 'chargeback_fee'
  WHEN 'ChargebackReversed' THEN 'chargeback_reversal'
  WHEN 'ReserveAdjustment' THEN 'reserve_adjustment'
  WHEN 'MerchantPayout' THEN 'payout'
END
{%- endmacro %}

{#- Structurally valid Kestrel line: 29 fields, integer minor amounts (empty = none), Commission
    exclusive with the three split fees, readable Exchange Rate, currencies present. -#}
{% macro kestrel_line_is_valid(l) -%}
{{ l }}.field_count = 29
AND cardinality({{ l }}.fields) = 29
AND NULLIF(element_at({{ l }}.fields, 9), '') IS NOT NULL
AND NULLIF(element_at({{ l }}.fields, 13), '') IS NOT NULL
AND regexp_like(element_at({{ l }}.fields, 10), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 11), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 14), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 15), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 16), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 17), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 18), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 19), '^(-?[0-9]+)?$')
AND regexp_like(element_at({{ l }}.fields, 12), '^([0-9]+(\.[0-9]+)?)?$')
AND NOT (
  element_at({{ l }}.fields, 16) <> ''
  AND (element_at({{ l }}.fields, 17) <> '' OR element_at({{ l }}.fields, 18) <> '' OR element_at({{ l }}.fields, 19) <> '')
)
{%- endmacro %}

{#- Empty column = 0 for a Kestrel amount. -#}
{% macro kestrel_amount(expr) -%}
COALESCE(CAST(NULLIF({{ expr }}, '') AS bigint), 0)
{%- endmacro %}

{#- Heron reporting_category -> event_type. Unknown category gives NULL: the line goes to
    settlement_line_rejected, never silently dropped. -#}
{% macro heron_event_type(code) -%}
CASE {{ code }}
  WHEN 'charge' THEN 'settled'
  WHEN 'refund' THEN 'refund'
  WHEN 'dispute' THEN 'chargeback'
  WHEN 'fee' THEN 'chargeback_fee'
  WHEN 'dispute_reversal' THEN 'chargeback_reversal'
END
{%- endmacro %}

{#- Heron amount is valid when it has exactly the ISO 4217 decimals of its currency (VND 0, else 2). -#}
{% macro heron_amount_ok(expr, cur) -%}
CASE WHEN {{ cur }} = 'VND' THEN regexp_like({{ expr }}, '^-?[0-9]+$')
     ELSE regexp_like({{ expr }}, '^-?[0-9]+\.[0-9]{2}$') END
{%- endmacro %}

{#- Heron major-unit amount -> minor units (VND 0 decimals, others 2). -#}
{% macro heron_minor(expr, cur) -%}
CASE WHEN {{ cur }} = 'VND' THEN CAST({{ expr }} AS bigint)
     ELSE CAST(round(CAST({{ expr }} AS decimal(38, 2)) * 100) AS bigint) END
{%- endmacro %}

{#- Structurally valid Heron line: 17 fields, non-empty reporting_category, valid currency and amounts. -#}
{% macro heron_line_is_valid(l) -%}
{{ l }}.field_count = 17
AND cardinality({{ l }}.fields) = 17
AND regexp_like(element_at({{ l }}.fields, 12), '^[A-Z]{3}$')
AND NULLIF(element_at({{ l }}.fields, 7), '') IS NOT NULL
AND {{ heron_amount_ok('element_at(' ~ l ~ '.fields, 9)', 'element_at(' ~ l ~ '.fields, 12)') }}
AND {{ heron_amount_ok('element_at(' ~ l ~ '.fields, 10)', 'element_at(' ~ l ~ '.fields, 12)') }}
AND {{ heron_amount_ok('element_at(' ~ l ~ '.fields, 11)', 'element_at(' ~ l ~ '.fields, 12)') }}
{%- endmacro %}
