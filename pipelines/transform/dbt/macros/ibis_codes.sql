{#- Ibis event code -> event_type (spec 2026-12-10 Lát A §3.4; simulated codes, part of the file
    contract in simulator/README.md). An unknown code gives NULL: the line goes to
    settlement_line_rejected, never silently dropped. -#}
{% macro ibis_event_type(code) -%}
CASE {{ code }}
  WHEN 'I0001' THEN 'settled'
  WHEN 'I0002' THEN 'refund'
  WHEN 'I0003' THEN 'chargeback'
  WHEN 'I0004' THEN 'chargeback_fee'
  WHEN 'I0005' THEN 'chargeback_reversal'
  WHEN 'I0400' THEN 'payout'
END
{%- endmacro %}

{#- Structurally valid Ibis SB line (21 fields, direction, integer amounts, currency). -#}
{% macro ibis_line_is_valid(l) -%}
{{ l }}.field_count = 21
AND cardinality({{ l }}.fields) = 21
AND element_at({{ l }}.fields, 8) IN ('CR', 'DR')
AND NULLIF(element_at({{ l }}.fields, 10), '') IS NOT NULL
AND regexp_like(element_at({{ l }}.fields, 9), '^[0-9]+$')
AND regexp_like(element_at({{ l }}.fields, 12), '^[0-9]+$')
AND TRY_CAST(element_at({{ l }}.fields, 9) AS bigint) IS NOT NULL
AND TRY_CAST(element_at({{ l }}.fields, 12) AS bigint) IS NOT NULL
{%- endmacro %}
