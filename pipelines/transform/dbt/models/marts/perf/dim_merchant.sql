{#- Merchant attributes with their validity range (SCD2 from the reference file). Join facts by VN date:
    effective_from <= date_vn AND (effective_to IS NULL OR date_vn < effective_to). -#}
{{ config(materialized='view') }}

SELECT merchant_id, display_name, mcc, segment, is_test, effective_from, effective_to
FROM {{ ref('merchant_profile') }}
