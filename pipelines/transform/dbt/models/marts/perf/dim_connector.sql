{#- One row per merchant connector account: latest version, deleted accounts removed. test_mode accounts
    are excluded from every performance KPI (docs/02 section 4.3). -#}
{{ config(materialized='view') }}

SELECT merchant_connector_id, merchant_id, connector_name AS connector, COALESCE(test_mode, false) AS test_mode
FROM (
  SELECT
    merchant_connector_id, merchant_id, connector_name, test_mode, is_deleted,
    row_number() OVER (PARTITION BY merchant_connector_id ORDER BY source_lsn DESC, kafka_ts ASC, kafka_offset ASC) AS rn
  FROM {{ ref('stg_merchant_connector_account') }}
)
WHERE rn = 1 AND COALESCE(is_deleted, false) = false
