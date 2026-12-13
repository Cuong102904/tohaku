{{ config(
    materialized='incremental',
    incremental_strategy='append',
    full_refresh=false,
    on_schema_change='append_new_columns',
    on_table_exists='replace',
    tags=['recon'],
) }}

-- Empty typed table scaffold on initial build; rows are appended solely by the
-- on-run-end hook (macros/record_recon_run.sql) after a full recon run succeeds.
SELECT
  CAST(NULL AS varchar) AS run_id,
  CAST(NULL AS date) AS as_of,
  CAST(NULL AS date) AS as_of_prev,
  CAST(NULL AS timestamp(6) with time zone) AS ingested_at_max,
  CAST(NULL AS bigint) AS source_lsn_max,
  CAST(NULL AS timestamp(6) with time zone) AS ingested_at_prev,
  CAST(NULL AS bigint) AS source_lsn_prev,
  CAST(NULL AS timestamp(6) with time zone) AS computed_at,
  CAST(NULL AS bigint) AS captures_lsn_max,
  CAST(NULL AS bigint) AS captures_lsn_prev,
  CAST(NULL AS bigint) AS refund_lsn_max,
  CAST(NULL AS bigint) AS refund_lsn_prev,
  CAST(NULL AS bigint) AS dispute_lsn_max,
  CAST(NULL AS bigint) AS dispute_lsn_prev
WHERE false
