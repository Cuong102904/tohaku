{#- Shared helpers for incremental key-based reconciliation models. -#}

{#- Load the current run's watermark/window row from core.recon_run_input plus whether the active
    connector_cost or business_calendar snapshot changed since the previous run.
    Returns a dict (via tojson/fromjson) with SQL-ready strings/ints, or None when recon_run_input
    does not exist yet (e.g. dbt compile on an uninitialized database). -#}
{% macro recon_load_run_context() -%}
  {%- set ri_rel = load_relation(ref('recon_run_input')) if execute else none -%}
  {%- if ri_rel is none -%}
    {{- return('{}') -}}
  {%- endif -%}
  {%- set ri_sql -%}
    SELECT
      CAST(as_of AS varchar),
      CAST(as_of_prev AS varchar),
      CASE
        WHEN ingested_at_max IS NULL THEN NULL
        ELSE CAST(CAST(ingested_at_max AT TIME ZONE 'UTC' AS timestamp(6)) AS varchar) || ' UTC'
      END,
      CASE
        WHEN ingested_at_prev IS NULL THEN NULL
        ELSE CAST(CAST(ingested_at_prev AT TIME ZONE 'UTC' AS timestamp(6)) AS varchar) || ' UTC'
      END,
      source_lsn_max,
      source_lsn_prev,
      captures_lsn_max,
      captures_lsn_prev,
      refund_lsn_max,
      refund_lsn_prev,
      dispute_lsn_max,
      dispute_lsn_prev
    FROM {{ ri_rel }}
    LIMIT 1
  {%- endset -%}
  {%- set ri_rows = run_query(ri_sql).rows -%}
  {%- if ri_rows | length == 0 -%}
    {{- return('{}') -}}
  {%- endif -%}
  {%- set r = ri_rows[0] -%}
  {%- set ctx = {
      'ready': true,
      'as_of': r[0],
      'as_of_prev': r[1],
      'ingested_at_max': r[2],
      'ingested_at_prev': r[3],
      'source_lsn_max': r[4],
      'source_lsn_prev': r[5],
      'captures_lsn_max': r[6],
      'captures_lsn_prev': r[7],
      'refund_lsn_max': r[8],
      'refund_lsn_prev': r[9],
      'dispute_lsn_max': r[10],
      'dispute_lsn_prev': r[11],
      'min_changed_cost_date': none,
      'min_changed_cal_date': none,
  } -%}

  {%- if ctx.as_of_prev is not none -%}
    {%- set ing_max_cond = "AND lf.ingested_at <= CAST('" ~ ctx.ingested_at_max ~ "' AS timestamp(6) with time zone)" if ctx.ingested_at_max is not none else "" -%}
    {%- set ing_prev_cond = "AND lf.ingested_at <= CAST('" ~ ctx.ingested_at_prev ~ "' AS timestamp(6) with time zone)" if ctx.ingested_at_prev is not none else "AND false" -%}
    {%- set snap_sql -%}
      SELECT
        (
          SELECT lf.file_hash
          FROM {{ source('raw', 'landing_file') }} lf
          WHERE lf.kind = 'reference' AND lf.status = 'loaded'
            AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ ctx.as_of }}'
            {{ ing_max_cond }}
            AND EXISTS (SELECT 1 FROM {{ source('raw', 'ref_connector_cost') }} r WHERE r.file_hash = lf.file_hash)
          ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
          LIMIT 1
        ) AS curr_cost,
        (
          SELECT lf.file_hash
          FROM {{ source('raw', 'landing_file') }} lf
          WHERE lf.kind = 'reference' AND lf.status = 'loaded'
            AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ ctx.as_of_prev }}'
            {{ ing_prev_cond }}
            AND EXISTS (SELECT 1 FROM {{ source('raw', 'ref_connector_cost') }} r WHERE r.file_hash = lf.file_hash)
          ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
          LIMIT 1
        ) AS prev_cost,
        (
          SELECT lf.file_hash
          FROM {{ source('raw', 'landing_file') }} lf
          WHERE lf.kind = 'reference' AND lf.status = 'loaded'
            AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ ctx.as_of }}'
            {{ ing_max_cond }}
            AND EXISTS (SELECT 1 FROM {{ source('raw', 'ref_business_calendar') }} r WHERE r.file_hash = lf.file_hash)
          ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
          LIMIT 1
        ) AS curr_cal,
        (
          SELECT lf.file_hash
          FROM {{ source('raw', 'landing_file') }} lf
          WHERE lf.kind = 'reference' AND lf.status = 'loaded'
            AND CAST(lf.delivered_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) <= DATE '{{ ctx.as_of_prev }}'
            {{ ing_prev_cond }}
            AND EXISTS (SELECT 1 FROM {{ source('raw', 'ref_business_calendar') }} r WHERE r.file_hash = lf.file_hash)
          ORDER BY lf.delivered_at DESC, lf.ingested_at DESC, lf.file_hash DESC
          LIMIT 1
        ) AS prev_cal
    {%- endset -%}
    {%- set s = run_query(snap_sql).rows[0] -%}
    {%- set curr_cost = s[0] -%}
    {%- set prev_cost = s[1] -%}
    {%- set curr_cal = s[2] -%}
    {%- set prev_cal = s[3] -%}

    {%- if curr_cost != prev_cost -%}
      {%- if prev_cost is none -%}
        {%- set cost_diff_sql -%}
          SELECT CAST(MIN(CAST(effective_from AS date)) AS varchar)
          FROM {{ source('raw', 'ref_connector_cost') }}
          WHERE file_hash = '{{ curr_cost }}'
        {%- endset -%}
      {%- elif curr_cost is none -%}
        {%- set cost_diff_sql -%}
          SELECT CAST(MIN(CAST(effective_from AS date)) AS varchar)
          FROM {{ source('raw', 'ref_connector_cost') }}
          WHERE file_hash = '{{ prev_cost }}'
        {%- endset -%}
      {%- else -%}
        {%- set cost_diff_sql -%}
          WITH curr AS (
            SELECT
              connector, card_scheme,
              COALESCE(region_type, '') AS region_type_key,
              COALESCE(card_funding, '') AS card_funding_key,
              expected_fee_pct, expected_fixed_fee_minor, currency,
              settlement_delay_days, effective_from,
              COALESCE(effective_to, '') AS effective_to_key
            FROM {{ source('raw', 'ref_connector_cost') }}
            WHERE file_hash = '{{ curr_cost }}'
              AND ingested_at = (
                SELECT MAX(ingested_at) FROM {{ source('raw', 'ref_connector_cost') }} WHERE file_hash = '{{ curr_cost }}'
              )
          ),
          prev AS (
            SELECT
              connector, card_scheme,
              COALESCE(region_type, '') AS region_type_key,
              COALESCE(card_funding, '') AS card_funding_key,
              expected_fee_pct, expected_fixed_fee_minor, currency,
              settlement_delay_days, effective_from,
              COALESCE(effective_to, '') AS effective_to_key
            FROM {{ source('raw', 'ref_connector_cost') }}
            WHERE file_hash = '{{ prev_cost }}'
              AND ingested_at = (
                SELECT MAX(ingested_at) FROM {{ source('raw', 'ref_connector_cost') }} WHERE file_hash = '{{ prev_cost }}'
              )
          )
          SELECT CAST(MIN(CAST(COALESCE(c.effective_from, p.effective_from) AS date)) AS varchar)
          FROM curr c
          FULL OUTER JOIN prev p
            ON c.connector = p.connector
           AND c.card_scheme = p.card_scheme
           AND c.region_type_key = p.region_type_key
           AND c.card_funding_key = p.card_funding_key
           AND c.expected_fee_pct = p.expected_fee_pct
           AND c.expected_fixed_fee_minor = p.expected_fixed_fee_minor
           AND c.currency = p.currency
           AND c.settlement_delay_days = p.settlement_delay_days
           AND c.effective_from = p.effective_from
           AND c.effective_to_key = p.effective_to_key
          WHERE c.connector IS NULL OR p.connector IS NULL
        {%- endset -%}
      {%- endif -%}
      {%- do ctx.update({'min_changed_cost_date': run_query(cost_diff_sql).rows[0][0]}) -%}
    {%- endif -%}

    {%- if curr_cal != prev_cal -%}
      {%- if prev_cal is none -%}
        {%- set cal_diff_sql -%}
          SELECT CAST(MIN(CAST("date" AS date)) AS varchar)
          FROM {{ source('raw', 'ref_business_calendar') }}
          WHERE file_hash = '{{ curr_cal }}'
        {%- endset -%}
      {%- elif curr_cal is none -%}
        {%- set cal_diff_sql -%}
          SELECT CAST(MIN(CAST("date" AS date)) AS varchar)
          FROM {{ source('raw', 'ref_business_calendar') }}
          WHERE file_hash = '{{ prev_cal }}'
        {%- endset -%}
      {%- else -%}
        {%- set cal_diff_sql -%}
          WITH curr AS (
            SELECT "date" AS cal_date, is_business_day, COALESCE(holiday_name, '') AS holiday_name_key
            FROM {{ source('raw', 'ref_business_calendar') }}
            WHERE file_hash = '{{ curr_cal }}'
              AND ingested_at = (
                SELECT MAX(ingested_at) FROM {{ source('raw', 'ref_business_calendar') }} WHERE file_hash = '{{ curr_cal }}'
              )
          ),
          prev AS (
            SELECT "date" AS cal_date, is_business_day, COALESCE(holiday_name, '') AS holiday_name_key
            FROM {{ source('raw', 'ref_business_calendar') }}
            WHERE file_hash = '{{ prev_cal }}'
              AND ingested_at = (
                SELECT MAX(ingested_at) FROM {{ source('raw', 'ref_business_calendar') }} WHERE file_hash = '{{ prev_cal }}'
              )
          )
          SELECT CAST(MIN(CAST(COALESCE(c.cal_date, p.cal_date) AS date)) AS varchar)
          FROM curr c
          FULL OUTER JOIN prev p
            ON c.cal_date = p.cal_date
           AND c.is_business_day = p.is_business_day
           AND c.holiday_name_key = p.holiday_name_key
          WHERE c.cal_date IS NULL OR p.cal_date IS NULL
        {%- endset -%}
      {%- endif -%}
      {%- do ctx.update({'min_changed_cal_date': run_query(cal_diff_sql).rows[0][0]}) -%}
    {%- endif -%}
  {%- endif -%}

  {{- ctx | tojson -}}
{%- endmacro %}

{#- Remove stale rows from core.recon_file_line whose (file_name, line_no) disappeared from
    core.settlement_line (any event type; e.g. a correction batch replaced an older file or dropped part 02).
    Runs only on incremental runs when stale rows actually exist, so no-op runs write zero
    extra Iceberg snapshots. -#}
{% macro cleanup_stale_recon_file_lines() %}
  {%- if execute and is_incremental() -%}
    {%- set stale_sql -%}
      SELECT count(*)
      FROM {{ this }} t
      WHERE NOT EXISTS (
        SELECT 1
        FROM {{ ref('settlement_line') }} sl
        WHERE sl.file_name = t.file_name
          AND sl.line_no = t.line_no
      )
    {%- endset -%}
    {%- set stale_count = run_query(stale_sql).rows[0][0] | int -%}
    {%- if stale_count > 0 -%}
      DELETE FROM {{ this }}
      WHERE NOT EXISTS (
        SELECT 1
        FROM {{ ref('settlement_line') }} AS sl
        WHERE sl.file_name = {{ this }}.file_name
          AND sl.line_no = {{ this }}.line_no
      )
    {%- endif -%}
  {%- endif -%}
{% endmacro %}

{#- Expected fee rounded half-up to minor units of the FILE's fee currency (spec 2026-12-10 Lát A
    §5.2, the single rounding order): same currency -> half_up(exact); different currency (Kestrel
    USD, fee in VND) -> half_up(exact x fx_rate / 100) with the line's own fx_rate (rate is per
    whole USD, amounts in cents). The same rule is applied to each fee component. `exact` is a
    non-negative decimal(38, 10); a missing rate on a cross-currency line gives NULL (no match). -#}
{% macro fee_in_file_currency(exact, fx_rate, cross) -%}
CASE
  WHEN NOT ({{ cross }}) THEN CAST(floor({{ exact }} + DECIMAL '0.5') AS bigint)
  WHEN {{ fx_rate }} IS NULL THEN CAST(NULL AS bigint)
  ELSE CAST(floor({{ exact }} * CAST({{ fx_rate }} AS decimal(18, 8)) / DECIMAL '100' + DECIMAL '0.5') AS bigint)
END
{%- endmacro %}
