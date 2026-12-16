{#- Reason category and fraud flag of every connector dispute reason code (docs/05 section 6), owned by
    tohaku: the platform never imports the simulator's catalog; simulator/tests/unit/
    test_dispute_reason_seed.py checks these rows against it by file path.

    Data origin: simulated, after the code tables of the fictional connectors; production replaces the
    rows with the real reason-code table of each connector.

    A model with inline rows, not a dbt seed: a second seed load drops and recreates the Iceberg table,
    and on Lakekeeper the create right after the drop fails ("Failed to create transaction"). A model is
    replaced atomically (CREATE OR REPLACE) like the other core tables. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['disp'],
) }}

SELECT connector, connector_reason_code, reason_category, is_fraud
FROM (VALUES
  ('kestrel', 'KST_FRAUD', 'fraud', true),
  ('kestrel', 'KST_NOT_RECEIVED', 'product_not_received', false),
  ('kestrel', 'KST_UNACCEPTABLE', 'product_unacceptable', false),
  ('kestrel', 'KST_DUPLICATE', 'duplicate', false),
  ('kestrel', 'KST_CREDIT_NOT_PROCESSED', 'credit_not_processed', false),
  ('kestrel', 'KST_SUBSCRIPTION_CANCELLED', 'subscription_canceled', false),
  ('heron', 'heron/fraudulent', 'fraud', true),
  ('heron', 'heron/product_not_received', 'product_not_received', false),
  ('heron', 'heron/product_unacceptable', 'product_unacceptable', false),
  ('heron', 'heron/duplicate', 'duplicate', false),
  ('heron', 'heron/credit_not_processed', 'credit_not_processed', false),
  ('heron', 'heron/subscription_canceled', 'subscription_canceled', false),
  ('ibis', 'IB_FRAUD_01', 'fraud', true),
  ('ibis', 'IB_NR_02', 'product_not_received', false),
  ('ibis', 'IB_UNACC_03', 'product_unacceptable', false),
  ('ibis', 'IB_DUP_04', 'duplicate', false),
  ('ibis', 'IB_CNP_05', 'credit_not_processed', false),
  ('ibis', 'IB_SUB_06', 'subscription_canceled', false)
) AS t (connector, connector_reason_code, reason_category, is_fraud)
