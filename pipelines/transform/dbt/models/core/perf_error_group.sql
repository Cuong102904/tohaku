{#- Error group of every known connector decline code (docs/02 section 5, KPI-PERF-04), owned by tohaku:
    the platform never reads the simulator's grouping. A code that is not listed is `unclassified` in
    fct_payment_attempt (the marts report it, they do not guess).

    Data origin: simulated, after the code tables of the fictional connectors (docs/05 section 3.5);
    production replaces the rows with the real code table of each connector. error_hardness: soft = a
    retry can succeed (technical errors, issuer soft declines), hard = retrying is useless.

    A model with inline rows, not a dbt seed: a second seed load drops and recreates the Iceberg table,
    and on Lakekeeper the create right after the drop fails ("Failed to create transaction"). A model is
    replaced atomically (CREATE OR REPLACE) like the other core tables. -#}
{{ config(
    materialized='table',
    on_table_exists='replace',
    tags=['perf'],
) }}

SELECT connector, error_code, error_group, error_hardness
FROM (VALUES
  ('heron', 'api_error/acquirer_timeout', 'technical', 'soft'),
  ('heron', 'api_error/processing_error', 'technical', 'soft'),
  ('heron', 'authentication_required/authentication_failed', 'authentication', 'hard'),
  ('heron', 'authentication_required/card_not_enrolled', 'authentication', 'hard'),
  ('heron', 'card_declined/do_not_honor', 'issuer', 'soft'),
  ('heron', 'card_declined/expired_card', 'customer_card', 'hard'),
  ('heron', 'card_declined/fraudulent', 'fraud_suspect', 'hard'),
  ('heron', 'card_declined/incorrect_cvc', 'customer_card', 'hard'),
  ('heron', 'card_declined/incorrect_number', 'customer_card', 'hard'),
  ('heron', 'card_declined/insufficient_funds', 'customer_card', 'hard'),
  ('heron', 'card_declined/restricted_card', 'issuer', 'hard'),
  ('heron', 'card_declined/try_again_later', 'issuer', 'soft'),
  ('ibis', '05', 'issuer', 'soft'),
  ('ibis', '14', 'customer_card', 'hard'),
  ('ibis', '51', 'customer_card', 'hard'),
  ('ibis', '54', 'customer_card', 'hard'),
  ('ibis', '59', 'fraud_suspect', 'hard'),
  ('ibis', '62', 'issuer', 'hard'),
  ('ibis', '63', 'authentication', 'hard'),
  ('ibis', '65', 'authentication', 'hard'),
  ('ibis', '68', 'technical', 'soft'),
  ('ibis', '82', 'customer_card', 'hard'),
  ('ibis', '91', 'issuer', 'soft'),
  ('ibis', '96', 'technical', 'soft'),
  ('kestrel', '3D Not Authenticated', 'authentication', 'hard'),
  ('kestrel', 'Acquirer Error', 'technical', 'soft'),
  ('kestrel', 'Authentication required', 'authentication', 'hard'),
  ('kestrel', 'CVC Declined', 'customer_card', 'hard'),
  ('kestrel', 'Do Not Honor', 'issuer', 'soft'),
  ('kestrel', 'Expired Card', 'customer_card', 'hard'),
  ('kestrel', 'FRAUD', 'fraud_suspect', 'hard'),
  ('kestrel', 'Invalid Card Number', 'customer_card', 'hard'),
  ('kestrel', 'Issuer Unavailable', 'issuer', 'soft'),
  ('kestrel', 'Not enough balance', 'customer_card', 'hard'),
  ('kestrel', 'Restricted Card', 'issuer', 'hard'),
  ('kestrel', 'Timeout', 'technical', 'soft')
) AS t (connector, error_code, error_group, error_hardness)
