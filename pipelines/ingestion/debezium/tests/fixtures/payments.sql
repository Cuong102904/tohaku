INSERT INTO public.payment_intent
(payment_id, merchant_id, status, amount, created_at, modified_at, profile_id, organization_id, updated_by, active_attempt_id, attempt_count)
VALUES (%(payment_id)s, %(merchant_id)s, 'requires_payment_method', 9007199254740993,
        timestamp '2026-10-20 00:00:00.123456', timestamp '2026-10-20 00:00:00.123456', %(profile_id)s, %(organization_id)s, 'cdc_test', %(attempt_id)s, 1);
INSERT INTO public.payment_attempt
(attempt_id, payment_id, merchant_id, status, amount, confirm, created_at, modified_at,
 profile_id, organization_id, amount_capturable, updated_by)
VALUES (%(attempt_id)s, %(payment_id)s, %(merchant_id)s, 'started', 9007199254740993, false,
        timestamp '2026-10-20 00:00:00.123456', timestamp '2026-10-20 00:00:00.123456',
        %(profile_id)s, %(organization_id)s, 9007199254740993, 'cdc_test');
